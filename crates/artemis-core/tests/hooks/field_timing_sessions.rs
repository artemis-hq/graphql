//! Regression tests for `FieldTimingInstrumentation` shared by concurrent executions
//! (`spec/asis/FieldTimingAsIs.tla`: `NoForeignSamples`, `NoLostSamples`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::{
    ExecutionInfo, ExecutionRequest, ExecutionResponse, FieldTimingInstrumentation,
    Instrumentation, Schema, SchemaBuilder, Value, execute,
};
use tokio::sync::Notify;

fn gated_schema(gate: &Arc<Notify>) -> Schema {
    let g = Arc::clone(gate);
    SchemaBuilder::new()
        .add_sdl("type Query { slow: Int, fast: Int }")
        .async_resolver("Query", "slow", move |_| {
            let g = Arc::clone(&g);
            async move {
                g.notified().await;
                Ok(Value::Int(1))
            }
        })
        .sync_resolver("Query", "fast", |_| Ok(Value::Int(2)))
        .build()
        .unwrap()
}

fn traced_fields(resp: &ExecutionResponse) -> Vec<String> {
    let tracing = resp.extensions.get("tracing").expect("tracing attached");
    let Some(Value::List(entries)) = tracing.as_object().and_then(|o| o.get("resolvers")) else {
        panic!("tracing.resolvers missing");
    };
    let mut names: Vec<String> = entries
        .iter()
        .filter_map(|e| e.as_object()?.get("fieldName")?.as_str().map(str::to_owned))
        .collect();
    names.sort();
    names
}

/// Trace (NoForeignSamples): A starts, suspends on `slow`; B runs `{ fast }`
/// to completion; A resumes and ends. A's tracing held B's `fast`.
#[tokio::test]
async fn concurrent_execution_does_not_receive_another_requests_samples() {
    let gate = Arc::new(Notify::new());
    let schema = gated_schema(&gate);
    let timing = Arc::new(FieldTimingInstrumentation::new(true));

    let a = execute(
        &schema,
        ExecutionRequest::new("{ slow }").instrumentation(timing.clone()),
    );
    let b = async {
        tokio::task::yield_now().await;
        let r = execute(
            &schema,
            ExecutionRequest::new("{ fast }").instrumentation(timing.clone()),
        )
        .await;
        gate.notify_one();
        r
    };
    let (ra, rb) = tokio::join!(a, b);
    assert_eq!(traced_fields(&ra), ["slow"]);
    assert_eq!(traced_fields(&rb), ["fast"]);
}

/// Trace (NoLostSamples): B records `fast` and suspends on `slow`; A's
/// `on_execute_start` cleared the shared buffer, so B's tracing lost `fast`.
#[tokio::test]
async fn concurrent_execution_start_does_not_erase_another_requests_samples() {
    let gate = Arc::new(Notify::new());
    let schema = gated_schema(&gate);
    let timing = Arc::new(FieldTimingInstrumentation::new(true));

    let b = execute(
        &schema,
        ExecutionRequest::new("{ fast slow }").instrumentation(timing.clone()),
    );
    let a = async {
        tokio::task::yield_now().await;
        let r = execute(
            &schema,
            ExecutionRequest::new("{ __typename }").instrumentation(timing.clone()),
        )
        .await;
        gate.notify_one();
        r
    };
    let (rb, ra) = tokio::join!(b, a);
    assert_eq!(traced_fields(&rb), ["fast", "slow"]);
    assert_eq!(traced_fields(&ra), ["__typename"]);
    assert_eq!(
        timing.timings().len(),
        2,
        "timings() is the last finished execution"
    );
}

#[derive(Default)]
struct Lifecycle {
    started: AtomicUsize,
    ended: AtomicUsize,
    cancelled: AtomicUsize,
}

impl Instrumentation for Lifecycle {
    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.started.fetch_add(1, Ordering::SeqCst);
    }
    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _r: &mut ExecutionResponse) {
        self.ended.fetch_add(1, Ordering::SeqCst);
    }
    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
    }
}

/// A dropped execution (client disconnect) closes its hooks with
/// `on_execute_cancelled`, so per-execution state is released; a completed
/// one closes with `on_execute_end` only.
#[tokio::test]
async fn every_execute_start_is_closed_by_exactly_one_end_or_cancel() {
    let gate = Arc::new(Notify::new());
    let schema = gated_schema(&gate);
    let lifecycle = Arc::new(Lifecycle::default());
    let timing = Arc::new(FieldTimingInstrumentation::new(true));

    let request = || {
        ExecutionRequest::new("{ fast slow }")
            .instrumentation(lifecycle.clone())
            .instrumentation(timing.clone())
    };

    // Cancelled mid-flight: poll once so `slow` parks on `gate`, then drop.
    {
        use std::future::Future;
        use std::task::{Context, Waker};
        let fut = std::pin::pin!(execute(&schema, request()));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(
            fut.poll(&mut cx).is_pending(),
            "execution should still be pending"
        );
    }
    assert_eq!(lifecycle.started.load(Ordering::SeqCst), 1);
    assert_eq!(lifecycle.ended.load(Ordering::SeqCst), 0);
    assert_eq!(lifecycle.cancelled.load(Ordering::SeqCst), 1);

    // Completed: end only, and the cancelled run left nothing behind.
    let done = async {
        tokio::task::yield_now().await;
        gate.notify_one();
    };
    let (resp, ()) = tokio::join!(execute(&schema, request()), done);
    assert_eq!(lifecycle.started.load(Ordering::SeqCst), 2);
    assert_eq!(lifecycle.ended.load(Ordering::SeqCst), 1);
    assert_eq!(lifecycle.cancelled.load(Ordering::SeqCst), 1);
    assert_eq!(traced_fields(&resp), ["fast", "slow"]);
}
