//! Regression tests for `StreamTimeout` / `IncrementalStream` and setup cancel ordering
//! (`ST-1`, `ST-3`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use artemis_core::{
    Cancellation, ExecutionRequest, ExecutionResponse, Instrumentation, RequestAction,
    RequestContext, RequestEndContext, SchemaBuilder, Value, execute_incremental,
    is_timeout_response,
};

use crate::common::{TokioTimer, sleep_past_deadline};

struct SlowEndHook {
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl Instrumentation for SlowEndHook {
    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.events.lock().unwrap().push("req_start");
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        self.events.lock().unwrap().push("req_end");
        let deadline = ctx
            .data()
            .get::<Cancellation>()
            .and_then(Cancellation::deadline);
        sleep_past_deadline(deadline);
    }

    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
        self.events.lock().unwrap().push("req_cancel");
    }
}

#[tokio::test]
async fn st1_deadline_expiring_during_on_request_end_preserves_initial_complete_payload() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let schema = SchemaBuilder::new()
        .add_sdl("type Obj { x: String! } type Query { ok: String! empty: Obj }")
        .incremental_delivery(true)
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .sync_resolver("Query", "empty", |_| Ok(Value::Null))
        .build()
        .expect("valid schema");

    let hook: Arc<dyn Instrumentation> = Arc::new(SlowEndHook {
        events: Arc::clone(&events),
    });
    let req = ExecutionRequest::new("{ ok empty { ... @defer { x } } }")
        .instrumentation(hook)
        .timeout(Some(Duration::from_millis(80)));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");

    let payload = stream.next().await.expect("final payload");
    assert!(stream.next().await.is_none());
    assert_eq!(
        *events.lock().unwrap(),
        vec!["req_start", "req_end"],
        "on_request_end ran"
    );
    assert!(
        !is_timeout_response(&payload),
        "ST-1: deadline expiring during on_request_end must NOT discard InitialComplete payload: {payload:?}"
    );
    assert_eq!(
        payload
            .data
            .as_ref()
            .and_then(Value::as_object)
            .and_then(|o| o.get("ok")),
        Some(&Value::from("done"))
    );
}

#[tokio::test]
async fn st1_deadline_expiring_during_on_request_end_preserves_last_deferred_payload() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! deferred: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("first")))
        .async_resolver("Query", "deferred", |_| async {
            tokio::task::yield_now().await;
            Ok(Value::from("second"))
        })
        .build()
        .expect("valid schema");

    let hook: Arc<dyn Instrumentation> = Arc::new(SlowEndHook {
        events: Arc::clone(&events),
    });
    let req = ExecutionRequest::new("{ fast ... @defer { deferred } }")
        .instrumentation(hook)
        .timeout(Some(Duration::from_millis(80)));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");

    let first = stream.next().await.expect("initial payload");
    assert!(!first.is_last());
    let last = stream.next().await.expect("last deferred payload");
    assert!(stream.next().await.is_none());

    assert_eq!(*events.lock().unwrap(), vec!["req_start", "req_end"]);
    assert!(
        !is_timeout_response(&last),
        "ST-1: deadline expiring during on_request_end must NOT discard LastPayload: {last:?}"
    );
    assert!(last.is_last());
    let parts = last.incremental.as_ref().expect("incremental parts");
    assert_eq!(
        parts.completed.len(),
        1,
        "terminal completed entry must be preserved"
    );
}

struct ObserveCancelOnCancelHook {
    hook_saw_cancelled: Arc<AtomicBool>,
}

impl Instrumentation for ObserveCancelOnCancelHook {
    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        RequestAction::Continue
    }

    fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
        let cancelled = ctx
            .data()
            .get::<Cancellation>()
            .is_some_and(Cancellation::is_cancelled);
        self.hook_saw_cancelled.store(cancelled, Ordering::SeqCst);
    }
}

struct DropCancelObserver {
    cancel: Cancellation,
    saw_cancelled: Arc<AtomicBool>,
}

impl Drop for DropCancelObserver {
    fn drop(&mut self) {
        self.saw_cancelled
            .store(self.cancel.is_cancelled(), Ordering::SeqCst);
    }
}

#[tokio::test(start_paused = true)]
async fn st3_execute_incremental_setup_timeout_cancels_before_dropping_resolver_and_hooks() {
    let resolver_saw_cancelled = Arc::new(AtomicBool::new(false));
    let hook_saw_cancelled = Arc::new(AtomicBool::new(false));
    let rsc = Arc::clone(&resolver_saw_cancelled);

    let schema = SchemaBuilder::new()
        .add_sdl("type Query { slow: String! }")
        .incremental_delivery(true)
        .async_resolver("Query", "slow", move |ctx| {
            let cancel = ctx.cancellation().expect("cancellation present").clone();
            let obs = DropCancelObserver {
                cancel,
                saw_cancelled: Arc::clone(&rsc),
            };
            async move {
                let _obs = obs;
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(Value::from("never"))
            }
        })
        .build()
        .expect("valid schema");

    let hook: Arc<dyn Instrumentation> = Arc::new(ObserveCancelOnCancelHook {
        hook_saw_cancelled: Arc::clone(&hook_saw_cancelled),
    });
    // Non-incremental query runs inside `execute_incremental_timed`'s setup future.
    let req = ExecutionRequest::new("{ slow }")
        .instrumentation(hook)
        // Virtual time, but cooperative checks read the real clock: stay generous.
        .timeout(Some(Duration::from_secs(1)))
        .timer(TokioTimer);
    let Err(resp) = execute_incremental(&schema, req).await else {
        panic!("expected setup timeout");
    };
    assert!(is_timeout_response(&resp));
    assert!(
        resolver_saw_cancelled.load(Ordering::SeqCst),
        "ST-3: resolver Drop must observe cancel.is_cancelled() == true on execute_incremental setup timeout"
    );
    assert!(
        hook_saw_cancelled.load(Ordering::SeqCst),
        "ST-3: on_request_cancelled must observe cancel.is_cancelled() == true on execute_incremental setup timeout"
    );
}
