//! Regression tests for subscription setup timeout cancellation ordering (`ST-3`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use artemis_core::{
    Cancellation, ExecutionRequest, Instrumentation, RequestAction, RequestContext,
    RequestEndContext, SchemaBuilder, Value, is_timeout_response, subscribe,
};

use crate::common::TokioTimer;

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
async fn st3_subscribe_setup_timeout_cancels_before_dropping_resolver_and_hooks() {
    let resolver_saw_cancelled = Arc::new(AtomicBool::new(false));
    let hook_saw_cancelled = Arc::new(AtomicBool::new(false));
    let rsc = Arc::clone(&resolver_saw_cancelled);

    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: Boolean } type Subscription { hang: Int! }")
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .async_subscription("Subscription", "hang", move |ctx| {
            let cancel = ctx.cancellation().expect("cancellation present").clone();
            let obs = DropCancelObserver {
                cancel,
                saw_cancelled: Arc::clone(&rsc),
            };
            async move {
                let _obs = obs;
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(artemis_core::subscription::event_stream(
                    artemis_core::subscription::iter(std::iter::empty::<
                        Result<Value, artemis_core::FieldError>,
                    >()),
                ))
            }
        })
        .build()
        .expect("valid schema");

    let hook: Arc<dyn Instrumentation> = Arc::new(ObserveCancelOnCancelHook {
        hook_saw_cancelled: Arc::clone(&hook_saw_cancelled),
    });
    let req = ExecutionRequest::new("subscription { hang }")
        .instrumentation(hook)
        // Virtual time, but cooperative checks read the real clock: stay generous.
        .timeout(Some(Duration::from_secs(1)))
        .timer(TokioTimer);
    let Err(resp) = subscribe(&schema, req).await else {
        panic!("expected subscribe setup timeout");
    };
    assert!(is_timeout_response(&resp));
    assert!(
        resolver_saw_cancelled.load(Ordering::SeqCst),
        "ST-3: subscription setup Drop must observe cancel.is_cancelled() == true on timeout"
    );
    assert!(
        hook_saw_cancelled.load(Ordering::SeqCst),
        "ST-3: on_request_cancelled must observe cancel.is_cancelled() == true on subscribe setup timeout"
    );
}
