//! Shared helpers for `artemis-core` integration test binaries.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use artemis_core::{
    BatchDispatcher, BoxFuture, ExecutionInfo, ExecutionRequest, ExecutionResponse,
    Instrumentation, InstrumentationPhases, RequestAction, RequestContext, RequestEndContext,
    Schema, Timer, Value, execute, execute_document, execute_incremental, subscribe,
};
use artemis_dataloader::LoaderRegistry;

/// Run an async future to completion on a single-threaded Tokio runtime.
#[allow(dead_code)]
pub(crate) fn block_on<F: Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(fut)
}

/// Poll a future once with a no-op waker.
#[allow(dead_code)]
pub(crate) fn poll_once<F: Future>(fut: F) -> Poll<F::Output> {
    let mut cx = Context::from_waker(Waker::noop());
    pin!(fut).poll(&mut cx)
}

/// Parse a GraphQL document, panicking on syntax errors.
#[allow(dead_code)]
pub(crate) fn parse(src: &str) -> artemis_parser::Document {
    let out = artemis_parser::parse(src);
    assert!(out.is_ok(), "unexpected parse errors: {:?}", out.errors);
    out.document
}

/// Tokio-backed [`Timer`] compatible with `#[tokio::test(start_paused = true)]`.
#[allow(dead_code)]
pub(crate) struct TokioTimer;

impl Timer for TokioTimer {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// Block the current thread until wall-clock time reaches or passes `deadline`.
///
/// Used by synchronous cooperative-cancellation tests where production code
/// checks `std::time::Instant::now() >= deadline`. Looping on the remaining
/// duration guarantees the deadline has actually elapsed even if OS sleep
/// wakes slightly early.
#[allow(dead_code)]
pub(crate) fn sleep_past_deadline(deadline: Option<Instant>) {
    let deadline = deadline.expect("timeout deadline configured");
    while let Some(rem) = deadline.checked_duration_since(Instant::now()) {
        std::thread::sleep(rem.saturating_add(Duration::from_millis(1)));
    }
}

/// Thin adapter exposing `artemis_dataloader::LoaderRegistry` as an
/// `artemis_core::BatchDispatcher`.
#[allow(dead_code)]
pub(crate) struct RegistryDispatcher(pub(crate) Arc<LoaderRegistry>);

impl BatchDispatcher for RegistryDispatcher {
    fn has_pending(&self) -> bool {
        self.0.has_pending()
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(self.0.dispatch_all())
    }
}

/// All four execution entry points for cross-entrypoint regression suites.
#[allow(dead_code)]
pub(crate) const ALL_FOUR_ENTRIES: [&str; 4] = [
    "execute",
    "execute_document",
    "execute_incremental",
    "subscribe",
];

/// Run a single-response request through any of the four execution entry points.
#[allow(dead_code)]
pub(crate) async fn run_single_entry(
    entry: &str,
    schema: &Schema,
    doc: &artemis_parser::Document,
    req: ExecutionRequest,
) -> ExecutionResponse {
    match entry {
        "execute" => execute(schema, req).await,
        "execute_document" => execute_document(schema, doc, &req).await,
        "execute_incremental" => match execute_incremental(schema, req).await {
            Ok(mut stream) => {
                let resp = stream.next().await.expect("single payload");
                assert!(stream.next().await.is_none());
                resp
            }
            Err(resp) => resp,
        },
        "subscribe" => match subscribe(schema, req).await {
            Ok(mut stream) => {
                let resp = stream.next().await.expect("single payload");
                assert!(stream.next().await.is_none());
                resp
            }
            Err(resp) => resp,
        },
        other => unreachable!("unknown entry {other}"),
    }
}

/// Pending once (waking itself), then ready: deterministic one-poll delay
/// without any wall-clock timer.
#[allow(dead_code)]
pub(crate) struct YieldOnce(pub(crate) bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

/// Future adapter that catches panics from polling an inner `Unpin` future.
#[allow(dead_code)]
pub(crate) struct CatchUnwindFuture<F>(pub(crate) F);

impl<F: Future + Unpin> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, Box<dyn std::any::Any + Send>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match catch_unwind(AssertUnwindSafe(|| Pin::new(&mut self.0).poll(cx))) {
            Ok(Poll::Ready(v)) => Poll::Ready(Ok(v)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

/// Records request & execute lifecycle events in exact call order, plus whether
/// `on_request_end` received `Some(_)` or `None`.
#[allow(dead_code)]
pub(crate) struct RequestHookRecorder {
    events: Mutex<Vec<&'static str>>,
    end_had_response: Mutex<Vec<bool>>,
}

#[allow(dead_code)]
impl RequestHookRecorder {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
            end_had_response: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn events(&self) -> Vec<&'static str> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn end_had_response(&self) -> Vec<bool> {
        self.end_had_response
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl Instrumentation for RequestHookRecorder {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST.union(InstrumentationPhases::EXECUTE)
    }

    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.events.lock().unwrap().push("req:start");
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        _ctx: &RequestEndContext<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        self.events.lock().unwrap().push("req:end");
        self.end_had_response
            .lock()
            .unwrap()
            .push(response.is_some());
    }

    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
        self.events.lock().unwrap().push("req:cancelled");
    }

    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("exec:start");
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.events.lock().unwrap().push("exec:end");
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("exec:cancelled");
    }
}

/// Every `pending` id gets exactly one `completed`, and nothing refers to
/// an id after its `completed`.
#[allow(dead_code)]
pub(crate) fn assert_incremental_well_formed(payloads: &[String]) {
    let mut announced = Vec::new();
    let mut completed = Vec::new();
    for (n, payload) in payloads.iter().enumerate() {
        let value = Value::from_json(payload).expect("JSON");
        let obj = value.as_object().expect("object");
        let ids = |key: &str| -> Vec<String> {
            obj.get(key)
                .and_then(Value::as_list)
                .map(|entries| {
                    entries
                        .iter()
                        .map(|e| {
                            e.as_object()
                                .unwrap()
                                .get("id")
                                .unwrap()
                                .as_str()
                                .unwrap()
                                .to_owned()
                        })
                        .collect()
                })
                .unwrap_or_default()
        };
        for id in ids("pending") {
            assert!(
                !announced.contains(&id),
                "{id} announced twice: {payloads:?}"
            );
            announced.push(id);
        }
        for id in ids("incremental") {
            assert!(
                announced.contains(&id),
                "{id} used before pending: {payloads:?}"
            );
            assert!(
                !completed.contains(&id),
                "{id} used after completed: {payloads:?}"
            );
        }
        for id in ids("completed") {
            assert!(
                announced.contains(&id),
                "{id} completed before pending: {payloads:?}"
            );
            assert!(
                !completed.contains(&id),
                "{id} completed twice: {payloads:?}"
            );
            completed.push(id);
        }
        let has_next = obj.get("hasNext").and_then(Value::as_bool);
        let is_last = n + 1 == payloads.len();
        if is_last {
            assert_eq!(has_next, Some(false), "last payload: {payloads:?}");
        } else {
            assert_eq!(has_next, Some(true), "intermediate payload: {payloads:?}");
        }
    }
    announced.sort();
    completed.sort();
    assert_eq!(
        announced, completed,
        "every pending id must complete once: {payloads:?}"
    );
}

/// Request instrumentation hook that records whether `Cancellation` was already
/// marked cancelled when `on_request_cancelled` fired.
#[allow(dead_code)]
pub(crate) struct ObserveCancelOnCancelHook {
    pub(crate) hook_saw_cancelled: Arc<std::sync::atomic::AtomicBool>,
}

impl Instrumentation for ObserveCancelOnCancelHook {
    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        RequestAction::Continue
    }

    fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
        let cancelled = ctx
            .data()
            .get::<artemis_core::Cancellation>()
            .is_some_and(artemis_core::Cancellation::is_cancelled);
        self.hook_saw_cancelled
            .store(cancelled, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Drop guard that records whether `Cancellation` was already cancelled when
/// a cancelled resolver or stream future is dropped.
#[allow(dead_code)]
pub(crate) struct DropCancelObserver {
    pub(crate) cancel: artemis_core::Cancellation,
    pub(crate) saw_cancelled: Arc<std::sync::atomic::AtomicBool>,
}

impl Drop for DropCancelObserver {
    fn drop(&mut self) {
        self.saw_cancelled.store(
            self.cancel.is_cancelled(),
            std::sync::atomic::Ordering::SeqCst,
        );
    }
}
