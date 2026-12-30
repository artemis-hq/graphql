//! Regression tests for `StreamTimeout` / `IncrementalStream` and setup cancel ordering
//! (`ST-1`, `ST-3`).

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use artemis_core::incremental::item_stream;
use artemis_core::{
    Cancellation, ExecuteAction, ExecuteContext, ExecutionInfo, ExecutionRequest,
    ExecutionResponse, FieldError, Instrumentation, NextExecute, RequestAction, RequestContext,
    RequestEndContext, SchemaBuilder, Value, execute_incremental, is_timeout_response,
};
use futures_core::Stream;

use crate::common::{TokioTimer, sleep_past_deadline};

/// Deadline for tests that cross it on purpose with [`sleep_past_deadline`].
///
/// It is long enough that building the schema and reaching the sleep cannot
/// cross it first on a loaded machine; each test then waits out the rest.
const REACHABLE_DEADLINE: Duration = Duration::from_millis(500);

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
        .timeout(Some(REACHABLE_DEADLINE));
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
        .timeout(Some(REACHABLE_DEADLINE));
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

// ---------------------------------------------------------------------------
// Timed incremental execution commit & cancellation regression tests
// ---------------------------------------------------------------------------

struct TrackExecAndRequestHooks {
    events: Arc<Mutex<Vec<&'static str>>>,
    sleep_on_exec_end_call: Option<usize>,
    respond_after_deadline: bool,
    wrap_future: bool,
    deadline: Instant,
    exec_end_calls: AtomicUsize,
}

impl TrackExecAndRequestHooks {
    fn new(events: Arc<Mutex<Vec<&'static str>>>, deadline: Instant) -> Self {
        Self {
            events,
            sleep_on_exec_end_call: None,
            respond_after_deadline: false,
            wrap_future: false,
            deadline,
            exec_end_calls: AtomicUsize::new(0),
        }
    }
}

impl Instrumentation for TrackExecAndRequestHooks {
    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.events.lock().unwrap().push("req_start");
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        _ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        self.events.lock().unwrap().push("req_end");
    }

    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
        self.events.lock().unwrap().push("req_cancel");
    }

    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("exec_start");
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        if self.respond_after_deadline {
            sleep_past_deadline(Some(self.deadline));
            return ExecuteAction::Respond(ExecutionResponse::new(
                Some(Value::object([("ok", Value::from("cached"))])),
                Vec::new(),
            ));
        }
        if self.wrap_future {
            return ExecuteAction::Future(Box::pin(async move { next.run(ctx).await }));
        }
        ExecuteAction::Continue(ctx, next)
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        let n = self.exec_end_calls.fetch_add(1, Ordering::SeqCst) + 1;
        self.events.lock().unwrap().push("exec_end");
        if self.sleep_on_exec_end_call == Some(n) {
            sleep_past_deadline(Some(self.deadline));
        }
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("exec_cancel");
    }
}

struct InnerExecHook {
    events: Arc<Mutex<Vec<&'static str>>>,
    sleep_on_exec_end_call: Option<usize>,
    deadline: Instant,
    exec_end_calls: AtomicUsize,
}

impl Instrumentation for InnerExecHook {
    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("inner_exec_start");
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        let n = self.exec_end_calls.fetch_add(1, Ordering::SeqCst) + 1;
        self.events.lock().unwrap().push("inner_exec_end");
        if self.sleep_on_exec_end_call == Some(n) {
            sleep_past_deadline(Some(self.deadline));
        }
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("inner_exec_cancel");
    }
}

/// Bug 1a: Deadline expiring during `run_initial` body on an `InitialComplete`
/// incremental query must NOT call `on_execute_end` (split-brain with
/// `on_request_cancelled` + `request_timeout_response()`).
#[tokio::test]
async fn timed_incremental_initial_complete_body_timeout_cancels_execute_hooks() {
    for wrap_future in [false, true] {
        let events = Arc::new(Mutex::new(Vec::new()));
        let deadline = Instant::now() + REACHABLE_DEADLINE;
        let schema = SchemaBuilder::new()
            .add_sdl("type Obj { x: String! } type Query { ok: String! empty: Obj }")
            .incremental_delivery(true)
            .sync_resolver("Query", "ok", move |_| {
                sleep_past_deadline(Some(deadline));
                Ok(Value::from("late"))
            })
            .sync_resolver("Query", "empty", |_| Ok(Value::Null))
            .build()
            .expect("valid schema");

        let mut hook = TrackExecAndRequestHooks::new(Arc::clone(&events), deadline);
        hook.wrap_future = wrap_future;
        let req = ExecutionRequest::new("{ ok empty { ... @defer { x } } }")
            .instrumentation(Arc::new(hook))
            .deadline(Some(deadline));
        let mut stream = execute_incremental(&schema, req)
            .await
            .expect("stream starts");

        let payload = stream.next().await.expect("timeout payload");
        assert!(stream.next().await.is_none());
        assert!(
            is_timeout_response(&payload),
            "wrap_future={wrap_future}: expected request timeout response, got {payload:?}"
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec!["req_start", "exec_start", "exec_cancel", "req_cancel"],
            "wrap_future={wrap_future}: must cancel execute hook (no split-brain exec_end + req_cancel)"
        );
    }
}

/// Bug 1a (Respond): `wrap_execute` returning `ExecuteAction::Respond` after
/// deadline on `run_initial` must cancel execute and request hooks cleanly.
#[tokio::test]
async fn timed_incremental_initial_complete_respond_after_deadline_cancels_hooks() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let deadline = Instant::now() + REACHABLE_DEADLINE;
    let schema = SchemaBuilder::new()
        .add_sdl("type Obj { x: String! } type Query { ok: String! empty: Obj }")
        .incremental_delivery(true)
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .sync_resolver("Query", "empty", |_| Ok(Value::Null))
        .build()
        .expect("valid schema");

    let mut hook = TrackExecAndRequestHooks::new(Arc::clone(&events), deadline);
    hook.respond_after_deadline = true;
    let req = ExecutionRequest::new("{ ok empty { ... @defer { x } } }")
        .instrumentation(Arc::new(hook))
        .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");

    let payload = stream.next().await.expect("timeout payload");
    assert!(stream.next().await.is_none());
    assert!(is_timeout_response(&payload));
    assert_eq!(
        *events.lock().unwrap(),
        vec!["req_start", "exec_start", "exec_cancel", "req_cancel"]
    );
}

/// Bug 1b: Deadline expiring DURING `on_execute_end` on an `InitialComplete`
/// incremental query must preserve the committed response and run `on_request_end`
/// (both single-layer and nested `NextExecute::run`).
#[tokio::test]
async fn timed_incremental_initial_complete_deadline_during_on_execute_end_preserves_response() {
    for nested in [false, true] {
        let events = Arc::new(Mutex::new(Vec::new()));
        let deadline = Instant::now() + REACHABLE_DEADLINE;
        let schema = SchemaBuilder::new()
            .add_sdl("type Obj { x: String! } type Query { ok: String! empty: Obj }")
            .incremental_delivery(true)
            .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
            .sync_resolver("Query", "empty", |_| Ok(Value::Null))
            .build()
            .expect("valid schema");

        let mut outer = TrackExecAndRequestHooks::new(Arc::clone(&events), deadline);
        outer.wrap_future = nested;
        if !nested {
            outer.sleep_on_exec_end_call = Some(1);
        }
        let mut req = ExecutionRequest::new("{ ok empty { ... @defer { x } } }")
            .instrumentation(Arc::new(outer))
            .deadline(Some(deadline));
        if nested {
            req = req.instrumentation(Arc::new(InnerExecHook {
                events: Arc::clone(&events),
                sleep_on_exec_end_call: Some(1),
                deadline,
                exec_end_calls: AtomicUsize::new(0),
            }));
        }
        let mut stream = execute_incremental(&schema, req)
            .await
            .expect("stream starts");

        let payload = stream.next().await.expect("final payload");
        assert!(stream.next().await.is_none());
        assert!(
            !is_timeout_response(&payload),
            "nested={nested}: deadline expiring during on_execute_end must preserve InitialComplete payload: {payload:?}"
        );
        assert_eq!(
            payload
                .data
                .as_ref()
                .and_then(Value::as_object)
                .and_then(|o| o.get("ok")),
            Some(&Value::from("done"))
        );
        let expected = if nested {
            vec![
                "req_start",
                "exec_start",
                "inner_exec_start",
                "inner_exec_end",
                "exec_end",
                "req_end",
            ]
        } else {
            vec!["req_start", "exec_start", "exec_end", "req_end"]
        };
        assert_eq!(*events.lock().unwrap(), expected, "nested={nested}");
    }
}

/// Bug 1c: Deadline expiring during the last deferred group or last stream batch
/// body (before `on_execute_end`) must cancel that unit's execute hook and
/// request hook cleanly (no `exec_end` + `req_cancel` split-brain).
#[tokio::test]
async fn timed_incremental_last_deferred_group_timeout_cancels_execute_hooks() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let deadline = Instant::now() + REACHABLE_DEADLINE;
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! deferred: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("first")))
        .async_resolver("Query", "deferred", move |_| async move {
            tokio::task::yield_now().await;
            sleep_past_deadline(Some(deadline));
            Ok(Value::from("late"))
        })
        .build()
        .expect("valid schema");

    let hook = TrackExecAndRequestHooks::new(Arc::clone(&events), deadline);
    let req = ExecutionRequest::new("{ fast ... @defer { deferred } }")
        .instrumentation(Arc::new(hook))
        .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");

    let first = stream.next().await.expect("initial payload");
    assert!(!first.is_last());
    let second = stream.next().await.expect("timeout payload");
    assert!(stream.next().await.is_none());
    assert!(
        is_timeout_response(&second),
        "expected incremental timeout response, got {second:?}"
    );
    assert!(second.is_last());
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "req_start",
            "exec_start",
            "exec_end",
            "exec_start",
            "exec_cancel",
            "req_cancel",
        ]
    );
}

struct PollFnStream<F>(F);

impl<F> Unpin for PollFnStream<F> {}

impl<F> Stream for PollFnStream<F>
where
    F: FnMut() -> Poll<Option<Result<Value, FieldError>>>,
{
    type Item = Result<Value, FieldError>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        (self.0)()
    }
}

/// Bug 1c (stream batch): Deadline expiring during the final `@stream` batch
/// body must cancel that batch's execute hook cleanly (no split-brain).
#[tokio::test]
async fn timed_incremental_last_stream_batch_timeout_cancels_execute_hooks() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let deadline = Instant::now() + REACHABLE_DEADLINE;
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { items: [String!]! }")
        .incremental_delivery(true)
        .async_list_stream("Query", "items", move |_| async move {
            let mut idx = 0usize;
            Ok(item_stream(PollFnStream(move || {
                if idx == 0 {
                    idx = 1;
                    Poll::Ready(Some(Ok(Value::from("a"))))
                } else if idx == 1 {
                    idx = 2;
                    sleep_past_deadline(Some(deadline));
                    Poll::Ready(Some(Ok(Value::from("late"))))
                } else {
                    Poll::Ready(None)
                }
            })))
        })
        .build()
        .expect("valid schema");

    let hook = TrackExecAndRequestHooks::new(Arc::clone(&events), deadline);
    let req = ExecutionRequest::new("{ items @stream(initialCount: 1) }")
        .instrumentation(Arc::new(hook))
        .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");

    let first = stream.next().await.expect("initial payload");
    assert!(!first.is_last());
    let second = stream.next().await.expect("timeout payload");
    assert!(stream.next().await.is_none());
    assert!(is_timeout_response(&second));
    assert!(second.is_last());
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "req_start",
            "exec_start",
            "exec_end",
            "exec_start",
            "exec_cancel",
            "req_cancel",
        ]
    );
}

/// Bug 1d: Deadline expiring DURING `on_execute_end` of the final deferred group
/// (both async via `NextCompletions` and sync via `to_start`) must preserve
/// `LastPayload` and run `on_request_end` (no split-brain).
#[tokio::test]
async fn timed_incremental_last_deferred_group_deadline_during_on_execute_end_preserves_payload() {
    for async_deferred in [false, true] {
        let events = Arc::new(Mutex::new(Vec::new()));
        let deadline = Instant::now() + REACHABLE_DEADLINE;
        let builder = SchemaBuilder::new()
            .add_sdl("type Query { fast: String! deferred: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "fast", |_| Ok(Value::from("first")));
        let schema = if async_deferred {
            builder
                .async_resolver("Query", "deferred", |_| async {
                    tokio::task::yield_now().await;
                    Ok(Value::from("second"))
                })
                .build()
                .expect("valid schema")
        } else {
            builder
                .sync_resolver("Query", "deferred", |_| Ok(Value::from("second")))
                .build()
                .expect("valid schema")
        };

        let mut hook = TrackExecAndRequestHooks::new(Arc::clone(&events), deadline);
        hook.sleep_on_exec_end_call = Some(2);
        let req = ExecutionRequest::new("{ fast ... @defer { deferred } }")
            .instrumentation(Arc::new(hook))
            .deadline(Some(deadline));
        let mut stream = execute_incremental(&schema, req)
            .await
            .expect("stream starts");

        let first = stream.next().await.expect("initial payload");
        assert!(!first.is_last());
        let last = stream.next().await.expect("last payload");
        assert!(stream.next().await.is_none());
        assert!(
            !is_timeout_response(&last),
            "async_deferred={async_deferred}: deadline expiring during final unit on_execute_end must preserve LastPayload: {last:?}"
        );
        assert!(last.is_last());
        let parts = last.incremental.as_ref().expect("incremental parts");
        assert_eq!(parts.completed.len(), 1);
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "req_start",
                "exec_start",
                "exec_end",
                "exec_start",
                "exec_end",
                "req_end",
            ],
            "async_deferred={async_deferred}"
        );
    }
}

/// Bug 2a: If `run_initial` exceeds the deadline on a multi-payload incremental
/// query, `publish` must NOT emit a post-deadline `InitialWithPending`
/// (`hasNext: true`) payload; it must abort with `request_timeout_response()`.
#[tokio::test]
async fn timed_incremental_slow_initial_does_not_emit_post_deadline_has_next_payload() {
    for with_exec_hook in [false, true] {
        let events = Arc::new(Mutex::new(Vec::new()));
        let deferred_ran = Arc::new(AtomicBool::new(false));
        let dr = Arc::clone(&deferred_ran);
        let deadline = Instant::now() + REACHABLE_DEADLINE;
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { slow: String! deferred: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "slow", move |_| {
                sleep_past_deadline(Some(deadline));
                Ok(Value::from("late"))
            })
            .sync_resolver("Query", "deferred", move |_| {
                dr.store(true, Ordering::SeqCst);
                Ok(Value::from("never"))
            })
            .build()
            .expect("valid schema");

        let mut req =
            ExecutionRequest::new("{ slow ... @defer { deferred } }").deadline(Some(deadline));
        if with_exec_hook {
            req = req.instrumentation(Arc::new(TrackExecAndRequestHooks::new(
                Arc::clone(&events),
                deadline,
            )));
        }
        let mut stream = execute_incremental(&schema, req)
            .await
            .expect("stream starts");

        let first = stream.next().await.expect("timeout response");
        assert!(stream.next().await.is_none());
        assert!(
            is_timeout_response(&first),
            "with_exec_hook={with_exec_hook}: must yield request_timeout_response, not hasNext:true payload: {first:?}"
        );
        assert!(
            first.is_last(),
            "with_exec_hook={with_exec_hook}: timeout response must be terminal (not hasNext:true)"
        );
        assert!(
            first.data.is_none(),
            "with_exec_hook={with_exec_hook}: pre-initial timeout must be request_timeout_response (no data)"
        );
        assert!(!deferred_ran.load(Ordering::SeqCst));
        if with_exec_hook {
            assert_eq!(
                *events.lock().unwrap(),
                vec!["req_start", "exec_start", "exec_cancel", "req_cancel"]
            );
        }
    }
}

/// Bug 2b: If an intermediate follow-up unit exceeds the deadline while another
/// deferred unit is still pending, `publish` must NOT emit a post-deadline
/// `hasNext: true` follow-up payload; it must abort with
/// `incremental_timeout_response()`.
#[tokio::test]
async fn timed_incremental_slow_followup_does_not_emit_post_deadline_has_next_payload() {
    let deadline = Instant::now() + REACHABLE_DEADLINE;
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! slowA: String! pendingB: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("init")))
        .sync_resolver("Query", "slowA", move |_| {
            sleep_past_deadline(Some(deadline));
            Ok(Value::from("lateA"))
        })
        .async_resolver("Query", "pendingB", |_| async {
            std::future::pending::<()>().await;
            Ok(Value::from("neverB"))
        })
        .build()
        .expect("valid schema");

    let req = ExecutionRequest::new(
        "{ fast ... @defer(label: \"a\") { slowA } ... @defer(label: \"b\") { pendingB } }",
    )
    .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");

    let first = stream.next().await.expect("initial payload");
    assert!(!first.is_last());
    let second = stream.next().await.expect("timeout payload");
    assert!(stream.next().await.is_none());
    assert!(
        is_timeout_response(&second),
        "must yield incremental_timeout_response, not post-deadline hasNext:true follow-up: {second:?}"
    );
    assert!(second.is_last());
}

/// Bug 3a: Serial mutation spine fields in `execute_fields_step` must stop
/// cooperatively once cancelled and not invoke subsequent mutations.
#[tokio::test]
async fn timed_incremental_serial_mutation_spine_stops_on_cancellation() {
    let m2_called = Arc::new(AtomicBool::new(false));
    let m2c = Arc::clone(&m2_called);
    let deadline = Instant::now() + REACHABLE_DEADLINE;

    let schema = SchemaBuilder::new()
        .add_sdl(
            "type Box { x: String! } type Query { ok: String } type Mutation { m1: Box! m2: Box! }",
        )
        .incremental_delivery(true)
        .sync_resolver("Mutation", "m1", move |_| {
            sleep_past_deadline(Some(deadline));
            Ok(Value::object([("x", Value::from("1"))]))
        })
        .sync_resolver("Mutation", "m2", move |_| {
            m2c.store(true, Ordering::SeqCst);
            Ok(Value::object([("x", Value::from("2"))]))
        })
        .build()
        .expect("valid schema");

    let req = ExecutionRequest::new("mutation { m1 { ... @defer { x } } m2 { ... @defer { x } } }")
        .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");
    let resp = stream.next().await.expect("timeout response");
    assert!(is_timeout_response(&resp));
    assert!(
        !m2_called.load(Ordering::SeqCst),
        "second serial mutation spine field must NOT run after deadline expired"
    );
}

/// Bug 3b: Parallel spine fields in `execute_fields_step` must stop starting
/// later resolvers once cancelled.
#[tokio::test]
async fn timed_incremental_parallel_spine_fields_stop_on_cancellation() {
    let second_called = Arc::new(AtomicBool::new(false));
    let sc = Arc::clone(&second_called);
    let deadline = Instant::now() + REACHABLE_DEADLINE;

    let schema = SchemaBuilder::new()
        .add_sdl("type Box { x: String! } type Query { a: Box! b: Box! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "a", move |_| {
            sleep_past_deadline(Some(deadline));
            Ok(Value::object([("x", Value::from("a"))]))
        })
        .sync_resolver("Query", "b", move |_| {
            sc.store(true, Ordering::SeqCst);
            Ok(Value::object([("x", Value::from("b"))]))
        })
        .build()
        .expect("valid schema");

    let req = ExecutionRequest::new("{ a { ... @defer { x } } b { ... @defer { x } } }")
        .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");
    let resp = stream.next().await.expect("timeout response");
    assert!(is_timeout_response(&resp));
    assert!(
        !second_called.load(Ordering::SeqCst),
        "second parallel spine field must NOT run after deadline expired"
    );
}

/// Bug 3c: `complete_list` (`Resolved::Stream` pull loop) and
/// `complete_delegated_items` must stop cooperatively on cancellation without
/// pulling extra stream items or resolving later items.
#[tokio::test]
async fn timed_incremental_list_and_stream_initial_loops_stop_on_cancellation() {
    // 1. `complete_list` Resolved::Stream pull loop (initialCount: 3)
    let pulls = Arc::new(AtomicUsize::new(0));
    let pulls_cl = Arc::clone(&pulls);
    let deadline = Instant::now() + REACHABLE_DEADLINE;
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { items: [String!]! }")
        .incremental_delivery(true)
        .async_list_stream("Query", "items", move |_| {
            let pulls_cl = Arc::clone(&pulls_cl);
            async move {
                let mut i = 0usize;
                Ok(item_stream(PollFnStream(move || {
                    pulls_cl.fetch_add(1, Ordering::SeqCst);
                    if i == 0 {
                        i = 1;
                        sleep_past_deadline(Some(deadline));
                        Poll::Ready(Some(Ok(Value::from("0"))))
                    } else {
                        i += 1;
                        Poll::Ready(Some(Ok(Value::from("should_not_pull"))))
                    }
                })))
            }
        })
        .build()
        .expect("valid schema");

    let req = ExecutionRequest::new("{ items @stream(initialCount: 3) }").deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");
    let resp = stream.next().await.expect("timeout response");
    assert!(is_timeout_response(&resp));
    assert_eq!(
        pulls.load(Ordering::SeqCst),
        1,
        "complete_list Resolved::Stream loop must NOT pull item 1 after item 0 expired deadline"
    );

    // 2. `complete_delegated_items` (force_general = true to exercise non-compiled path)
    let item_calls = Arc::new(AtomicUsize::new(0));
    let ic = Arc::clone(&item_calls);
    let deadline2 = Instant::now() + REACHABLE_DEADLINE;
    let schema2 = SchemaBuilder::new()
        .add_sdl("type Item { v: String! } type Query { items: [Item!]! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                Value::object([("id", Value::from("0"))]),
                Value::object([("id", Value::from("1"))]),
                Value::object([("id", Value::from("2"))]),
            ]))
        })
        .sync_resolver("Item", "v", move |_| {
            let n = ic.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                sleep_past_deadline(Some(deadline2));
            }
            Ok(Value::from("ok"))
        })
        .build()
        .expect("valid schema");

    let mut req2 =
        ExecutionRequest::new("{ items @stream(initialCount: 3) { v } }").deadline(Some(deadline2));
    req2.data
        .insert(artemis_core::incremental::__private::IncrementalPathProbe::force_general());
    let mut stream2 = execute_incremental(&schema2, req2)
        .await
        .expect("stream starts");
    let resp2 = stream2.next().await.expect("timeout response");
    assert!(is_timeout_response(&resp2));
    assert_eq!(
        item_calls.load(Ordering::SeqCst),
        1,
        "complete_delegated_items must NOT resolve item 1 after item 0 expired deadline"
    );
}

struct SleepBeforeNextExecute {
    events: Arc<Mutex<Vec<&'static str>>>,
    deadline: Instant,
}

impl Instrumentation for SleepBeforeNextExecute {
    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.events.lock().unwrap().push("req_start");
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        _ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        self.events.lock().unwrap().push("req_end");
    }

    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
        self.events.lock().unwrap().push("req_cancel");
    }

    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("exec_start");
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        let deadline = self.deadline;
        ExecuteAction::Future(Box::pin(async move {
            sleep_past_deadline(Some(deadline));
            next.run(ctx).await
        }))
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.events.lock().unwrap().push("exec_end");
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("exec_cancel");
    }
}

/// Hostile sequence: nested `NextExecute::run` cancellation (both when deadline
/// expires inside inner body and when outer `wrap_execute` expires before
/// calling `next.run`) must never split-brain inner/outer execute hooks or
/// start inner hooks after cancellation.
#[tokio::test]
async fn timed_incremental_nested_execute_cancellation_pairs_all_layers() {
    // 1. Deadline expires inside body -> inner_exec_cancel, exec_cancel, req_cancel
    let events = Arc::new(Mutex::new(Vec::new()));
    let deadline = Instant::now() + REACHABLE_DEADLINE;
    let schema = SchemaBuilder::new()
        .add_sdl("type Obj { x: String! } type Query { ok: String! empty: Obj }")
        .incremental_delivery(true)
        .sync_resolver("Query", "ok", move |_| {
            sleep_past_deadline(Some(deadline));
            Ok(Value::from("late"))
        })
        .sync_resolver("Query", "empty", |_| Ok(Value::Null))
        .build()
        .expect("valid schema");

    let mut outer = TrackExecAndRequestHooks::new(Arc::clone(&events), deadline);
    outer.wrap_future = true;
    let inner = InnerExecHook {
        events: Arc::clone(&events),
        sleep_on_exec_end_call: None,
        deadline,
        exec_end_calls: AtomicUsize::new(0),
    };
    let req = ExecutionRequest::new("{ ok empty { ... @defer { x } } }")
        .instrumentation(Arc::new(outer))
        .instrumentation(Arc::new(inner))
        .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");
    let resp = stream.next().await.expect("timeout response");
    assert!(stream.next().await.is_none());
    assert!(is_timeout_response(&resp));
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "req_start",
            "exec_start",
            "inner_exec_start",
            "inner_exec_cancel",
            "exec_cancel",
            "req_cancel",
        ]
    );

    // 2. Outer `wrap_execute` expires deadline BEFORE calling `next.run`:
    // inner `on_execute_start` must NOT even fire.
    let events2 = Arc::new(Mutex::new(Vec::new()));
    let deadline2 = Instant::now() + REACHABLE_DEADLINE;
    let schema2 = SchemaBuilder::new()
        .add_sdl("type Obj { x: String! } type Query { ok: String! empty: Obj }")
        .incremental_delivery(true)
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .sync_resolver("Query", "empty", |_| Ok(Value::Null))
        .build()
        .expect("valid schema");
    let req2 = ExecutionRequest::new("{ ok empty { ... @defer { x } } }")
        .instrumentation(Arc::new(SleepBeforeNextExecute {
            events: Arc::clone(&events2),
            deadline: deadline2,
        }))
        .instrumentation(Arc::new(InnerExecHook {
            events: Arc::clone(&events2),
            sleep_on_exec_end_call: None,
            deadline: deadline2,
            exec_end_calls: AtomicUsize::new(0),
        }))
        .deadline(Some(deadline2));
    let mut stream2 = execute_incremental(&schema2, req2)
        .await
        .expect("stream starts");
    let resp2 = stream2.next().await.expect("timeout response");
    assert!(stream2.next().await.is_none());
    assert!(is_timeout_response(&resp2));
    assert_eq!(
        *events2.lock().unwrap(),
        vec!["req_start", "exec_start", "exec_cancel", "req_cancel"]
    );
}

/// Hostile sequence: deadline expiring during `on_execute_end` of the final
/// `@stream` batch must preserve `LastPayload` and run `on_request_end`.
#[tokio::test]
async fn timed_incremental_last_stream_batch_deadline_during_on_execute_end_preserves_payload() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let deadline = Instant::now() + REACHABLE_DEADLINE;
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { items: [String!]! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![Value::from("a"), Value::from("b")]))
        })
        .build()
        .expect("valid schema");

    let mut hook = TrackExecAndRequestHooks::new(Arc::clone(&events), deadline);
    hook.sleep_on_exec_end_call = Some(2);
    let req = ExecutionRequest::new("{ items @stream(initialCount: 1) }")
        .instrumentation(Arc::new(hook))
        .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");

    let first = stream.next().await.expect("initial payload");
    assert!(!first.is_last());
    let last = stream.next().await.expect("last payload");
    assert!(stream.next().await.is_none());
    assert!(
        !is_timeout_response(&last),
        "deadline expiring during final stream batch on_execute_end must preserve LastPayload: {last:?}"
    );
    assert!(last.is_last());
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "req_start",
            "exec_start",
            "exec_end",
            "exec_start",
            "exec_end",
            "req_end",
        ]
    );
}

/// Hostile sequence: deadline expiring during `on_execute_end` of an initial
/// unit WITH pending deferred work must abort before emitting `InitialWithPending`
/// (no post-deadline `hasNext: true` payload) and never start the deferred unit.
#[tokio::test]
async fn timed_incremental_initial_with_pending_deadline_during_exec_end_aborts_before_emit() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let deferred_ran = Arc::new(AtomicBool::new(false));
    let dr = Arc::clone(&deferred_ran);
    let deadline = Instant::now() + REACHABLE_DEADLINE;
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! deferred: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("ok")))
        .sync_resolver("Query", "deferred", move |_| {
            dr.store(true, Ordering::SeqCst);
            Ok(Value::from("never"))
        })
        .build()
        .expect("valid schema");

    let mut hook = TrackExecAndRequestHooks::new(Arc::clone(&events), deadline);
    hook.sleep_on_exec_end_call = Some(1);
    let req = ExecutionRequest::new("{ fast ... @defer { deferred } }")
        .instrumentation(Arc::new(hook))
        .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");

    let resp = stream.next().await.expect("timeout response");
    assert!(stream.next().await.is_none());
    assert!(is_timeout_response(&resp));
    assert!(resp.data.is_none());
    assert!(!deferred_ran.load(Ordering::SeqCst));
    assert_eq!(
        *events.lock().unwrap(),
        vec!["req_start", "exec_start", "exec_end", "req_cancel"]
    );
}

/// Hostile sequence: `start_group_step` `SingleLeafGroup` fast path & sibling
/// queued group must abort cooperatively once cancelled and never invoke the
/// sibling deferred resolver.
#[tokio::test]
async fn timed_incremental_start_group_step_single_leaf_and_sibling_stop_on_cancellation() {
    let sibling_ran = Arc::new(AtomicBool::new(false));
    let sr = Arc::clone(&sibling_ran);
    let deadline = Instant::now() + REACHABLE_DEADLINE;
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! slowLeaf: String! siblingLeaf: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("ok")))
        .sync_resolver("Query", "slowLeaf", move |_| {
            sleep_past_deadline(Some(deadline));
            Ok(Value::from("late"))
        })
        .sync_resolver("Query", "siblingLeaf", move |_| {
            sr.store(true, Ordering::SeqCst);
            Ok(Value::from("never"))
        })
        .build()
        .expect("valid schema");

    let req = ExecutionRequest::new(
        "{ fast ... @defer(label: \"a\") { slowLeaf } ... @defer(label: \"b\") { siblingLeaf } }",
    )
    .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");

    let first = stream.next().await.expect("initial payload");
    assert!(!first.is_last());
    let second = stream.next().await.expect("timeout response");
    assert!(stream.next().await.is_none());
    assert!(is_timeout_response(&second));
    assert!(second.is_last());
    assert!(
        !sibling_ran.load(Ordering::SeqCst),
        "sibling deferred group must NOT start after slowLeaf exceeded deadline"
    );
}

/// Hostile sequence: serial async mutation spine (`execute_fields_step` async
/// `rest` loop) must stop after an async mutation expires the deadline.
#[tokio::test]
async fn timed_incremental_serial_async_mutation_spine_stops_on_cancellation() {
    let m2_called = Arc::new(AtomicBool::new(false));
    let m2c = Arc::clone(&m2_called);
    let deadline = Instant::now() + REACHABLE_DEADLINE;

    let schema = SchemaBuilder::new()
        .add_sdl(
            "type Box { x: String! } type Query { ok: String } type Mutation { m1: Box! m2: Box! }",
        )
        .incremental_delivery(true)
        .async_resolver("Mutation", "m1", move |_| async move {
            tokio::task::yield_now().await;
            sleep_past_deadline(Some(deadline));
            Ok(Value::object([("x", Value::from("1"))]))
        })
        .sync_resolver("Mutation", "m2", move |_| {
            m2c.store(true, Ordering::SeqCst);
            Ok(Value::object([("x", Value::from("2"))]))
        })
        .build()
        .expect("valid schema");

    let req = ExecutionRequest::new("mutation { m1 { ... @defer { x } } m2 { ... @defer { x } } }")
        .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");
    let resp = stream.next().await.expect("timeout response");
    assert!(stream.next().await.is_none());
    assert!(is_timeout_response(&resp));
    assert!(
        !m2_called.load(Ordering::SeqCst),
        "second async serial mutation spine field must NOT run after deadline expired"
    );
}

/// `on_execute_end` sleeps past the deadline on call `slow_call`; every other
/// lifecycle hook only records.
fn slow_exec_end_hook(
    events: &Arc<Mutex<Vec<&'static str>>>,
    deadline: Instant,
    slow_call: usize,
) -> Arc<dyn Instrumentation> {
    let mut hook = TrackExecAndRequestHooks::new(Arc::clone(events), deadline);
    hook.sleep_on_exec_end_call = Some(slow_call);
    Arc::new(hook)
}

/// Hostile sequence: the unit that ends the response fails its fragments (which
/// kills a sibling unit) and its `on_execute_end` crosses the deadline before
/// that sibling is polled or started in the same pass. The dead sibling's
/// timeout must not discard the committed `LastPayload`.
#[tokio::test]
async fn timed_incremental_timed_out_dead_sibling_preserves_committed_last_payload() {
    for async_fields in [false, true] {
        let events = Arc::new(Mutex::new(Vec::new()));
        let deadline = Instant::now() + REACHABLE_DEADLINE;
        let mut builder = SchemaBuilder::new()
            .add_sdl("type Query { fast: String! a: String! b: String! c: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "fast", |_| Ok(Value::from("first")));
        for name in ["a", "b", "c"] {
            let result = move || {
                if name == "b" {
                    Err(FieldError::new("b failed"))
                } else {
                    Ok(Value::from(name))
                }
            };
            builder = if async_fields {
                builder.async_resolver("Query", name, move |_| async move {
                    tokio::task::yield_now().await;
                    result()
                })
            } else {
                builder.sync_resolver("Query", name, move |_| result())
            };
        }
        let schema = builder.build().expect("valid schema");

        // Units: initial, `a` (fragment 1), `b` (both fragments), `c` (fragment 2).
        // `b` fails both fragments, so nothing is left once it commits.
        let req = ExecutionRequest::new(
            "{ fast ... @defer(label: \"1\") { a b } ... @defer(label: \"2\") { b c } }",
        )
        .instrumentation(slow_exec_end_hook(&events, deadline, 3))
        .deadline(Some(deadline));
        let mut stream = execute_incremental(&schema, req)
            .await
            .expect("stream starts");

        let first = stream.next().await.expect("initial payload");
        assert!(!first.is_last());
        let last = stream.next().await.expect("last payload");
        assert!(stream.next().await.is_none());
        assert!(
            !is_timeout_response(&last),
            "async_fields={async_fields}: a dead sibling's timeout discarded LastPayload: {last:?}"
        );
        assert!(last.is_last());
        let parts = last.incremental.as_ref().expect("incremental parts");
        assert_eq!(parts.completed.len(), 2);

        let mut expected = vec!["req_start", "exec_start", "exec_end"];
        if async_fields {
            // All three start before any completes; `c` is cancelled by its
            // own commit gate.
            expected.extend(["exec_start", "exec_start", "exec_start"]);
            expected.extend(["exec_end", "exec_end", "exec_cancel"]);
        } else {
            // `c` never starts.
            expected.extend(["exec_start", "exec_end", "exec_start", "exec_end"]);
        }
        expected.push("req_end");
        assert_eq!(
            *events.lock().unwrap(),
            expected,
            "async_fields={async_fields}"
        );
    }
}

/// Hostile sequence: one pass releases a nested fragment's unit and then fails
/// that fragment, so only a dead unit is queued when the deadline (crossed in
/// the failing unit's `on_execute_end`) is checked. `LastPayload` must survive.
#[tokio::test]
async fn timed_incremental_dead_queued_unit_preserves_committed_last_payload() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let dead_ran = Arc::new(AtomicBool::new(false));
    let dr = Arc::clone(&dead_ran);
    let deadline = Instant::now() + REACHABLE_DEADLINE;
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! x: String! dead: String! y: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("first")))
        .sync_resolver("Query", "x", |_| Ok(Value::from("x")))
        .sync_resolver("Query", "dead", move |_| {
            dr.store(true, Ordering::SeqCst);
            Ok(Value::from("never"))
        })
        .sync_resolver("Query", "y", |_| Err(FieldError::new("y failed")))
        .build()
        .expect("valid schema");

    // `x` completes "outer", which releases "inner" and queues `dead`; `y` then
    // fails "inner" and "other" in the same pass.
    let req = ExecutionRequest::new(
        "{ fast \
           ... @defer(label: \"outer\") { x ... @defer(label: \"inner\") { dead y } } \
           ... @defer(label: \"other\") { y } }",
    )
    .instrumentation(slow_exec_end_hook(&events, deadline, 3))
    .deadline(Some(deadline));
    let mut stream = execute_incremental(&schema, req)
        .await
        .expect("stream starts");

    let first = stream.next().await.expect("initial payload");
    assert!(!first.is_last());
    let last = stream.next().await.expect("last payload");
    assert!(stream.next().await.is_none());
    assert!(
        !is_timeout_response(&last),
        "a dead queued unit discarded LastPayload: {last:?}"
    );
    assert!(last.is_last());
    assert!(!dead_ran.load(Ordering::SeqCst));
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "req_start",
            "exec_start",
            "exec_end",
            "exec_start",
            "exec_end",
            "exec_start",
            "exec_end",
            "req_end",
        ]
    );
}

/// `wrap_execute` crosses the deadline, then lets execution continue.
struct SlowContinue {
    events: Arc<Mutex<Vec<&'static str>>>,
    deadline: Instant,
}

impl Instrumentation for SlowContinue {
    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("slow_start");
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        sleep_past_deadline(Some(self.deadline));
        ExecuteAction::Continue(ctx, next)
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.events.lock().unwrap().push("slow_end");
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("slow_cancel");
    }
}

/// Hostile sequence: a layer whose `wrap_execute` crosses the deadline and
/// returns `Continue` must not let the next layer's `on_execute_start` run, in
/// the outer chain (`nested == false`), inside `NextExecute::run`
/// (`nested == true`), or in single-response execution (`incremental == false`).
#[tokio::test]
async fn timed_execute_slow_continue_does_not_start_later_layers() {
    for incremental in [true, false] {
        for nested in [false, true] {
            let events = Arc::new(Mutex::new(Vec::new()));
            let ran = Arc::new(AtomicBool::new(false));
            let r = Arc::clone(&ran);
            let deadline = Instant::now() + REACHABLE_DEADLINE;
            let schema = SchemaBuilder::new()
                .add_sdl("type Obj { x: String! } type Query { ok: String! empty: Obj }")
                .incremental_delivery(true)
                .sync_resolver("Query", "ok", move |_| {
                    r.store(true, Ordering::SeqCst);
                    Ok(Value::from("late"))
                })
                .sync_resolver("Query", "empty", |_| Ok(Value::Null))
                .build()
                .expect("valid schema");

            let mut req = ExecutionRequest::new(if incremental {
                "{ ok empty { ... @defer { x } } }"
            } else {
                "{ ok }"
            })
            .deadline(Some(deadline));
            if nested {
                let mut outer = TrackExecAndRequestHooks::new(Arc::clone(&events), deadline);
                outer.wrap_future = true;
                req = req.instrumentation(Arc::new(outer));
            }
            req = req
                .instrumentation(Arc::new(SlowContinue {
                    events: Arc::clone(&events),
                    deadline,
                }))
                .instrumentation(Arc::new(InnerExecHook {
                    events: Arc::clone(&events),
                    sleep_on_exec_end_call: None,
                    deadline,
                    exec_end_calls: AtomicUsize::new(0),
                }));

            let resp = match execute_incremental(&schema, req).await {
                Ok(mut stream) => {
                    let resp = stream.next().await.expect("timeout response");
                    assert!(stream.next().await.is_none());
                    resp
                }
                Err(resp) => resp,
            };
            let case = format!("incremental={incremental} nested={nested}");
            assert!(is_timeout_response(&resp), "{case}: {resp:?}");
            assert!(!ran.load(Ordering::SeqCst), "{case}");
            let expected = if nested {
                vec![
                    "req_start",
                    "exec_start",
                    "slow_start",
                    "slow_cancel",
                    "exec_cancel",
                    "req_cancel",
                ]
            } else {
                vec!["slow_start", "slow_cancel"]
            };
            assert_eq!(*events.lock().unwrap(), expected, "{case}");
        }
    }
}

// ---------------------------------------------------------------------------
// Inherited `Cancellation` on untimed incremental `@defer` / `@stream`
// (`spec/StreamTimeout.tla`)
// ---------------------------------------------------------------------------

/// Nested untimed `execute_incremental` / `subscribe` carrying an active outer
/// `Cancellation` that expires mid-stream must transition the publisher to
/// `Cancelled`, cancel hooks cleanly, and emit `incremental_timeout_response()`
/// (`hasNext: false`) instead of silently terminating with `None`.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn inherited_cancellation_mid_stream_expiry_emits_incremental_timeout_on_defer_and_stream() {
    for use_subscribe in [false, true] {
        // 1. `@defer` mid-stream expiry
        {
            let events = Arc::new(Mutex::new(Vec::new()));
            let events_for_outer = Arc::clone(&events);
            let nested_payloads: Arc<Mutex<Vec<ExecutionResponse>>> =
                Arc::new(Mutex::new(Vec::new()));
            let nested_payloads_ref = Arc::clone(&nested_payloads);

            let outer_schema = SchemaBuilder::new()
                .add_sdl("type Query { run: String! }")
                .async_resolver("Query", "run", move |ctx| {
                    let events_ref = Arc::clone(&events_for_outer);
                    let payloads_ref = Arc::clone(&nested_payloads_ref);
                    let data = ctx.data.clone();
                    let deadline = data
                        .get::<Cancellation>()
                        .and_then(Cancellation::deadline)
                        .expect("outer deadline");
                    async move {
                        let inner_schema = SchemaBuilder::new()
                            .add_sdl("type Query { fast: String! deferred: String! }")
                            .incremental_delivery(true)
                            .sync_resolver("Query", "fast", |_| Ok(Value::from("first")))
                            .async_resolver("Query", "deferred", move |_| async move {
                                tokio::task::yield_now().await;
                                sleep_past_deadline(Some(deadline));
                                Ok(Value::from("late"))
                            })
                            .build()
                            .expect("valid schema");

                        let hook = TrackExecAndRequestHooks::new(events_ref, deadline);
                        let mut req = ExecutionRequest::new("{ fast ... @defer { deferred } }")
                            .instrumentation(Arc::new(hook));
                        req.data = data;

                        let mut stream = if use_subscribe {
                            artemis_core::subscribe(&inner_schema, req)
                                .await
                                .expect("stream starts")
                        } else {
                            execute_incremental(&inner_schema, req)
                                .await
                                .expect("stream starts")
                        };

                        let mut collected = Vec::new();
                        while let Some(payload) = stream.next().await {
                            collected.push(payload);
                        }
                        *payloads_ref.lock().unwrap() = collected;
                        Ok(Value::from("outer"))
                    }
                })
                .build()
                .expect("valid schema");

            let _ = artemis_core::execute(
                &outer_schema,
                ExecutionRequest::new("{ run }").timeout(Some(Duration::from_millis(80))),
            )
            .await;

            let payloads = std::mem::take(&mut *nested_payloads.lock().unwrap());
            assert_eq!(
                payloads.len(),
                2,
                "use_subscribe={use_subscribe} (@defer): must yield initial + incremental timeout, got {payloads:?}"
            );
            assert!(!payloads[0].is_last());
            assert!(
                is_timeout_response(&payloads[1]),
                "use_subscribe={use_subscribe} (@defer): second payload must be timeout: {:?}",
                payloads[1]
            );
            assert!(
                payloads[1].is_last(),
                "use_subscribe={use_subscribe} (@defer): incremental timeout must set hasNext:false"
            );
            assert!(
                payloads[1].incremental.is_some(),
                "use_subscribe={use_subscribe} (@defer): mid-stream timeout must be incremental_timeout_response"
            );
            assert_eq!(
                *events.lock().unwrap(),
                vec![
                    "req_start",
                    "exec_start",
                    "exec_end",
                    "exec_start",
                    "exec_cancel",
                    "req_cancel",
                ],
                "use_subscribe={use_subscribe} (@defer)"
            );
        }

        // 2. `@stream` mid-stream expiry
        {
            let events = Arc::new(Mutex::new(Vec::new()));
            let events_for_outer = Arc::clone(&events);
            let nested_payloads: Arc<Mutex<Vec<ExecutionResponse>>> =
                Arc::new(Mutex::new(Vec::new()));
            let nested_payloads_ref = Arc::clone(&nested_payloads);

            let outer_schema = SchemaBuilder::new()
                .add_sdl("type Query { run: String! }")
                .async_resolver("Query", "run", move |ctx| {
                    let events_ref = Arc::clone(&events_for_outer);
                    let payloads_ref = Arc::clone(&nested_payloads_ref);
                    let data = ctx.data.clone();
                    let deadline = data
                        .get::<Cancellation>()
                        .and_then(Cancellation::deadline)
                        .expect("outer deadline");
                    async move {
                        let inner_schema = SchemaBuilder::new()
                            .add_sdl("type Query { items: [String!]! }")
                            .incremental_delivery(true)
                            .async_list_stream("Query", "items", move |_| async move {
                                let mut idx = 0usize;
                                Ok(item_stream(PollFnStream(move || {
                                    if idx == 0 {
                                        idx = 1;
                                        Poll::Ready(Some(Ok(Value::from("a"))))
                                    } else if idx == 1 {
                                        idx = 2;
                                        sleep_past_deadline(Some(deadline));
                                        Poll::Ready(Some(Ok(Value::from("late"))))
                                    } else {
                                        Poll::Ready(None)
                                    }
                                })))
                            })
                            .build()
                            .expect("valid schema");

                        let hook = TrackExecAndRequestHooks::new(events_ref, deadline);
                        let mut req = ExecutionRequest::new("{ items @stream(initialCount: 1) }")
                            .instrumentation(Arc::new(hook));
                        req.data = data;

                        let mut stream = if use_subscribe {
                            artemis_core::subscribe(&inner_schema, req)
                                .await
                                .expect("stream starts")
                        } else {
                            execute_incremental(&inner_schema, req)
                                .await
                                .expect("stream starts")
                        };

                        let mut collected = Vec::new();
                        while let Some(payload) = stream.next().await {
                            collected.push(payload);
                        }
                        *payloads_ref.lock().unwrap() = collected;
                        Ok(Value::from("outer"))
                    }
                })
                .build()
                .expect("valid schema");

            let _ = artemis_core::execute(
                &outer_schema,
                ExecutionRequest::new("{ run }").timeout(Some(Duration::from_millis(80))),
            )
            .await;

            let payloads = std::mem::take(&mut *nested_payloads.lock().unwrap());
            assert_eq!(
                payloads.len(),
                2,
                "use_subscribe={use_subscribe} (@stream): must yield initial + incremental timeout, got {payloads:?}"
            );
            assert!(!payloads[0].is_last());
            assert!(is_timeout_response(&payloads[1]));
            assert!(payloads[1].is_last());
            assert!(payloads[1].incremental.is_some());
            assert_eq!(
                *events.lock().unwrap(),
                vec![
                    "req_start",
                    "exec_start",
                    "exec_end",
                    "exec_start",
                    "exec_cancel",
                    "req_cancel",
                ],
                "use_subscribe={use_subscribe} (@stream)"
            );
        }
    }
}

/// Nested untimed `execute_incremental` carrying an active outer `Cancellation`
/// that expires during `run_initial` (before initial payload) must emit
/// `request_timeout_response()` (`data: None, incremental: None`) instead of
/// ending silently with `None`.
#[tokio::test]
async fn inherited_cancellation_pre_initial_expiry_emits_request_timeout() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let events_for_outer = Arc::clone(&events);
    let nested_payloads: Arc<Mutex<Vec<ExecutionResponse>>> = Arc::new(Mutex::new(Vec::new()));
    let nested_payloads_ref = Arc::clone(&nested_payloads);

    let outer_schema = SchemaBuilder::new()
        .add_sdl("type Query { run: String! }")
        .async_resolver("Query", "run", move |ctx| {
            let events_ref = Arc::clone(&events_for_outer);
            let payloads_ref = Arc::clone(&nested_payloads_ref);
            let data = ctx.data.clone();
            let deadline = data
                .get::<Cancellation>()
                .and_then(Cancellation::deadline)
                .expect("outer deadline");
            async move {
                let inner_schema = SchemaBuilder::new()
                    .add_sdl("type Query { slow: String! deferred: String! }")
                    .incremental_delivery(true)
                    .sync_resolver("Query", "slow", move |_| {
                        sleep_past_deadline(Some(deadline));
                        Ok(Value::from("late"))
                    })
                    .sync_resolver("Query", "deferred", |_| Ok(Value::from("never")))
                    .build()
                    .expect("valid schema");

                let hook = TrackExecAndRequestHooks::new(events_ref, deadline);
                let mut req = ExecutionRequest::new("{ slow ... @defer { deferred } }")
                    .instrumentation(Arc::new(hook));
                req.data = data;

                let mut stream = execute_incremental(&inner_schema, req)
                    .await
                    .expect("stream starts");
                let mut collected = Vec::new();
                while let Some(payload) = stream.next().await {
                    collected.push(payload);
                }
                *payloads_ref.lock().unwrap() = collected;
                Ok(Value::from("outer"))
            }
        })
        .build()
        .expect("valid schema");

    let _ = artemis_core::execute(
        &outer_schema,
        ExecutionRequest::new("{ run }").timeout(Some(Duration::from_millis(80))),
    )
    .await;

    let payloads = std::mem::take(&mut *nested_payloads.lock().unwrap());
    assert_eq!(
        payloads.len(),
        1,
        "pre-initial inherited timeout must yield request_timeout_response: {payloads:?}"
    );
    assert!(is_timeout_response(&payloads[0]));
    assert!(payloads[0].data.is_none());
    assert!(payloads[0].incremental.is_none());
    assert_eq!(
        *events.lock().unwrap(),
        vec!["req_start", "exec_start", "exec_cancel", "req_cancel"]
    );
}

/// Nested untimed `execute_incremental` parked in `Poll::Pending` awaiting a
/// slow deferred resolver must wake promptly when its inherited `Cancellation`
/// is cancelled (outer dropped) or expires, dropping the resolver and emitting
/// `incremental_timeout_response()` (`hasNext: false`).
#[tokio::test(start_paused = true)]
async fn inherited_cancellation_mid_stream_wakes_parked_async_defer_on_outer_cancel() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let tx = Arc::new(Mutex::new(Some(tx)));
    let outer_schema = SchemaBuilder::new()
        .add_sdl("type Query { hold: String! }")
        .async_resolver("Query", "hold", move |ctx| {
            let tx = Arc::clone(&tx);
            let data = ctx.data.clone();
            async move {
                if let Some(sender) = tx.lock().unwrap().take() {
                    let _ = sender.send(data);
                }
                std::future::pending::<()>().await;
                Ok(Value::from("never"))
            }
        })
        .build()
        .expect("valid schema");

    let mut outer_fut = Box::pin(artemis_core::execute(
        &outer_schema,
        ExecutionRequest::new("{ hold }")
            .timeout(Some(Duration::from_secs(10)))
            .timer(TokioTimer),
    ));
    // Poll outer once so its resolver runs and sends `ctx.data`.
    let waker = std::task::Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(outer_fut.as_mut().poll(&mut cx).is_pending());
    let inherited_data = rx.await.expect("captured outer data");

    let events = Arc::new(Mutex::new(Vec::new()));
    let resolver_saw_cancelled = Arc::new(AtomicBool::new(false));
    let rsc = Arc::clone(&resolver_saw_cancelled);

    let inner_schema = Arc::new(
        SchemaBuilder::new()
            .add_sdl("type Query { fast: String! hung: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "fast", |_| Ok(Value::from("first")))
            .async_resolver("Query", "hung", move |ctx| {
                let cancel = ctx.cancellation().expect("inherited cancellation").clone();
                let obs = DropCancelObserver {
                    cancel,
                    saw_cancelled: Arc::clone(&rsc),
                };
                async move {
                    let _obs = obs;
                    std::future::pending::<()>().await;
                    Ok(Value::from("never"))
                }
            })
            .build()
            .expect("valid schema"),
    );

    let hook = TrackExecAndRequestHooks::new(
        Arc::clone(&events),
        Instant::now() + Duration::from_secs(60),
    );
    let mut req =
        ExecutionRequest::new("{ fast ... @defer { hung } }").instrumentation(Arc::new(hook));
    req.data = inherited_data;

    let mut stream = execute_incremental(Arc::clone(&inner_schema), req)
        .await
        .expect("stream starts");
    let first = stream.next().await.expect("initial payload");
    assert!(!first.is_last());

    // Start polling for the deferred payload while the outer future is still live,
    // then drop the outer future (simulating client disconnect / outer timeout).
    let next_task = tokio::spawn(async move {
        let second = stream.next().await;
        let end = stream.next().await;
        (second, end)
    });
    tokio::task::yield_now().await;
    drop(outer_fut);

    let (second, end) = tokio::time::timeout(Duration::from_secs(2), next_task)
        .await
        .expect("parked nested stream must wake on outer Cancellation")
        .expect("task joined");
    let second = second.expect("incremental timeout payload");
    assert!(end.is_none(), "stream must end after incremental timeout");
    assert!(is_timeout_response(&second));
    assert!(second.is_last());
    assert!(second.incremental.is_some());
    assert!(
        resolver_saw_cancelled.load(Ordering::SeqCst),
        "deferred resolver Drop must observe cancel.is_cancelled() == true"
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "req_start",
            "exec_start",
            "exec_end",
            "exec_start",
            "exec_cancel",
            "req_cancel",
        ]
    );
}

/// Normal completion and early drop of a nested untimed `@defer` stream must
/// never disarm or cancel the outer request's `Cancellation`, and a disarmed
/// outer `Cancellation` whose old deadline has elapsed must not abort a nested
/// stream.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn inherited_cancellation_normal_completion_early_drop_and_disarmed_outer() {
    let inner_schema = Arc::new(
        SchemaBuilder::new()
            .add_sdl("type Query { fast: String! deferred: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "fast", |_| Ok(Value::from("first")))
            .async_resolver("Query", "deferred", |_| async {
                tokio::task::yield_now().await;
                Ok(Value::from("second"))
            })
            .build()
            .expect("valid schema"),
    );

    // 1. Normal completion preserves active outer Cancellation (never disarms it).
    // 2. Early drop mid-stream cancels nested hooks without cancelling outer Cancellation.
    let outer_still_active_after_complete = Arc::new(AtomicBool::new(false));
    let outer_still_active_after_drop = Arc::new(AtomicBool::new(false));
    let outer_expires_normally = Arc::new(AtomicBool::new(false));
    let c1 = Arc::clone(&outer_still_active_after_complete);
    let c2 = Arc::clone(&outer_still_active_after_drop);
    let c3 = Arc::clone(&outer_expires_normally);
    let inner1 = Arc::clone(&inner_schema);

    let outer_schema = SchemaBuilder::new()
        .add_sdl("type Query { run: String! }")
        .async_resolver("Query", "run", move |ctx| {
            let inner = Arc::clone(&inner1);
            let c1 = Arc::clone(&c1);
            let c2 = Arc::clone(&c2);
            let c3 = Arc::clone(&c3);
            let data = ctx.data.clone();
            let cancel = data.get::<Cancellation>().cloned().expect("outer cancel");
            let deadline = cancel.deadline().expect("outer deadline");
            async move {
                // Complete one nested stream normally.
                let mut req1 = ExecutionRequest::new("{ fast ... @defer { deferred } }");
                req1.data = data.clone();
                let mut s1 = execute_incremental(Arc::clone(&inner), req1)
                    .await
                    .expect("s1");
                let p1 = s1.next().await.expect("p1");
                assert!(!p1.is_last());
                let p2 = s1.next().await.expect("p2");
                assert!(p2.is_last() && !is_timeout_response(&p2));
                assert!(s1.next().await.is_none());
                c1.store(!cancel.is_cancelled(), Ordering::SeqCst);

                // Drop a second nested stream mid-stream (after initial payload).
                let mut req2 = ExecutionRequest::new("{ fast ... @defer { deferred } }");
                req2.data = data;
                let mut s2 = execute_incremental(Arc::clone(&inner), req2)
                    .await
                    .expect("s2");
                let p1 = s2.next().await.expect("p1");
                assert!(!p1.is_last());
                drop(s2);
                c2.store(!cancel.is_cancelled(), Ordering::SeqCst);

                // Verify outer token was NOT disarmed: passing its deadline cancels it.
                sleep_past_deadline(Some(deadline));
                c3.store(cancel.is_cancelled(), Ordering::SeqCst);
                Ok(Value::from("outer"))
            }
        })
        .build()
        .expect("valid schema");

    let _ = artemis_core::execute(
        &outer_schema,
        ExecutionRequest::new("{ run }").timeout(Some(Duration::from_millis(80))),
    )
    .await;
    assert!(outer_still_active_after_complete.load(Ordering::SeqCst));
    assert!(outer_still_active_after_drop.load(Ordering::SeqCst));
    assert!(outer_expires_normally.load(Ordering::SeqCst));

    // 3. Disarmed outer Cancellation (outer completed cleanly, old deadline elapsed)
    //    must NOT abort a nested untimed incremental stream.
    let captured_disarmed = Arc::new(Mutex::new(None));
    let cap_ref = Arc::clone(&captured_disarmed);
    let fast_outer = SchemaBuilder::new()
        .add_sdl("type Query { cap: String! }")
        .sync_resolver("Query", "cap", move |ctx| {
            *cap_ref.lock().unwrap() = Some(ctx.data.clone());
            Ok(Value::from("done"))
        })
        .build()
        .expect("valid schema");
    let resp = artemis_core::execute(
        &fast_outer,
        ExecutionRequest::new("{ cap }").timeout(Some(Duration::from_millis(30))),
    )
    .await;
    assert!(!is_timeout_response(&resp));
    let disarmed_data = captured_disarmed.lock().unwrap().take().expect("captured");
    let old_deadline = disarmed_data
        .get::<Cancellation>()
        .and_then(Cancellation::deadline);
    sleep_past_deadline(old_deadline);
    assert!(
        !disarmed_data.get::<Cancellation>().unwrap().is_cancelled(),
        "disarmed token stays non-cancelled past its old deadline"
    );

    let mut req3 = ExecutionRequest::new("{ fast ... @defer { deferred } }");
    req3.data = disarmed_data;
    let mut s3 = execute_incremental(Arc::clone(&inner_schema), req3)
        .await
        .expect("stream starts");
    let first = s3.next().await.expect("initial");
    assert!(!first.is_last());
    let last = s3.next().await.expect("last");
    assert!(s3.next().await.is_none());
    assert!(
        !is_timeout_response(&last) && last.is_last(),
        "disarmed outer Cancellation must not abort nested stream: {last:?}"
    );
}

/// Nested untimed `@defer` parked on `std::future::pending()` wakes on the
/// inherited `Cancellation`'s wall-clock deadline (without dropping the outer
/// future) and emits `incremental_timeout_response()`.
#[tokio::test]
async fn inherited_cancellation_mid_stream_wakes_parked_async_defer_on_wall_clock_deadline() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let tx = Arc::new(Mutex::new(Some(tx)));
    let outer_schema = SchemaBuilder::new()
        .add_sdl("type Query { hold: String! }")
        .async_resolver("Query", "hold", move |ctx| {
            let tx = Arc::clone(&tx);
            let data = ctx.data.clone();
            async move {
                if let Some(sender) = tx.lock().unwrap().take() {
                    let _ = sender.send(data);
                }
                std::future::pending::<()>().await;
                Ok(Value::from("never"))
            }
        })
        .build()
        .expect("valid schema");

    let mut outer_fut = Box::pin(artemis_core::execute(
        &outer_schema,
        ExecutionRequest::new("{ hold }").timeout(Some(Duration::from_millis(80))),
    ));
    let waker = std::task::Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(outer_fut.as_mut().poll(&mut cx).is_pending());
    let inherited_data = rx.await.expect("captured outer data");

    let inner_schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! hung: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("first")))
        .async_resolver("Query", "hung", |_| async {
            std::future::pending::<()>().await;
            Ok(Value::from("never"))
        })
        .build()
        .expect("valid schema");

    let mut req = ExecutionRequest::new("{ fast ... @defer { hung } }");
    req.data = inherited_data;
    let mut stream = execute_incremental(&inner_schema, req)
        .await
        .expect("stream starts");
    let first = stream.next().await.expect("initial payload");
    assert!(!first.is_last());

    // Do NOT drop `outer_fut`; let the wall-clock deadline wake `CancelledFuture`.
    let second = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("wall-clock deadline must wake parked nested stream")
        .expect("incremental timeout payload");
    assert!(stream.next().await.is_none());
    assert!(is_timeout_response(&second));
    assert!(second.is_last());
    assert!(second.incremental.is_some());
    drop(outer_fut);
}

/// ST-1 with inherited `Cancellation`: deadline expiring during `on_execute_end`
/// of the last deferred unit of a nested untimed `@defer` preserves
/// `LastPayload` and runs `on_request_end` without split-brain.
#[tokio::test]
async fn inherited_cancellation_deadline_during_last_unit_on_execute_end_preserves_payload() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let events_for_outer = Arc::clone(&events);
    let nested_payloads: Arc<Mutex<Vec<ExecutionResponse>>> = Arc::new(Mutex::new(Vec::new()));
    let nested_payloads_ref = Arc::clone(&nested_payloads);

    let outer_schema = SchemaBuilder::new()
        .add_sdl("type Query { run: String! }")
        .async_resolver("Query", "run", move |ctx| {
            let events_ref = Arc::clone(&events_for_outer);
            let payloads_ref = Arc::clone(&nested_payloads_ref);
            let data = ctx.data.clone();
            let deadline = data
                .get::<Cancellation>()
                .and_then(Cancellation::deadline)
                .expect("outer deadline");
            async move {
                let inner_schema = SchemaBuilder::new()
                    .add_sdl("type Query { fast: String! deferred: String! }")
                    .incremental_delivery(true)
                    .sync_resolver("Query", "fast", |_| Ok(Value::from("first")))
                    .async_resolver("Query", "deferred", |_| async {
                        tokio::task::yield_now().await;
                        Ok(Value::from("second"))
                    })
                    .build()
                    .expect("valid schema");

                let mut hook = TrackExecAndRequestHooks::new(events_ref, deadline);
                hook.sleep_on_exec_end_call = Some(2);
                let mut req = ExecutionRequest::new("{ fast ... @defer { deferred } }")
                    .instrumentation(Arc::new(hook));
                req.data = data;

                let mut stream = execute_incremental(&inner_schema, req)
                    .await
                    .expect("stream starts");
                let mut collected = Vec::new();
                while let Some(payload) = stream.next().await {
                    collected.push(payload);
                }
                *payloads_ref.lock().unwrap() = collected;
                Ok(Value::from("outer"))
            }
        })
        .build()
        .expect("valid schema");

    let _ = artemis_core::execute(
        &outer_schema,
        ExecutionRequest::new("{ run }").timeout(Some(Duration::from_millis(80))),
    )
    .await;

    let payloads = std::mem::take(&mut *nested_payloads.lock().unwrap());
    assert_eq!(payloads.len(), 2);
    assert!(!payloads[0].is_last());
    assert!(
        !is_timeout_response(&payloads[1]) && payloads[1].is_last(),
        "committed LastPayload must be preserved: {:?}",
        payloads[1]
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "req_start",
            "exec_start",
            "exec_end",
            "exec_start",
            "exec_end",
            "req_end",
        ]
    );
}
