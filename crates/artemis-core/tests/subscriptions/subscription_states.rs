//! Regression tests for the subscription response-stream lifecycle and
//! the stream contract transports rely on (`spec/SubscriptionStream.tla`),
//! one per violated property. See `spec/README.md`.

use std::any::Any;
use std::future::Future as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use super::support::subscribe;
use super::support::{channel, poll_once};
use artemis_core::{
    BatchDispatcher, BoxFuture, EventContext, EventScope, EventStream, ExecutionInfo,
    ExecutionRequest, ExecutionResponse, FieldError, FieldWrapper, Instrumentation,
    InstrumentationPhases, NextSubscribe, ObjectField, OrderedMap, RequestAction, RequestContext,
    RequestData, RequestEndContext, SchemaBuilder, Stream, SubscribeContext, TypedObject, Value,
    execute_incremental, subscription,
};

/// Counts execute-level hooks.
#[derive(Default)]
struct Hooks {
    started: AtomicUsize,
    ended: AtomicUsize,
    cancelled: AtomicUsize,
}

impl Instrumentation for Hooks {
    fn on_execute_start(&self, _: &ExecutionInfo<'_>) {
        self.started.fetch_add(1, Ordering::SeqCst);
    }
    fn on_execute_end(&self, _: &ExecutionInfo<'_>, _: &mut ExecutionResponse) {
        self.ended.fetch_add(1, Ordering::SeqCst);
    }
    fn on_execute_cancelled(&self, _: &ExecutionInfo<'_>) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
    }
}

/// `PollAfterPanicIsNone` (S-2): a per-event resolver that panics unwinds
/// out of `poll_next`. A transport that isolates subscriptions with
/// `catch_unwind` (several subscriptions multiplexed on one connection task)
/// must be able to poll or drop the stream afterwards. Before the fix the
/// stream stayed `Executing` with a poisoned execution and held its source:
/// the next poll panicked again ("`async fn` resumed after panicking").
/// Now the unwind leaves the stream finished, with the source and the
/// event's execution (its hooks report the cancellation) already dropped.
#[test]
fn a_panicking_event_leaves_the_stream_finished() {
    let (tx, rx) = channel();
    let rx = Mutex::new(Some(rx));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { boom: Int }")
        .sync_subscription("Subscription", "boom", move |_| {
            Ok(subscription::event_stream(
                rx.lock().unwrap().take().unwrap(),
            ))
        })
        .sync_resolver("Subscription", "boom", |_| panic!("resolver panicked"))
        .build()
        .unwrap();
    let hooks = Arc::new(Hooks::default());
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut stream = rt
        .block_on(subscribe(
            &schema,
            ExecutionRequest::new("subscription { boom }").instrumentation(hooks.clone()),
        ))
        .unwrap();
    tx.send(Value::Int(1));
    tx.send(Value::Int(2));
    let first = catch_unwind(AssertUnwindSafe(|| poll_once(&mut stream)));
    assert!(first.is_err(), "the resolver's panic propagates");
    assert_eq!(hooks.started.load(Ordering::SeqCst), 1);
    assert_eq!(
        hooks.cancelled.load(Ordering::SeqCst),
        1,
        "unwound execution"
    );
    assert!(
        tx.receiver_dropped(),
        "the source is released by the unwind"
    );
    let again = catch_unwind(AssertUnwindSafe(|| poll_once(&mut stream)));
    assert!(
        matches!(again, Ok(Poll::Ready(None))),
        "a stream that panicked is finished: polling it again returns None"
    );
    assert!(stream.is_finished());
    assert_eq!(hooks.started.load(Ordering::SeqCst), 1, "no second event");
    drop(stream);
    assert_eq!(hooks.cancelled.load(Ordering::SeqCst), 1);
    assert_eq!(hooks.ended.load(Ordering::SeqCst), 0);
}

/// A panic in the source stream itself is handled the same way.
#[test]
fn a_panicking_source_leaves_the_stream_finished() {
    struct Panics;
    impl subscription::Stream for Panics {
        type Item = Result<Value, artemis_core::FieldError>;
        fn poll_next(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            panic!("source panicked")
        }
    }
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { boom: Int }")
        .sync_subscription("Subscription", "boom", |_| {
            Ok(subscription::event_stream(Panics))
        })
        .build()
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut stream = rt
        .block_on(subscribe(
            &schema,
            ExecutionRequest::new("subscription { boom }"),
        ))
        .unwrap();
    assert!(catch_unwind(AssertUnwindSafe(|| poll_once(&mut stream))).is_err());
    let again = catch_unwind(AssertUnwindSafe(|| poll_once(&mut stream)));
    assert!(matches!(again, Ok(Poll::Ready(None))));
}

/// `next()` is cancellation-safe (`NextAbandonedLosesNothing`): a transport
/// racing it against a socket read in `select!` drops the `next()` future
/// when the read wins. The event that was executing stays in the stream
/// and its response is the next one returned, exactly once, in order.
#[test]
fn abandoning_next_mid_event_loses_nothing() {
    let (tx, rx) = channel();
    let rx = Mutex::new(Some(rx));
    let gate = Arc::new(Mutex::new(None::<std::task::Waker>));
    let open = Arc::new(AtomicUsize::new(0));
    let (g, o) = (Arc::clone(&gate), Arc::clone(&open));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { n: Int }")
        .sync_subscription("Subscription", "n", move |_| {
            Ok(subscription::event_stream(
                rx.lock().unwrap().take().unwrap(),
            ))
        })
        // Each event's resolver waits until `open` is raised.
        .async_resolver("Subscription", "n", move |ctx| {
            let (g, o) = (Arc::clone(&g), Arc::clone(&o));
            let n = ctx.parent.clone();
            async move {
                std::future::poll_fn(|cx| {
                    if o.load(Ordering::SeqCst) > 0 {
                        Poll::Ready(())
                    } else {
                        *g.lock().unwrap() = Some(cx.waker().clone());
                        Poll::Pending
                    }
                })
                .await;
                Ok(n)
            }
        })
        .build()
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut stream = rt
        .block_on(subscribe(
            &schema,
            ExecutionRequest::new("subscription { n }"),
        ))
        .unwrap();
    tx.send(Value::Int(1));
    tx.send(Value::Int(2));
    tx.close();
    {
        // A `next()` that is polled once (event 1 starts executing), then
        // dropped.
        let mut next = std::pin::pin!(stream.next());
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(next.as_mut().poll(&mut cx).is_pending());
    }
    open.store(1, Ordering::SeqCst);
    if let Some(w) = gate.lock().unwrap().take() {
        w.wake();
    }
    let got: Vec<String> = rt.block_on(async {
        let mut out = Vec::new();
        while let Some(r) = stream.next().await {
            out.push(r.to_json_string());
        }
        out
    });
    assert_eq!(got, [r#"{"data":{"n":1}}"#, r#"{"data":{"n":2}}"#]);
}

// ---------------------------------------------------------------------------
// RequestHooks -> Stream RAII handoff unwind safety (spec/HookClose.tla)
// ---------------------------------------------------------------------------

struct RequestLogHook {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
    panic_field_wrapper: bool,
}

impl RequestLogHook {
    fn new(name: &'static str, log: &Arc<Mutex<Vec<String>>>) -> Arc<Self> {
        Arc::new(Self {
            name,
            log: Arc::clone(log),
            panic_field_wrapper: false,
        })
    }

    fn panicking_field_wrapper(name: &'static str, log: &Arc<Mutex<Vec<String>>>) -> Arc<Self> {
        Arc::new(Self {
            name,
            log: Arc::clone(log),
            panic_field_wrapper: true,
        })
    }

    fn push(&self, ev: &str) {
        self.log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(format!("{}:{ev}", self.name));
    }
}

impl Instrumentation for RequestLogHook {
    fn phases(&self) -> InstrumentationPhases {
        if self.panic_field_wrapper {
            InstrumentationPhases::REQUEST.union(InstrumentationPhases::FIELD)
        } else {
            InstrumentationPhases::REQUEST
        }
    }

    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.push("req:start");
        RequestAction::Continue
    }

    fn on_request_end(&self, _ctx: &RequestEndContext<'_>, _r: Option<&mut ExecutionResponse>) {
        self.push("req:end");
    }

    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
        self.push("req:cancelled");
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        assert!(
            !self.panic_field_wrapper,
            "field_wrapper panicked during subscribe handoff"
        );
        None
    }
}

struct PanickingIsActiveDispatcher;

impl BatchDispatcher for PanickingIsActiveDispatcher {
    fn has_pending(&self) -> bool {
        false
    }
    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(std::future::ready(0))
    }
    fn is_active(&self) -> bool {
        panic!("BatchDispatcher::is_active panicked during subscribe handoff");
    }
}

struct PanickingDropInactiveDispatcher {
    armed: AtomicBool,
}

impl BatchDispatcher for PanickingDropInactiveDispatcher {
    fn has_pending(&self) -> bool {
        false
    }
    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(std::future::ready(0))
    }
    fn is_active(&self) -> bool {
        self.armed.store(true, Ordering::SeqCst);
        false
    }
}

impl Drop for PanickingDropInactiveDispatcher {
    fn drop(&mut self) {
        assert!(
            !self.armed.load(Ordering::SeqCst),
            "inactive BatchDispatcher::drop panicked during subscribe handoff"
        );
    }
}

struct PanickingDropTypedObject {
    armed: Arc<AtomicBool>,
}

impl TypedObject for PanickingDropTypedObject {
    fn type_name(&self) -> &'static str {
        "Subscription"
    }
    fn field(&self, _name: &str) -> Option<ObjectField<'_>> {
        None
    }
    fn to_value_object(&self) -> OrderedMap<String, Value> {
        OrderedMap::new()
    }
    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }
    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

impl Drop for PanickingDropTypedObject {
    fn drop(&mut self) {
        assert!(
            !self.armed.load(Ordering::SeqCst),
            "root_value TypedObject::drop panicked during subscribe handoff"
        );
    }
}

struct PanickingDropEventScope {
    armed: Arc<AtomicBool>,
}

impl EventScope for PanickingDropEventScope {
    fn event_context(&self, subscription_data: &RequestData) -> EventContext {
        EventContext {
            data: subscription_data.clone(),
            dispatcher: None,
        }
    }
}

impl Drop for PanickingDropEventScope {
    fn drop(&mut self) {
        assert!(
            !self.armed.load(Ordering::SeqCst),
            "EventScope::drop panicked during incremental handoff"
        );
    }
}

/// Trace (`spec/HookClose.tla`, `ExactlyOneClose`): if `BatchDispatcher::is_active`
/// panics during `subscribe_instrumented` handoff, every started `REQUEST` hook
/// must still receive `on_request_cancelled` in reverse order and the source
/// stream must be dropped.
#[test]
fn panicking_dispatcher_is_active_during_subscribe_handoff_cancels_request_hooks() {
    let (tx, rx) = channel();
    let rx = Mutex::new(Some(rx));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { n: Int }")
        .sync_subscription("Subscription", "n", move |_| {
            Ok(subscription::event_stream(
                rx.lock().unwrap().take().unwrap(),
            ))
        })
        .build()
        .unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(subscribe(
            &schema,
            ExecutionRequest::new("subscription { n }")
                .instrumentation(RequestLogHook::new("A", &log))
                .instrumentation(RequestLogHook::new("B", &log))
                .dispatcher(Arc::new(PanickingIsActiveDispatcher)),
        ))
    }));
    assert!(res.is_err(), "is_active panic must propagate");
    assert!(tx.receiver_dropped(), "source stream must be dropped");
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            "A:req:start",
            "B:req:start",
            "B:req:cancelled",
            "A:req:cancelled"
        ]
    );
}

/// Trace (`spec/HookClose.tla`, `ExactlyOneClose`): if dropping an inactive
/// `BatchDispatcher` panics during `subscribe_instrumented` handoff, every
/// started `REQUEST` hook must still receive `on_request_cancelled`.
#[test]
fn panicking_inactive_dispatcher_drop_during_subscribe_handoff_cancels_request_hooks() {
    let (tx, rx) = channel();
    let rx = Mutex::new(Some(rx));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { n: Int }")
        .sync_subscription("Subscription", "n", move |_| {
            Ok(subscription::event_stream(
                rx.lock().unwrap().take().unwrap(),
            ))
        })
        .build()
        .unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(subscribe(
            &schema,
            ExecutionRequest::new("subscription { n }")
                .instrumentation(RequestLogHook::new("A", &log))
                .instrumentation(RequestLogHook::new("B", &log))
                .dispatcher(Arc::new(PanickingDropInactiveDispatcher {
                    armed: AtomicBool::new(false),
                })),
        ))
    }));
    assert!(
        res.is_err(),
        "inactive dispatcher drop panic must propagate"
    );
    assert!(tx.receiver_dropped(), "source stream must be dropped");
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            "A:req:start",
            "B:req:start",
            "B:req:cancelled",
            "A:req:cancelled"
        ]
    );
}

/// Trace (`spec/HookClose.tla`, `ExactlyOneClose`): if `Instrumentation::field_wrapper`
/// panics during `subscribe_instrumented` handoff, every started `REQUEST` hook
/// must still receive `on_request_cancelled` in reverse order.
#[test]
fn panicking_field_wrapper_during_subscribe_handoff_cancels_request_hooks() {
    let (tx, rx) = channel();
    let rx = Mutex::new(Some(rx));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { n: Int }")
        .sync_subscription("Subscription", "n", move |_| {
            Ok(subscription::event_stream(
                rx.lock().unwrap().take().unwrap(),
            ))
        })
        .build()
        .unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(subscribe(
            &schema,
            ExecutionRequest::new("subscription { n }")
                .instrumentation(RequestLogHook::new("A", &log))
                .instrumentation(RequestLogHook::panicking_field_wrapper("P", &log)),
        ))
    }));
    assert!(res.is_err(), "field_wrapper panic must propagate");
    assert!(tx.receiver_dropped(), "source stream must be dropped");
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            "A:req:start",
            "P:req:start",
            "P:req:cancelled",
            "A:req:cancelled"
        ]
    );
}

/// Trace (`spec/HookClose.tla`, `ExactlyOneClose`): if dropping unused
/// `ExecutionRequest` fields (such as a `Value::TypedObject` `root_value`)
/// panics during `subscribe_instrumented` handoff, every started `REQUEST` hook
/// must still receive `on_request_cancelled`.
#[test]
fn panicking_root_value_drop_during_subscribe_handoff_cancels_request_hooks() {
    let (tx, rx) = channel();
    let rx = Mutex::new(Some(rx));
    let armed = Arc::new(AtomicBool::new(false));
    let armed_sub = Arc::clone(&armed);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { n: Int }")
        .sync_subscription("Subscription", "n", move |_| {
            // Arm drop panic once subscribe succeeds so the panic hits during handoff.
            armed_sub.store(true, Ordering::SeqCst);
            Ok(subscription::event_stream(
                rx.lock().unwrap().take().unwrap(),
            ))
        })
        .build()
        .unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(subscribe(
            &schema,
            ExecutionRequest::new("subscription { n }")
                .root_value(Value::Typed(Arc::new(PanickingDropTypedObject {
                    armed: Arc::clone(&armed),
                })))
                .instrumentation(RequestLogHook::new("A", &log))
                .instrumentation(RequestLogHook::new("B", &log)),
        ))
    }));
    assert!(res.is_err(), "root_value drop panic must propagate");
    assert!(tx.receiver_dropped(), "source stream must be dropped");
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            "A:req:start",
            "B:req:start",
            "B:req:cancelled",
            "A:req:cancelled"
        ]
    );
}

/// Trace (`spec/HookClose.tla`, `ExactlyOneClose`): if dropping unused
/// `ExecutionRequest` fields (such as `event_scope`) panics during incremental
/// handoff (`subscribe` incremental branch and `execute_incremental`), every
/// started `REQUEST` hook must still receive `on_request_cancelled`.
#[test]
fn panicking_event_scope_drop_during_incremental_handoff_cancels_request_hooks() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int b: Int }")
        .incremental_delivery(true)
        .sync_resolver("Query", "a", |_| Ok(Value::Int(1)))
        .sync_resolver("Query", "b", |_| Ok(Value::Int(2)))
        .build()
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();

    for via_subscribe in [true, false] {
        let log = Arc::new(Mutex::new(Vec::new()));
        let armed = Arc::new(AtomicBool::new(true));
        let request = ExecutionRequest::new("{ a ... @defer { b } }")
            .event_scope(Arc::new(PanickingDropEventScope {
                armed: Arc::clone(&armed),
            }))
            .instrumentation(RequestLogHook::new("A", &log))
            .instrumentation(RequestLogHook::new("B", &log));
        let res = catch_unwind(AssertUnwindSafe(|| {
            if via_subscribe {
                rt.block_on(subscribe(&schema, request))
            } else {
                rt.block_on(execute_incremental(&schema, request))
            }
        }));
        assert!(
            res.is_err(),
            "event_scope drop panic must propagate (via_subscribe={via_subscribe})"
        );
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "A:req:start",
                "B:req:start",
                "B:req:cancelled",
                "A:req:cancelled"
            ],
            "REQUEST hooks must cancel on incremental handoff panic (via_subscribe={via_subscribe})"
        );
    }
}

/// A source yielding `events` events that logs its drop as `source:dropped`,
/// optionally panicking there.
struct LoggedSource {
    log: Arc<Mutex<Vec<String>>>,
    events: i64,
    panic_on_drop: bool,
}

impl Stream for LoggedSource {
    type Item = Result<Value, FieldError>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.events == 0 {
            return Poll::Ready(None);
        }
        self.events -= 1;
        Poll::Ready(Some(Ok(Value::Int(1))))
    }
}

impl Drop for LoggedSource {
    fn drop(&mut self) {
        self.log.lock().unwrap().push("source:dropped".to_owned());
        assert!(!self.panic_on_drop, "source drop panicked");
    }
}

fn logged_source_schema(
    log: &Arc<Mutex<Vec<String>>>,
    events: i64,
    panic_on_drop: bool,
) -> artemis_core::Schema {
    let log = Arc::clone(log);
    SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { n: Int }")
        .sync_subscription("Subscription", "n", move |_| {
            Ok(subscription::event_stream(LoggedSource {
                log: Arc::clone(&log),
                events,
                panic_on_drop,
            }))
        })
        .build()
        .unwrap()
}

/// A `subscription { n }` request with hooks `A` and `B` and every optional
/// field the handoff has to move or drop.
fn handoff_request(log: &Arc<Mutex<Vec<String>>>) -> ExecutionRequest {
    let disarmed = Arc::new(AtomicBool::new(false));
    ExecutionRequest::new("subscription { n }")
        .root_value(Value::Typed(Arc::new(PanickingDropTypedObject {
            armed: Arc::clone(&disarmed),
        })))
        .event_scope(Arc::new(PanickingDropEventScope { armed: disarmed }))
        .instrumentation(RequestLogHook::new("A", log))
        .instrumentation(RequestLogHook::new("B", log))
}

/// Trace (`spec/HookClose.tla`, `ExactlyOneClose`, `NoCancelOnCleanFinish`):
/// the handoff completes, then the stream finishes, or is dropped before its
/// first poll or between events. Each hook is closed once, after the source.
#[test]
fn request_hooks_close_once_after_a_completed_subscribe_handoff() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    // (events polled before the drop, or `None` to run to the end; close event)
    for (polls, close) in [
        (None, "end"),
        (Some(0), "cancelled"),
        (Some(1), "cancelled"),
    ] {
        let log = Arc::new(Mutex::new(Vec::new()));
        let schema = logged_source_schema(&log, 2, false);
        rt.block_on(async {
            let mut stream = subscribe(&schema, handoff_request(&log)).await.unwrap();
            assert_eq!(*log.lock().unwrap(), ["A:req:start", "B:req:start"]);
            if let Some(polls) = polls {
                for _ in 0..polls {
                    assert!(stream.next().await.is_some());
                }
            } else {
                while stream.next().await.is_some() {}
            }
        });
        assert_eq!(
            *log.lock().unwrap(),
            [
                "A:req:start".to_owned(),
                "B:req:start".to_owned(),
                "source:dropped".to_owned(),
                format!("B:req:{close}"),
                format!("A:req:{close}"),
            ],
            "polls={polls:?}"
        );
    }
}

/// A panic during the handoff releases the source before the request hooks are
/// cancelled, as dropping the finished stream does.
#[test]
fn panicking_subscribe_handoff_drops_the_source_before_cancelling_request_hooks() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let schema = logged_source_schema(&log, 1, false);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(subscribe(
            &schema,
            handoff_request(&log).dispatcher(Arc::new(PanickingIsActiveDispatcher)),
        ))
    }));
    assert!(res.is_err(), "is_active panic must propagate");
    assert_eq!(
        *log.lock().unwrap(),
        [
            "A:req:start",
            "B:req:start",
            "source:dropped",
            "B:req:cancelled",
            "A:req:cancelled"
        ]
    );
}

/// Trace (`spec/HookClose.tla`, `UnwindThrough` under `StreamGuard`): dropping
/// the stream drops the source, whose own `Drop` panics before
/// `SourceEventMapper::drop` reaches `cancel_request`. `Subscription::drop`
/// must still cancel the request hooks.
#[test]
fn panicking_source_drop_still_cancels_request_hooks() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let schema = logged_source_schema(&log, 1, true);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let stream = rt
        .block_on(subscribe(&schema, handoff_request(&log)))
        .unwrap();
    let res = catch_unwind(AssertUnwindSafe(|| drop(stream)));
    assert!(res.is_err(), "source drop panic must propagate");
    assert_eq!(
        *log.lock().unwrap(),
        [
            "A:req:start",
            "B:req:start",
            "source:dropped",
            "B:req:cancelled",
            "A:req:cancelled"
        ]
    );
}

/// Trace (`spec/HookClose.tla`, `ExactlyOneClose`): a compiled plan drops the
/// request's local context during the subscribe handoff. If a value in it
/// panics on drop, the source is released and every started `REQUEST` hook is cancelled.
#[test]
fn panicking_local_context_drop_cancels_request_hooks() {
    let (tx, rx) = channel();
    let rx = Mutex::new(Some(rx));
    let armed = Arc::new(AtomicBool::new(false));
    let armed_sub = Arc::clone(&armed);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { n: Int }")
        .sync_subscription("Subscription", "n", move |_| {
            armed_sub.store(true, Ordering::SeqCst);
            Ok(subscription::event_stream(
                rx.lock().unwrap().take().unwrap(),
            ))
        })
        .build()
        .unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let res = catch_unwind(AssertUnwindSafe(|| {
        // The executor path keeps the context in the stream instead, so drop
        // that too: the hooks close the same way on both.
        drop(
            rt.block_on(subscribe(
                &schema,
                ExecutionRequest::new("subscription { n }")
                    .local(PanickingDropTypedObject {
                        armed: Arc::clone(&armed),
                    })
                    .instrumentation(RequestLogHook::new("A", &log))
                    .instrumentation(RequestLogHook::new("B", &log)),
            )),
        );
    }));
    assert!(res.is_err(), "local context drop panic must propagate");
    assert!(tx.receiver_dropped(), "source stream must be dropped");
    assert_eq!(
        *log.lock().unwrap(),
        [
            "A:req:start",
            "B:req:start",
            "B:req:cancelled",
            "A:req:cancelled"
        ]
    );
}

/// How [`WrapSubscribe`] treats the base subscribe resolver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WrapMode {
    /// Return the base stream.
    Passthrough,
    /// Never call the base; return a replacement stream.
    ShortCircuit,
    /// Call the base, drop its stream, return a replacement stream.
    ReplaceAfterBase,
    /// Call the base, ignore its error, return a replacement stream.
    RecoverFromError,
}

struct WrapSubscribe(WrapMode);

impl Instrumentation for WrapSubscribe {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::SUBSCRIBE
    }

    fn wrap_subscribe<'a>(
        &'a self,
        ctx: SubscribeContext<'a>,
        next: NextSubscribe<'a>,
    ) -> BoxFuture<'a, Result<EventStream, ExecutionResponse>> {
        Box::pin(async move {
            match self.0 {
                WrapMode::Passthrough => return next.run(ctx).await,
                WrapMode::ShortCircuit => {}
                WrapMode::ReplaceAfterBase => drop(next.run(ctx).await?),
                WrapMode::RecoverFromError => assert!(next.run(ctx).await.is_err()),
            }
            Ok(subscription::event_stream(subscription::iter([Ok(
                Value::Int(7),
            )])))
        })
    }
}

/// Every way `wrap_subscribe` can leave `SubscribeRootInfoState` yields a
/// stream with correct root field metadata, whether or not `REQUEST` hooks
/// have to be handed over, and closes those hooks once.
#[test]
fn wrap_subscribe_outcomes_all_hand_over_root_info_and_request_hooks() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for mode in [
        WrapMode::Passthrough,
        WrapMode::ShortCircuit,
        WrapMode::ReplaceAfterBase,
        WrapMode::RecoverFromError,
    ] {
        for with_request_hook in [true, false] {
            let schema = SchemaBuilder::new()
                .add_sdl("type Query { a: Int } type Subscription { n: Int }")
                .sync_subscription("Subscription", "n", move |_| {
                    if mode == WrapMode::RecoverFromError {
                        return Err(FieldError::new("no source"));
                    }
                    Ok(subscription::event_stream(subscription::iter([Ok(
                        Value::Int(1),
                    )])))
                })
                .build()
                .unwrap();
            let log = Arc::new(Mutex::new(Vec::new()));
            let mut request = ExecutionRequest::new("subscription { alias: n }")
                .instrumentation(Arc::new(WrapSubscribe(mode)));
            if with_request_hook {
                request = request.instrumentation(RequestLogHook::new("A", &log));
            }
            let responses = rt.block_on(async {
                let mut stream = subscribe(&schema, request).await.unwrap();
                let mut responses = Vec::new();
                while let Some(response) = stream.next().await {
                    responses.push(response.to_json_string());
                }
                responses
            });
            let n = if mode == WrapMode::Passthrough { 1 } else { 7 };
            assert_eq!(
                responses,
                [format!(r#"{{"data":{{"alias":{n}}}}}"#)],
                "{mode:?}, with_request_hook={with_request_hook}"
            );
            let expected: &[&str] = if with_request_hook {
                &["A:req:start", "A:req:end"]
            } else {
                &[]
            };
            assert_eq!(*log.lock().unwrap(), expected, "{mode:?}");
        }
    }
}
