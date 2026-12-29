//! Regression tests for the implicit states of the wrapping hooks' lifecycle
//! (`spec/HookClose.tla`, `spec/RequestEntry.tla`): every hook whose start
//! ran gets exactly one of end / cancelled, whichever hook panics, on every
//! entry path, and an `on_request_start` hook's request edits survive a
//! `Skip` on every entry path.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use artemis_core::{
    ExecutionInfo, ExecutionRequest, ExecutionResponse, GraphQLError, Instrumentation,
    InstrumentationPhases, RequestAction, RequestContext, RequestEndContext, Schema, SchemaBuilder,
    Value, execute, execute_document, execute_incremental, subscribe, subscription,
};

type Log = Arc<Mutex<Vec<String>>>;

fn schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r#"
            type Query {
                hello(name: String = "world"): String!
                forever: String!
            }
            type Subscription {
                ticks(count: Int = 2): Int!
            }
            "#,
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "hello", |ctx| {
            let name = ctx
                .arg_value("name")
                .and_then(Value::as_str)
                .unwrap_or("world");
            Ok(Value::String(format!("Hello, {name}!")))
        })
        .async_resolver("Query", "forever", |_| async {
            std::future::pending::<()>().await;
            Ok(Value::Null)
        })
        .sync_subscription("Subscription", "ticks", |ctx| {
            let count = ctx.arg_value("count").and_then(Value::as_i64).unwrap_or(2);
            Ok(subscription::event_stream(subscription::iter(
                (1..=count).map(|n| Ok(Value::Int(n))),
            )))
        })
        .build()
        .expect("valid schema")
}

/// Which hook of a [`Hook`] panics (or short-circuits).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    RequestEnd,
    RequestCancelled,
    ExecuteEnd,
    Respond,
}

struct Hook {
    name: &'static str,
    log: Log,
    fault: Fault,
}

impl Hook {
    fn arc(name: &'static str, log: &Log, fault: Fault) -> Arc<dyn Instrumentation> {
        Arc::new(Self {
            name,
            log: Arc::clone(log),
            fault,
        })
    }

    fn push(&self, event: &str) {
        self.log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(format!("{}:{event}", self.name));
    }
}

impl Instrumentation for Hook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST.union(InstrumentationPhases::EXECUTE)
    }

    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.push("req:start");
        if self.fault == Fault::Respond {
            return RequestAction::Respond(ExecutionResponse::from_errors(vec![
                GraphQLError::new("stopped"),
            ]));
        }
        RequestAction::Continue
    }

    fn on_request_end(&self, _ctx: &RequestEndContext<'_>, _r: Option<&mut ExecutionResponse>) {
        self.push("req:end");
        assert!(
            self.fault != Fault::RequestEnd,
            "{} panics in on_request_end",
            self.name
        );
    }

    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
        self.push("req:cancelled");
        assert!(
            self.fault != Fault::RequestCancelled,
            "{} panics in on_request_cancelled",
            self.name
        );
    }

    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.push("exec:start");
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.push("exec:end");
        assert!(
            self.fault != Fault::ExecuteEnd,
            "{} panics in on_execute_end",
            self.name
        );
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.push("exec:cancelled");
    }
}

fn events(log: &Log) -> Vec<String> {
    log.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

/// The close events (`req:*` other than start) each hook received.
fn closes(log: &Log, name: &str, prefix: &str) -> Vec<String> {
    events(log)
        .into_iter()
        .filter_map(|e| {
            e.strip_prefix(&format!("{name}:{prefix}:"))
                .map(str::to_owned)
        })
        .filter(|e| e != "start")
        .collect()
}

use crate::common::block_on;

// ---------------------------------------------------------------------------
// HookClose: Borrowed (RequestHooks::finish)
// ---------------------------------------------------------------------------

/// Trace (`spec/HookClose.tla`, `AtMostOneClose`): Finish, B's
/// `on_request_end` returns, P's panics; the unwind drops `RequestHooks`,
/// whose `Drop` cancels every started hook, B and P included.
#[test]
fn a_panicking_on_request_end_does_not_cancel_hooks_that_already_ended() {
    let schema = schema();
    let log = Log::default();
    let res = catch_unwind(AssertUnwindSafe(|| {
        block_on(execute(
            &schema,
            ExecutionRequest::new("{ hello }")
                .instrumentation(Hook::arc("A", &log, Fault::None))
                .instrumentation(Hook::arc("P", &log, Fault::RequestEnd))
                .instrumentation(Hook::arc("B", &log, Fault::None)),
        ))
    }));
    assert!(res.is_err(), "the hook's panic propagates");
    assert_eq!(closes(&log, "B", "req"), ["end"]);
    assert_eq!(closes(&log, "P", "req"), ["end"]);
    assert_eq!(closes(&log, "A", "req"), ["cancelled"]);
}

/// The same guard on `execute_document`.
#[test]
fn a_panicking_on_request_end_in_execute_document_closes_each_hook_once() {
    let schema = schema();
    let log = Log::default();
    let doc = artemis_parser::parse("{ hello }").document;
    let request = ExecutionRequest::new("")
        .instrumentation(Hook::arc("A", &log, Fault::None))
        .instrumentation(Hook::arc("P", &log, Fault::RequestEnd))
        .instrumentation(Hook::arc("B", &log, Fault::None));
    let res = catch_unwind(AssertUnwindSafe(|| {
        block_on(execute_document(&schema, &doc, &request))
    }));
    assert!(res.is_err());
    assert_eq!(closes(&log, "B", "req"), ["end"]);
    assert_eq!(closes(&log, "A", "req"), ["cancelled"]);
}

// ---------------------------------------------------------------------------
// HookClose: Disarmed (ExecuteHooksRange, OwnedRequestHooks, finish_request,
// the Respond loop)
// ---------------------------------------------------------------------------

/// Trace (`spec/HookClose.tla`, `ExactlyOneClose`): Finish (the guard
/// is disarmed first), P's `on_execute_end` panics: A never gets an execute
/// close.
#[test]
fn a_panicking_on_execute_end_still_closes_outer_execute_hooks() {
    let schema = schema();
    let log = Log::default();
    let res = catch_unwind(AssertUnwindSafe(|| {
        block_on(execute(
            &schema,
            ExecutionRequest::new("{ hello }")
                .instrumentation(Hook::arc("A", &log, Fault::None))
                .instrumentation(Hook::arc("P", &log, Fault::ExecuteEnd)),
        ))
    }));
    assert!(res.is_err());
    assert_eq!(closes(&log, "P", "exec"), ["end"]);
    assert_eq!(closes(&log, "A", "exec"), ["cancelled"]);
    assert_eq!(closes(&log, "A", "req"), ["cancelled"]);
    assert_eq!(closes(&log, "P", "req"), ["cancelled"]);
}

/// A `Respond` from an inner hook closes the outer ones with
/// `on_request_end`; if one of those panics, the rest are cancelled.
#[test]
fn a_panicking_on_request_end_after_a_respond_still_closes_outer_hooks() {
    let schema = schema();
    let log = Log::default();
    let res = catch_unwind(AssertUnwindSafe(|| {
        block_on(execute(
            &schema,
            ExecutionRequest::new("{ hello }")
                .instrumentation(Hook::arc("A", &log, Fault::None))
                .instrumentation(Hook::arc("P", &log, Fault::RequestEnd))
                .instrumentation(Hook::arc("R", &log, Fault::Respond)),
        ))
    }));
    assert!(res.is_err());
    assert_eq!(closes(&log, "P", "req"), ["end"]);
    assert_eq!(closes(&log, "A", "req"), ["cancelled"]);
    assert!(
        closes(&log, "R", "req").is_empty(),
        "the responder is not closed"
    );
}

/// The subscription's `finish_request` (stream completed).
#[test]
fn a_panicking_on_request_end_at_subscription_end_still_closes_outer_hooks() {
    let schema = schema();
    let log = Log::default();
    let res = catch_unwind(AssertUnwindSafe(|| {
        block_on(async {
            let mut stream = subscribe(
                &schema,
                ExecutionRequest::new("subscription { ticks(count: 1) }")
                    .instrumentation(Hook::arc("A", &log, Fault::None))
                    .instrumentation(Hook::arc("P", &log, Fault::RequestEnd)),
            )
            .await
            .expect("subscribed");
            while stream.next().await.is_some() {}
        });
    }));
    assert!(res.is_err());
    assert_eq!(closes(&log, "P", "req"), ["end"]);
    assert_eq!(closes(&log, "A", "req"), ["cancelled"]);
}

/// `OwnedRequestHooks::finish` (incremental stream completed).
#[test]
fn a_panicking_on_request_end_at_incremental_end_still_closes_outer_hooks() {
    let schema = schema();
    let log = Log::default();
    let res = catch_unwind(AssertUnwindSafe(|| {
        block_on(async {
            let mut stream = execute_incremental(
                &schema,
                ExecutionRequest::new("{ hello ... @defer { other: hello(name: \"x\") } }")
                    .instrumentation(Hook::arc("A", &log, Fault::None))
                    .instrumentation(Hook::arc("P", &log, Fault::RequestEnd)),
            )
            .await
            .expect("incremental");
            while stream.next().await.is_some() {}
        });
    }));
    assert!(res.is_err());
    assert_eq!(closes(&log, "P", "req"), ["end"]);
    assert_eq!(closes(&log, "A", "req"), ["cancelled"]);
}

/// `OwnedRequestHooks::finish` runs on the same poll that produces the
/// terminal payload (`InitialComplete` or `LastPayload`), so even without an
/// extra poll for `None`, a panicking `on_request_end` still closes outer
/// hooks with `on_request_cancelled` and never double-closes.
#[test]
fn a_panicking_on_request_end_on_initial_complete_closes_outer_hooks_once() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Child { name: String } type Query { child: Child }")
        .incremental_delivery(true)
        .sync_resolver("Query", "child", |_| Ok(Value::Null))
        .build()
        .unwrap();
    let log = Log::default();
    let res = catch_unwind(AssertUnwindSafe(|| {
        block_on(async {
            let mut stream = execute_incremental(
                &schema,
                ExecutionRequest::new("{ child { ... @defer { name } } }")
                    .instrumentation(Hook::arc("A", &log, Fault::None))
                    .instrumentation(Hook::arc("P", &log, Fault::RequestEnd)),
            )
            .await
            .expect("incremental");
            // First poll hits `InitialComplete` -> `owned_hooks.finish(None)` -> panics.
            let _ = stream.next().await;
        });
    }));
    assert!(res.is_err());
    assert_eq!(closes(&log, "P", "req"), ["end"]);
    assert_eq!(closes(&log, "A", "req"), ["cancelled"]);
}

/// Trace (`spec/HookClose.tla`, `ExactlyOneClose`): Cancel (future dropped), P's
/// `on_request_cancelled` panics out of `Drop::drop`: A is never closed.
#[test]
fn a_panicking_on_request_cancelled_still_cancels_outer_hooks() {
    let schema = schema();
    let log = Log::default();
    let request = ExecutionRequest::new("{ forever }")
        .instrumentation(Hook::arc("A", &log, Fault::None))
        .instrumentation(Hook::arc("P", &log, Fault::RequestCancelled));
    let res = catch_unwind(AssertUnwindSafe(|| {
        let mut fut = Box::pin(execute(&schema, request));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        drop(fut);
    }));
    assert!(res.is_err());
    assert_eq!(closes(&log, "P", "req"), ["cancelled"]);
    assert_eq!(closes(&log, "A", "req"), ["cancelled"]);
    assert_eq!(closes(&log, "A", "exec"), ["cancelled"]);
}

/// No regression on the paths that do not panic: each hook is closed once,
/// innermost first.
#[test]
fn clean_finish_and_cancel_close_every_hook_once_in_reverse_order() {
    let schema = schema();
    let log = Log::default();
    let resp = block_on(execute(
        &schema,
        ExecutionRequest::new("{ hello }")
            .instrumentation(Hook::arc("A", &log, Fault::None))
            .instrumentation(Hook::arc("B", &log, Fault::None)),
    ));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        events(&log),
        [
            "A:req:start",
            "B:req:start",
            "A:exec:start",
            "B:exec:start",
            "B:exec:end",
            "A:exec:end",
            "B:req:end",
            "A:req:end",
        ]
    );

    let log = Log::default();
    {
        let mut fut = pin!(execute(
            &schema,
            ExecutionRequest::new("{ forever }")
                .instrumentation(Hook::arc("A", &log, Fault::None))
                .instrumentation(Hook::arc("B", &log, Fault::None)),
        ));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    assert_eq!(
        events(&log)[4..],
        [
            "B:exec:cancelled",
            "A:exec:cancelled",
            "B:req:cancelled",
            "A:req:cancelled",
        ]
    );
}

// ---------------------------------------------------------------------------
// RequestEntry: request edits made before `Skip`
// ---------------------------------------------------------------------------

/// Sets the `name` variable, then opts out of the rest of the request.
struct RenameThenSkip;

impl Instrumentation for RenameThenSkip {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        ctx.variables_mut()
            .insert("name".to_owned(), Value::from("edited"));
        RequestAction::Skip
    }
}

const RENAMED: &str = "query($name: String) { hello(name: $name) }";

fn hello_of(resp: &ExecutionResponse) -> Value {
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    resp.data
        .as_ref()
        .and_then(|d| d.as_object())
        .and_then(|o| o.get("hello"))
        .cloned()
        .expect("hello")
}

#[test]
fn request_edits_before_skip_apply_on_execute() {
    let schema = schema();
    let resp = block_on(execute(
        &schema,
        ExecutionRequest::new(RENAMED).instrumentation(Arc::new(RenameThenSkip)),
    ));
    assert_eq!(hello_of(&resp), Value::from("Hello, edited!"));
}

/// Trace (`spec/RequestEntry.tla`, `EditsApplied`): `execute_document`, the
/// only REQUEST hook edits the variables and returns Skip; no hook stays
/// active, so the uninstrumented branch runs with the caller's variables.
#[test]
fn request_edits_before_skip_apply_on_execute_document() {
    let schema = schema();
    let doc = artemis_parser::parse(RENAMED).document;
    let request = ExecutionRequest::new("").instrumentation(Arc::new(RenameThenSkip));
    let resp = block_on(execute_document(&schema, &doc, &request));
    assert_eq!(hello_of(&resp), Value::from("Hello, edited!"));
}

/// Same, with a parse/validate-only hook still active (the
/// `ParseValidateOnly` branch).
#[test]
fn request_edits_before_skip_apply_on_execute_document_with_a_validate_hook() {
    struct NoopValidate;
    impl Instrumentation for NoopValidate {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::VALIDATE
        }
    }
    let schema = schema();
    let doc = artemis_parser::parse(RENAMED).document;
    let request = ExecutionRequest::new("")
        .instrumentation(Arc::new(RenameThenSkip))
        .instrumentation(Arc::new(NoopValidate));
    let resp = block_on(execute_document(&schema, &doc, &request));
    assert_eq!(hello_of(&resp), Value::from("Hello, edited!"));
}

// ---------------------------------------------------------------------------
// HookClose: slices longer than 64 hooks re-read `phases()`
// ---------------------------------------------------------------------------

/// `phases()` panics on the first read after `armed` is set (then recovers, so
/// closing it while unwinding is not a second panic).
struct PhasesFuse {
    log: Log,
    armed: Arc<AtomicBool>,
    arm_on_start: bool,
}

impl Instrumentation for PhasesFuse {
    fn phases(&self) -> InstrumentationPhases {
        assert!(
            !self.armed.swap(false, Ordering::SeqCst),
            "phases() panicked"
        );
        InstrumentationPhases::REQUEST
    }

    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.log.lock().unwrap().push("F:req:start".to_owned());
        self.armed.store(self.arm_on_start, Ordering::SeqCst);
        RequestAction::Continue
    }

    fn on_request_end(&self, _ctx: &RequestEndContext<'_>, _r: Option<&mut ExecutionResponse>) {
        self.log.lock().unwrap().push("F:req:end".to_owned());
    }

    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
        self.log.lock().unwrap().push("F:req:cancelled".to_owned());
    }
}

/// Arms a [`PhasesFuse`] from `on_request_end`.
struct ArmOnEnd(Arc<AtomicBool>);

impl Instrumentation for ArmOnEnd {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_end(&self, _ctx: &RequestEndContext<'_>, _r: Option<&mut ExecutionResponse>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Pads a request past 64 instrumentations, where slot checks call `phases()`.
struct Padding;

impl Instrumentation for Padding {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::VALIDATE
    }
}

fn padded(mut request: ExecutionRequest) -> ExecutionRequest {
    for _ in 0..65 {
        request = request.instrumentation(Arc::new(Padding));
    }
    request
}

/// Trace (`spec/HookClose.tla`, `OpenAlwaysGuarded`): every request hook
/// started, then narrowing the phase masks re-reads `phases()`, which panics
/// before the entry point armed its own guard. Every started hook must still
/// be cancelled, on every entry point.
#[test]
fn a_panicking_phases_after_request_start_cancels_every_started_hook() {
    let schema = schema();
    for entry in [
        "execute",
        "execute_document",
        "subscribe",
        "execute_incremental",
    ] {
        let log = Log::default();
        let query = if entry == "subscribe" {
            "subscription { ticks }"
        } else {
            "{ hello }"
        };
        let request = padded(
            ExecutionRequest::new(query)
                .instrumentation(Hook::arc("A", &log, Fault::None))
                .instrumentation(Arc::new(PhasesFuse {
                    log: Arc::clone(&log),
                    armed: Arc::default(),
                    arm_on_start: true,
                })),
        );
        let res = catch_unwind(AssertUnwindSafe(|| match entry {
            "execute" => drop(block_on(execute(&schema, request))),
            "execute_document" => {
                let document = artemis_parser::parse(query).document;
                drop(block_on(execute_document(&schema, &document, &request)));
            }
            "subscribe" => drop(block_on(subscribe(&schema, request))),
            _ => drop(block_on(execute_incremental(&schema, request))),
        }));
        assert!(res.is_err(), "{entry}: the phases() panic must propagate");
        assert_eq!(
            events(&log),
            [
                "A:req:start",
                "F:req:start",
                "F:req:cancelled",
                "A:req:cancelled",
            ],
            "{entry}"
        );
    }
}

/// Trace (`spec/HookClose.tla`, `ExactlyOneClose`): `phases()` of an inner
/// hook panics while the close loop checks which slots are open; the outer
/// hook must still be closed (cancelled, as after any close panic).
#[test]
fn a_panicking_phases_while_closing_still_closes_outer_hooks() {
    let schema = schema();
    for query in ["{ hello }", "subscription { ticks(count: 1) }"] {
        let log = Log::default();
        let armed = Arc::new(AtomicBool::new(false));
        let request = padded(
            ExecutionRequest::new(query)
                .instrumentation(Hook::arc("A", &log, Fault::None))
                .instrumentation(Arc::new(PhasesFuse {
                    log: Arc::clone(&log),
                    armed: Arc::clone(&armed),
                    arm_on_start: false,
                }))
                .instrumentation(Arc::new(ArmOnEnd(armed))),
        );
        let res = catch_unwind(AssertUnwindSafe(|| {
            block_on(async {
                let mut stream = subscribe(&schema, request).await.expect("a stream");
                while stream.next().await.is_some() {}
            });
        }));
        assert!(res.is_err(), "{query}: the phases() panic must propagate");
        assert_eq!(closes(&log, "A", "req"), ["cancelled"], "{query}");
    }
}
