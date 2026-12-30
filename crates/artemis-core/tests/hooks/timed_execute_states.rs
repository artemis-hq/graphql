//! Regression tests for single-response execution and hook settlement
//! (`spec/TimedExecute.tla`, `TE-1`..`TE-13`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use artemis_core::{
    ExecuteAction, ExecuteContext, ExecutionInfo, ExecutionRequest, ExecutionResponse,
    GraphQLError, Instrumentation, InstrumentationPhases, NextExecute, NextParse, NextValidate,
    ParseContext, ParseResult, RequestAction, RequestContext, RequestEndContext, SchemaBuilder,
    ValidateContext, ValidateResult, Value, execute, execute_document, execute_incremental,
    is_timeout_response, subscribe,
};

use crate::common::{poll_once, sleep_past_deadline};

struct SlowExecuteEndHook {
    deadline: Instant,
    wrap_future: bool,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl Instrumentation for SlowExecuteEndHook {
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
        if self.wrap_future {
            ExecuteAction::Future(Box::pin(async move { next.run(ctx).await }))
        } else {
            ExecuteAction::Continue(ctx, next)
        }
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.events.lock().unwrap().push("exec_end");
        sleep_past_deadline(Some(self.deadline));
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("exec_cancel");
    }
}

async fn run_single_entry(
    entry: &str,
    schema: &artemis_core::Schema,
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

/// TE-1: Deadline expiring DURING `on_execute_end` must NOT split-brain
/// (`exec_end` + `req_cancel` + timeout response) on any of the 4 timed
/// single-response entry points, for both direct body execution and
/// `ExecuteAction::Future`.
#[tokio::test]
async fn te1_deadline_expiring_during_on_execute_end_preserves_response_on_all_four_entries() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .build()
        .expect("valid schema");
    let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

    for wrap_future in [false, true] {
        for entry in [
            "execute",
            "execute_document",
            "execute_incremental",
            "subscribe",
        ] {
            let events = Arc::new(Mutex::new(Vec::new()));
            let deadline = Instant::now() + Duration::from_millis(60);
            let hook: Arc<dyn Instrumentation> = Arc::new(SlowExecuteEndHook {
                deadline,
                wrap_future,
                events: Arc::clone(&events),
            });
            let req = ExecutionRequest::new("{ ok }")
                .instrumentation(hook)
                .deadline(Some(deadline));
            let resp = run_single_entry(entry, &schema, &doc, req).await;
            assert!(
                !is_timeout_response(&resp),
                "TE-1 ({entry}, wrap_future={wrap_future}): deadline expiring during on_execute_end must NOT turn committed response into timeout: {resp:?}"
            );
            assert_eq!(
                resp.data
                    .as_ref()
                    .and_then(Value::as_object)
                    .and_then(|o| o.get("ok")),
                Some(&Value::from("done")),
                "TE-1 ({entry}, wrap_future={wrap_future}): response data must be preserved"
            );
            assert_eq!(
                *events.lock().unwrap(),
                vec!["req_start", "exec_start", "exec_end", "req_end"],
                "TE-1 ({entry}, wrap_future={wrap_future}): hooks must pair cleanly without split-brain"
            );
        }
    }
}

struct SlowRespondHook {
    deadline: Instant,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl Instrumentation for SlowRespondHook {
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
        _ctx: ExecuteContext<'a>,
        _next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        sleep_past_deadline(Some(self.deadline));
        ExecuteAction::Respond(ExecutionResponse::new(
            Some(Value::object([("ok", Value::from("cached"))])),
            Vec::new(),
        ))
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.events.lock().unwrap().push("exec_end");
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("exec_cancel");
    }
}

/// TE-2: `ExecuteAction::Respond` when already past the timeout deadline
/// must NOT call `on_execute_end`; it must cancel execute & request hooks
/// and return `request_timeout_response()`.
#[tokio::test]
async fn te2_wrap_execute_respond_after_deadline_cancels_hooks_and_times_out() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .build()
        .expect("valid schema");
    let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

    for entry in [
        "execute",
        "execute_document",
        "execute_incremental",
        "subscribe",
    ] {
        let events = Arc::new(Mutex::new(Vec::new()));
        let deadline = Instant::now() + Duration::from_millis(80);
        let hook: Arc<dyn Instrumentation> = Arc::new(SlowRespondHook {
            deadline,
            events: Arc::clone(&events),
        });
        let req = ExecutionRequest::new("{ ok }")
            .instrumentation(hook)
            .deadline(Some(deadline));
        let resp = run_single_entry(entry, &schema, &doc, req).await;
        assert!(
            is_timeout_response(&resp),
            "TE-2 ({entry}): Respond after deadline must time out: {resp:?}"
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec!["req_start", "exec_start", "exec_cancel", "req_cancel"],
            "TE-2 ({entry}): Respond after deadline must cancel execute and request hooks (never exec_end)"
        );
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SleepIn {
    RequestStart,
    Parse,
}

struct SlowStartOrParseHook {
    sleep_in: SleepIn,
    parse_err: bool,
    with_request_phase: bool,
    deadline: Instant,
    validate_ran: Arc<AtomicBool>,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl Instrumentation for SlowStartOrParseHook {
    fn phases(&self) -> InstrumentationPhases {
        let mut p = InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE);
        if self.with_request_phase {
            p = p.union(InstrumentationPhases::REQUEST);
        }
        p
    }

    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.events.lock().unwrap().push("req_start");
        if self.sleep_in == SleepIn::RequestStart {
            sleep_past_deadline(Some(self.deadline));
        }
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

    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        if self.sleep_in == SleepIn::Parse {
            sleep_past_deadline(Some(self.deadline));
        }
        if self.parse_err {
            ParseResult::Errors(vec![GraphQLError::new("custom parse error")])
        } else {
            next.run(ctx)
        }
    }

    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        self.validate_ran.store(true, Ordering::SeqCst);
        next.run(ctx)
    }
}

/// TE-3: Missing pre-prepare cancellation checks on `execute_document`,
/// `execute_incremental`, and `subscribe` allowed validation to run after
/// the timeout deadline had already elapsed.
#[tokio::test]
async fn te3_pre_prepare_cancellation_skips_validation_across_all_entries() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .build()
        .expect("valid schema");
    let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

    // 1. execute_document: on_request_start exceeds deadline -> wrap_validate must NOT run.
    {
        let validate_ran = Arc::new(AtomicBool::new(false));
        let events = Arc::new(Mutex::new(Vec::new()));
        let deadline = Instant::now() + Duration::from_millis(60);
        let hook: Arc<dyn Instrumentation> = Arc::new(SlowStartOrParseHook {
            sleep_in: SleepIn::RequestStart,
            parse_err: false,
            with_request_phase: true,
            deadline,
            validate_ran: Arc::clone(&validate_ran),
            events: Arc::clone(&events),
        });
        let req = ExecutionRequest::new("{ ok }")
            .instrumentation(hook)
            .deadline(Some(deadline));
        let resp = execute_document(&schema, &doc, &req).await;
        assert!(is_timeout_response(&resp));
        assert!(
            !validate_ran.load(Ordering::SeqCst),
            "TE-3 (execute_document): wrap_validate must not run when already expired"
        );
        assert_eq!(*events.lock().unwrap(), vec!["req_start", "req_cancel"]);
    }

    // 2. execute / execute_incremental / subscribe: slow wrap_parse exceeds deadline
    //    and returns Ok -> wrap_validate must NOT run (both with and without REQUEST hook).
    for with_request_phase in [true, false] {
        for entry in ["execute", "execute_incremental", "subscribe"] {
            let validate_ran = Arc::new(AtomicBool::new(false));
            let events = Arc::new(Mutex::new(Vec::new()));
            let deadline = Instant::now() + Duration::from_millis(60);
            let hook: Arc<dyn Instrumentation> = Arc::new(SlowStartOrParseHook {
                sleep_in: SleepIn::Parse,
                parse_err: false,
                with_request_phase,
                deadline,
                validate_ran: Arc::clone(&validate_ran),
                events: Arc::clone(&events),
            });
            let req = ExecutionRequest::new("{ ok }")
                .instrumentation(hook)
                .deadline(Some(deadline));
            let resp = run_single_entry(entry, &schema, &doc, req).await;
            assert!(
                is_timeout_response(&resp),
                "TE-3 ({entry}, req_hook={with_request_phase}): expected timeout: {resp:?}"
            );
            assert!(
                !validate_ran.load(Ordering::SeqCst),
                "TE-3 ({entry}, req_hook={with_request_phase}): wrap_validate must not run after slow parse expired deadline"
            );
            if with_request_phase {
                assert_eq!(*events.lock().unwrap(), vec!["req_start", "req_cancel"]);
            }
        }
    }
}

struct SlowValidateHook {
    validate_err: bool,
    with_request_phase: bool,
    with_execute_phase: bool,
    deadline: Instant,
    exec_started: Arc<AtomicBool>,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl Instrumentation for SlowValidateHook {
    fn phases(&self) -> InstrumentationPhases {
        let mut p = InstrumentationPhases::VALIDATE;
        if self.with_request_phase {
            p = p.union(InstrumentationPhases::REQUEST);
        }
        if self.with_execute_phase {
            p = p.union(InstrumentationPhases::EXECUTE);
        }
        p
    }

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

    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        sleep_past_deadline(Some(self.deadline));
        if self.validate_err {
            ValidateResult::errors(vec![GraphQLError::new("custom validate error")])
        } else {
            next.run(ctx)
        }
    }

    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.exec_started.store(true, Ordering::SeqCst);
        self.events.lock().unwrap().push("exec_start");
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.events.lock().unwrap().push("exec_end");
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("exec_cancel");
    }
}

/// TE-4: Slow validation exceeding the deadline must NOT enter
/// `on_execute_start` on any of the 4 timed single-response entries.
#[tokio::test]
async fn te4_pre_execute_cancellation_after_slow_validate_skips_on_execute_start() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .build()
        .expect("valid schema");
    let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

    for entry in [
        "execute",
        "execute_document",
        "execute_incremental",
        "subscribe",
    ] {
        let exec_started = Arc::new(AtomicBool::new(false));
        let events = Arc::new(Mutex::new(Vec::new()));
        let deadline = Instant::now() + Duration::from_millis(80);
        let hook: Arc<dyn Instrumentation> = Arc::new(SlowValidateHook {
            validate_err: false,
            with_request_phase: true,
            with_execute_phase: true,
            deadline,
            exec_started: Arc::clone(&exec_started),
            events: Arc::clone(&events),
        });
        let req = ExecutionRequest::new("{ ok }")
            .instrumentation(hook)
            .deadline(Some(deadline));
        let resp = run_single_entry(entry, &schema, &doc, req).await;
        assert!(
            is_timeout_response(&resp),
            "TE-4 ({entry}): expected timeout after slow validate: {resp:?}"
        );
        assert!(
            !exec_started.load(Ordering::SeqCst),
            "TE-4 ({entry}): on_execute_start must not run after validate exceeded deadline"
        );
        assert_eq!(*events.lock().unwrap(), vec!["req_start", "req_cancel"]);
    }
}

/// TE-5: Parse and prepare/validation errors produced after the deadline
/// has already elapsed must consistently return `request_timeout_response()`
/// and run `on_request_cancelled` (never `on_request_end`) across all 4
/// entries, whether `REQUEST` hooks are active or not.
#[tokio::test]
async fn te5_parse_and_prepare_errors_after_deadline_return_timeout_consistently() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .build()
        .expect("valid schema");
    let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

    // 1. Parse error after deadline
    for with_request_phase in [true, false] {
        for entry in ["execute", "execute_incremental", "subscribe"] {
            let events = Arc::new(Mutex::new(Vec::new()));
            let deadline = Instant::now() + Duration::from_millis(60);
            let hook: Arc<dyn Instrumentation> = Arc::new(SlowStartOrParseHook {
                sleep_in: SleepIn::Parse,
                parse_err: true,
                with_request_phase,
                deadline,
                validate_ran: Arc::new(AtomicBool::new(false)),
                events: Arc::clone(&events),
            });
            let req = ExecutionRequest::new("{ ok }")
                .instrumentation(hook)
                .deadline(Some(deadline));
            let resp = run_single_entry(entry, &schema, &doc, req).await;
            assert!(
                is_timeout_response(&resp),
                "TE-5 parse err ({entry}, req_hook={with_request_phase}): must return timeout: {resp:?}"
            );
            if with_request_phase {
                assert_eq!(
                    *events.lock().unwrap(),
                    vec!["req_start", "req_cancel"],
                    "TE-5 parse err ({entry}): must cancel request hooks"
                );
            }
        }
    }

    // 2. Prepare/validate error after deadline
    for (with_request_phase, with_execute_phase) in [(true, false), (false, true), (false, false)] {
        for entry in [
            "execute",
            "execute_document",
            "execute_incremental",
            "subscribe",
        ] {
            let events = Arc::new(Mutex::new(Vec::new()));
            let deadline = Instant::now() + Duration::from_millis(60);
            let hook: Arc<dyn Instrumentation> = Arc::new(SlowValidateHook {
                validate_err: true,
                with_request_phase,
                with_execute_phase,
                deadline,
                exec_started: Arc::new(AtomicBool::new(false)),
                events: Arc::clone(&events),
            });
            let req = ExecutionRequest::new("{ ok }")
                .instrumentation(hook)
                .deadline(Some(deadline));
            let resp = run_single_entry(entry, &schema, &doc, req).await;
            assert!(
                is_timeout_response(&resp),
                "TE-5 validate err ({entry}, req={with_request_phase}, exec={with_execute_phase}): must return timeout: {resp:?}"
            );
            if with_request_phase {
                assert_eq!(
                    *events.lock().unwrap(),
                    vec!["req_start", "req_cancel"],
                    "TE-5 validate err ({entry}): must cancel request hooks"
                );
            }
        }
    }
}

struct OuterFutureHook {
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl Instrumentation for OuterFutureHook {
    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.events.lock().unwrap().push("outer:req_start");
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        _ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        self.events.lock().unwrap().push("outer:req_end");
    }

    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
        self.events.lock().unwrap().push("outer:req_cancel");
    }

    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("outer:exec_start");
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        ExecuteAction::Future(Box::pin(async move { next.run(ctx).await }))
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.events.lock().unwrap().push("outer:exec_end");
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("outer:exec_cancel");
    }
}

struct InnerNestedHook {
    deadline: Instant,
    respond_after_sleep: bool,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl Instrumentation for InnerNestedHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::EXECUTE
    }

    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("inner:exec_start");
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        if self.respond_after_sleep {
            sleep_past_deadline(Some(self.deadline));
            ExecuteAction::Respond(ExecutionResponse::new(
                Some(Value::object([("ok", Value::from("inner_cached"))])),
                Vec::new(),
            ))
        } else {
            ExecuteAction::Continue(ctx, next)
        }
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.events.lock().unwrap().push("inner:exec_end");
        if !self.respond_after_sleep {
            sleep_past_deadline(Some(self.deadline));
        }
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("inner:exec_cancel");
    }
}

/// Multi-hook `NextExecute::run`: inner `on_execute_end` crossing the
/// deadline must not split-brain outer `on_execute_cancelled` /
/// `on_request_cancelled`, and inner `ExecuteAction::Respond` after
/// deadline must cancel both inner and outer execute + request hooks.
#[tokio::test]
async fn te6_nested_wrap_execute_agrees_on_commit_and_cancel() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: String! }")
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .build()
        .expect("valid schema");

    // Case 1: deadline expires during inner `on_execute_end` -> commit everywhere.
    let events = Arc::new(Mutex::new(Vec::new()));
    let deadline = Instant::now() + Duration::from_millis(80);
    let req = ExecutionRequest::new("{ ok }")
        .instrumentation(Arc::new(OuterFutureHook {
            events: Arc::clone(&events),
        }))
        .instrumentation(Arc::new(InnerNestedHook {
            deadline,
            respond_after_sleep: false,
            events: Arc::clone(&events),
        }))
        .deadline(Some(deadline));
    let resp = execute(&schema, req).await;
    assert!(
        !is_timeout_response(&resp),
        "committed response preserved: {resp:?}"
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "outer:req_start",
            "outer:exec_start",
            "inner:exec_start",
            "inner:exec_end",
            "outer:exec_end",
            "outer:req_end",
        ]
    );

    // Case 2: inner `wrap_execute` returns `Respond` after deadline -> cancel everywhere.
    let events = Arc::new(Mutex::new(Vec::new()));
    let deadline = Instant::now() + Duration::from_millis(80);
    let req = ExecutionRequest::new("{ ok }")
        .instrumentation(Arc::new(OuterFutureHook {
            events: Arc::clone(&events),
        }))
        .instrumentation(Arc::new(InnerNestedHook {
            deadline,
            respond_after_sleep: true,
            events: Arc::clone(&events),
        }))
        .deadline(Some(deadline));
    let resp = execute(&schema, req).await;
    assert!(
        is_timeout_response(&resp),
        "expired inner Respond times out: {resp:?}"
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "outer:req_start",
            "outer:exec_start",
            "inner:exec_start",
            "inner:exec_cancel",
            "outer:exec_cancel",
            "outer:req_cancel",
        ]
    );
}

/// Panic inside `on_execute_end` after commit must still cancel outer
/// `RequestHooks` and transition `CancelGuard` to `Cancelled` (preserving
/// `Timeout.tla`'s `PanicLeavesDoneAndDisposed`).
#[tokio::test]
async fn te7_panic_in_on_execute_end_cancels_request_hooks_and_cancellation() {
    struct PanicInExecEndHook {
        events: Arc<Mutex<Vec<&'static str>>>,
        cancel_slot: Arc<Mutex<Option<artemis_core::Cancellation>>>,
    }
    impl Instrumentation for PanicInExecEndHook {
        fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
            self.events.lock().unwrap().push("req_start");
            *self.cancel_slot.lock().unwrap() =
                ctx.data().get::<artemis_core::Cancellation>().cloned();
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
        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
            self.events.lock().unwrap().push("exec_end");
            panic!("boom in on_execute_end");
        }
        fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
            self.events.lock().unwrap().push("exec_cancel");
        }
    }

    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: String! }")
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .build()
        .expect("valid schema");
    let events = Arc::new(Mutex::new(Vec::new()));
    let cancel_slot = Arc::new(Mutex::new(None));
    let req = ExecutionRequest::new("{ ok }")
        .instrumentation(Arc::new(PanicInExecEndHook {
            events: Arc::clone(&events),
            cancel_slot: Arc::clone(&cancel_slot),
        }))
        .timeout(Some(Duration::from_secs(10)));

    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        poll_once(execute(&schema, req))
    }));
    assert!(panicked.is_err(), "panic in on_execute_end must propagate");
    assert_eq!(
        *events.lock().unwrap(),
        vec!["req_start", "exec_start", "exec_end", "req_cancel"]
    );
    let cancel = cancel_slot
        .lock()
        .unwrap()
        .clone()
        .expect("cancellation captured");
    assert!(
        cancel.is_cancelled(),
        "CancelGuard must transition to Cancelled on panic during on_execute_end"
    );
}

/// Timeout of the outer request in the inherited-`Cancellation` tests. It is a
/// `timeout`, not a precomputed `deadline`, so building the outer schema does
/// not use it up.
const NESTED_TIMEOUT: Duration = Duration::from_millis(80);

/// The outer request's deadline, as carried by its inherited `Cancellation`.
fn inherited_deadline(data: &artemis_core::RequestData) -> Instant {
    data.get::<artemis_core::Cancellation>()
        .and_then(artemis_core::Cancellation::deadline)
        .expect("timed outer request carries a deadline")
}

/// Obtain a `RequestData` carrying an already-cancelled `Cancellation`
/// from a real timed outer request, mirroring how a resolver clones `ctx.data`
/// into a nested untimed `execute()` / `execute_document()` call.
async fn capture_cancelled_inherited_data()
-> (artemis_core::RequestData, artemis_core::Cancellation) {
    let captured = Arc::new(Mutex::new(None));
    let captured_for_resolver = Arc::clone(&captured);
    let schema_slow = SchemaBuilder::new()
        .add_sdl("type Query { capture: String! }")
        .async_resolver("Query", "capture", move |ctx| {
            let captured_ref = Arc::clone(&captured_for_resolver);
            let data = ctx.data.clone();
            async move {
                let cancel = data
                    .get::<artemis_core::Cancellation>()
                    .cloned()
                    .expect("timed request carries Cancellation");
                *captured_ref.lock().unwrap() = Some((data, cancel));
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok(Value::from("never"))
            }
        })
        .build()
        .expect("valid schema");
    let resp = execute(
        &schema_slow,
        ExecutionRequest::new("{ capture }").timeout(Some(NESTED_TIMEOUT)),
    )
    .await;
    assert!(is_timeout_response(&resp));
    let (data, cancel) = captured.lock().unwrap().take().expect("captured");
    assert!(cancel.is_cancelled());
    (data, cancel)
}

struct TrackParseHook {
    parse_ran: Arc<AtomicBool>,
}

impl Instrumentation for TrackParseHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::PARSE
    }

    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        self.parse_ran.store(true, Ordering::SeqCst);
        next.run(ctx)
    }
}

struct TrackRequestStartHook {
    respond: bool,
    start_ran: Arc<AtomicBool>,
}

impl Instrumentation for TrackRequestStartHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.start_ran.store(true, Ordering::SeqCst);
        if self.respond {
            RequestAction::Respond(ExecutionResponse::new(
                Some(Value::object([("ok", Value::from("short_circuited"))])),
                Vec::new(),
            ))
        } else {
            RequestAction::Continue
        }
    }
}

struct SkipAfterDeadlineHook {
    deadline: Instant,
}

impl Instrumentation for SkipAfterDeadlineHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        sleep_past_deadline(Some(self.deadline));
        RequestAction::Skip
    }
}

/// TE-8: Nested untimed calls (on all four entry points) receiving an
/// already-cancelled inherited `Cancellation` must abort immediately before
/// `on_request_start`, `wrap_parse`, AST parsing, and `wrap_validate`,
/// returning `request_timeout_response()` (never parse errors or
/// `RequestAction::Respond` short-circuits).
#[tokio::test]
async fn te8_inherited_cancellation_already_cancelled_skips_parse_and_request_start() {
    let (cancelled_data, _cancel) = capture_cancelled_inherited_data().await;

    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: String! }")
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .build()
        .expect("valid schema");
    let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

    // 1. Uninstrumented `execute()` with syntax error must return timeout, NOT syntax error.
    {
        let mut req = ExecutionRequest::new("{ broken syntax");
        req.data = cancelled_data.clone();
        let resp = execute(&schema, req).await;
        assert!(
            is_timeout_response(&resp),
            "TE-8 (uninstrumented syntax err): expected timeout, got: {resp:?}"
        );
    }

    // 2. Parse-only `execute()` must NOT invoke `wrap_parse` when already cancelled.
    {
        let parse_ran = Arc::new(AtomicBool::new(false));
        let mut req = ExecutionRequest::new("{ ok }").instrumentation(Arc::new(TrackParseHook {
            parse_ran: Arc::clone(&parse_ran),
        }));
        req.data = cancelled_data.clone();
        let resp = execute(&schema, req).await;
        assert!(
            is_timeout_response(&resp),
            "TE-8 (parse-only): expected timeout, got: {resp:?}"
        );
        assert!(
            !parse_ran.load(Ordering::SeqCst),
            "TE-8 (parse-only): wrap_parse must not run when inherited Cancellation is already cancelled"
        );
    }

    // 3. All four entry points with a `REQUEST` hook (both `Continue` and `Respond`)
    //    must NOT invoke `on_request_start` or return a short-circuit response when already cancelled.
    for respond in [false, true] {
        for entry in [
            "execute",
            "execute_document",
            "execute_incremental",
            "subscribe",
        ] {
            let start_ran = Arc::new(AtomicBool::new(false));
            let mut req =
                ExecutionRequest::new("{ ok }").instrumentation(Arc::new(TrackRequestStartHook {
                    respond,
                    start_ran: Arc::clone(&start_ran),
                }));
            req.data = cancelled_data.clone();
            let resp = run_single_entry(entry, &schema, &doc, req).await;
            assert!(
                is_timeout_response(&resp),
                "TE-8 ({entry}, respond={respond}): expected timeout, got: {resp:?}"
            );
            assert!(
                !start_ran.load(Ordering::SeqCst),
                "TE-8 ({entry}, respond={respond}): on_request_start must not run when inherited Cancellation is already cancelled"
            );
        }
    }
}

/// TE-9: Inherited `Cancellation` expiring during `wrap_parse` (returning `Err`
/// or `Ok`) or during `on_request_start` returning `Skip` on untimed `execute()`
/// must return `request_timeout_response()` and never leak parse errors or
/// enter `wrap_validate` / `wrap_parse`.
#[tokio::test]
async fn te9_inherited_cancellation_expiring_during_parse_or_skip_returns_timeout() {
    let inner_schema = Arc::new(
        SchemaBuilder::new()
            .add_sdl("type Query { ok: String! }")
            .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
            .build()
            .expect("valid schema"),
    );

    // Case 1: `wrap_parse` expires the inherited deadline and returns Err -> must return timeout.
    {
        let inner = Arc::clone(&inner_schema);
        let nested_resp: Arc<Mutex<Option<ExecutionResponse>>> = Arc::new(Mutex::new(None));
        let nested_resp_ref = Arc::clone(&nested_resp);

        let outer_schema = SchemaBuilder::new()
            .add_sdl("type Query { run: String! }")
            .async_resolver("Query", "run", move |ctx| {
                let inner = Arc::clone(&inner);
                let nested_resp_ref = Arc::clone(&nested_resp_ref);
                let data = ctx.data.clone();
                let deadline = inherited_deadline(&data);
                async move {
                    let hook: Arc<dyn Instrumentation> = Arc::new(SlowStartOrParseHook {
                        sleep_in: SleepIn::Parse,
                        parse_err: true,
                        with_request_phase: false,
                        deadline,
                        validate_ran: Arc::new(AtomicBool::new(false)),
                        events: Arc::new(Mutex::new(Vec::new())),
                    });
                    let mut req = ExecutionRequest::new("{ ok }").instrumentation(hook);
                    req.data = data;
                    let resp = execute(&inner, req).await;
                    *nested_resp_ref.lock().unwrap() = Some(resp);
                    Ok(Value::from("outer"))
                }
            })
            .build()
            .expect("valid schema");

        let _ = execute(
            &outer_schema,
            ExecutionRequest::new("{ run }").timeout(Some(NESTED_TIMEOUT)),
        )
        .await;
        let resp = nested_resp
            .lock()
            .unwrap()
            .take()
            .expect("nested execute completed");
        assert!(
            is_timeout_response(&resp),
            "TE-9 (parse err after inherited deadline): expected timeout, got: {resp:?}"
        );
    }

    // Case 2: `on_request_start` expires the inherited deadline and returns `Skip`
    // (narrowing to `ParseValidateOnly`) -> `wrap_parse` must NOT run, must return timeout.
    {
        let inner = Arc::clone(&inner_schema);
        let nested_resp: Arc<Mutex<Option<ExecutionResponse>>> = Arc::new(Mutex::new(None));
        let nested_resp_ref = Arc::clone(&nested_resp);
        let parse_ran = Arc::new(AtomicBool::new(false));
        let parse_ran_ref = Arc::clone(&parse_ran);

        let outer_schema = SchemaBuilder::new()
            .add_sdl("type Query { run: String! }")
            .async_resolver("Query", "run", move |ctx| {
                let inner = Arc::clone(&inner);
                let nested_resp_ref = Arc::clone(&nested_resp_ref);
                let parse_ran_ref = Arc::clone(&parse_ran_ref);
                let data = ctx.data.clone();
                let deadline = inherited_deadline(&data);
                async move {
                    let mut req = ExecutionRequest::new("{ ok }")
                        .instrumentation(Arc::new(SkipAfterDeadlineHook { deadline }))
                        .instrumentation(Arc::new(TrackParseHook {
                            parse_ran: parse_ran_ref,
                        }));
                    req.data = data;
                    let resp = execute(&inner, req).await;
                    *nested_resp_ref.lock().unwrap() = Some(resp);
                    Ok(Value::from("outer"))
                }
            })
            .build()
            .expect("valid schema");

        let _ = execute(
            &outer_schema,
            ExecutionRequest::new("{ run }").timeout(Some(NESTED_TIMEOUT)),
        )
        .await;
        let resp = nested_resp
            .lock()
            .unwrap()
            .take()
            .expect("nested execute completed");
        assert!(
            is_timeout_response(&resp),
            "TE-9 (Skip after inherited deadline): expected timeout, got: {resp:?}"
        );
        assert!(
            !parse_ran.load(Ordering::SeqCst),
            "TE-9 (Skip after inherited deadline): wrap_parse must not run"
        );
    }
}

/// TE-10: Inherited `Cancellation` expiring during `wrap_validate` on untimed
/// `execute()` and `execute_document()` (uninstrumented / `ParseValidateOnly`
/// AND instrumented) must return `request_timeout_response()`, never a
/// validation error or `SUBSCRIPTION_NEEDS_STREAM_MESSAGE`.
#[tokio::test]
async fn te10_inherited_cancellation_expiring_during_prepare_returns_timeout() {
    let inner_schema = Arc::new(
        SchemaBuilder::new()
            .add_sdl("type Query { ok: String! } type Subscription { tick: Int! }")
            .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
            .build()
            .expect("valid schema"),
    );
    let query_doc = Arc::new(artemis_parser::parse("{ ok }").into_result().unwrap());
    let sub_doc = Arc::new(
        artemis_parser::parse("subscription { tick }")
            .into_result()
            .unwrap(),
    );

    for (entry, is_sub, validate_err, with_req_hook) in [
        ("execute", false, true, false),
        ("execute", true, false, false),
        ("execute", false, true, true),
        ("execute", true, false, true),
        ("execute_document", false, true, false),
        ("execute_document", true, false, false),
        ("execute_document", false, true, true),
        ("execute_document", true, false, true),
    ] {
        let inner = Arc::clone(&inner_schema);
        let doc = if is_sub {
            Arc::clone(&sub_doc)
        } else {
            Arc::clone(&query_doc)
        };
        let query = if is_sub {
            "subscription { tick }"
        } else {
            "{ ok }"
        };
        let nested_resp: Arc<Mutex<Option<ExecutionResponse>>> = Arc::new(Mutex::new(None));
        let nested_resp_ref = Arc::clone(&nested_resp);
        let events = Arc::new(Mutex::new(Vec::new()));
        let events_ref = Arc::clone(&events);

        let outer_schema = SchemaBuilder::new()
            .add_sdl("type Query { run: String! }")
            .async_resolver("Query", "run", move |ctx| {
                let inner = Arc::clone(&inner);
                let doc = Arc::clone(&doc);
                let nested_resp_ref = Arc::clone(&nested_resp_ref);
                let events_ref = Arc::clone(&events_ref);
                let data = ctx.data.clone();
                let deadline = inherited_deadline(&data);
                async move {
                    let hook: Arc<dyn Instrumentation> = Arc::new(SlowValidateHook {
                        validate_err,
                        with_request_phase: with_req_hook,
                        with_execute_phase: false,
                        deadline,
                        exec_started: Arc::new(AtomicBool::new(false)),
                        events: events_ref,
                    });
                    let mut req = ExecutionRequest::new(query).instrumentation(hook);
                    req.data = data;
                    let resp = run_single_entry(entry, &inner, &doc, req).await;
                    *nested_resp_ref.lock().unwrap() = Some(resp);
                    Ok(Value::from("outer"))
                }
            })
            .build()
            .expect("valid schema");

        let _ = execute(
            &outer_schema,
            ExecutionRequest::new("{ run }").timeout(Some(NESTED_TIMEOUT)),
        )
        .await;
        let resp = nested_resp
            .lock()
            .unwrap()
            .take()
            .expect("nested execute completed");
        assert!(
            is_timeout_response(&resp),
            "TE-10 ({entry}, is_sub={is_sub}, validate_err={validate_err}, req_hook={with_req_hook}): expected timeout, got: {resp:?}"
        );
        if with_req_hook {
            assert_eq!(
                *events.lock().unwrap(),
                vec!["req_start", "req_cancel"],
                "TE-10 ({entry}, is_sub={is_sub}, validate_err={validate_err}): request hook must cancel"
            );
        }
    }
}

/// TE-11a: Nested untimed `execute()` and `execute_document()` completing
/// normally with an active inherited `Cancellation` must NOT disarm or cancel
/// the outer request's `Cancellation`.
#[tokio::test]
async fn te11_inherited_cancellation_normal_completion_preserves_outer_token() {
    let inner_schema = Arc::new(
        SchemaBuilder::new()
            .add_sdl("type Query { ok: String! }")
            .sync_resolver("Query", "ok", |_| Ok(Value::from("nested_ok")))
            .build()
            .expect("valid schema"),
    );
    let doc = Arc::new(artemis_parser::parse("{ ok }").into_result().unwrap());

    for entry in ["execute", "execute_document"] {
        let inner = Arc::clone(&inner_schema);
        let doc = Arc::clone(&doc);
        let outer_still_cancels = Arc::new(AtomicBool::new(false));
        let outer_still_cancels_ref = Arc::clone(&outer_still_cancels);

        let outer_schema = SchemaBuilder::new()
            .add_sdl("type Query { run: String! }")
            .async_resolver("Query", "run", move |ctx| {
                let inner = Arc::clone(&inner);
                let doc = Arc::clone(&doc);
                let outer_still_cancels_ref = Arc::clone(&outer_still_cancels_ref);
                let data = ctx.data.clone();
                let deadline = inherited_deadline(&data);
                async move {
                    let cancel = data
                        .get::<artemis_core::Cancellation>()
                        .cloned()
                        .expect("outer Cancellation");
                    let mut req = ExecutionRequest::new("{ ok }");
                    req.data = data;
                    let resp = run_single_entry(entry, &inner, &doc, req).await;
                    assert_eq!(
                        resp.data
                            .as_ref()
                            .and_then(Value::as_object)
                            .and_then(|o| o.get("ok")),
                        Some(&Value::from("nested_ok"))
                    );
                    assert!(
                        !cancel.is_cancelled(),
                        "TE-11 ({entry}): normal nested completion must not cancel outer token"
                    );
                    sleep_past_deadline(Some(deadline));
                    outer_still_cancels_ref.store(cancel.is_cancelled(), Ordering::SeqCst);
                    Ok(Value::from("outer"))
                }
            })
            .build()
            .expect("valid schema");

        let _ = execute(
            &outer_schema,
            ExecutionRequest::new("{ run }").timeout(Some(NESTED_TIMEOUT)),
        )
        .await;
        assert!(
            outer_still_cancels.load(Ordering::SeqCst),
            "TE-11 ({entry}): outer Cancellation must remain active (not disarmed) after nested completion"
        );
    }
}

/// TE-11b: Deadline expiring during `on_execute_end` of a nested untimed
/// `execute()` or `execute_document()` with inherited `Cancellation` preserves
/// the committed response without split-brain hooks.
#[tokio::test]
async fn te11_inherited_cancellation_on_execute_end_preserves_response_without_split_brain() {
    let inner_schema = Arc::new(
        SchemaBuilder::new()
            .add_sdl("type Query { ok: String! }")
            .sync_resolver("Query", "ok", |_| Ok(Value::from("nested_ok")))
            .build()
            .expect("valid schema"),
    );
    let doc = Arc::new(artemis_parser::parse("{ ok }").into_result().unwrap());

    for entry in ["execute", "execute_document"] {
        let inner = Arc::clone(&inner_schema);
        let doc = Arc::clone(&doc);
        let events = Arc::new(Mutex::new(Vec::new()));
        let events_ref = Arc::clone(&events);
        let nested_resp: Arc<Mutex<Option<ExecutionResponse>>> = Arc::new(Mutex::new(None));
        let nested_resp_ref = Arc::clone(&nested_resp);

        let outer_schema = SchemaBuilder::new()
            .add_sdl("type Query { run: String! }")
            .async_resolver("Query", "run", move |ctx| {
                let inner = Arc::clone(&inner);
                let doc = Arc::clone(&doc);
                let events_ref = Arc::clone(&events_ref);
                let nested_resp_ref = Arc::clone(&nested_resp_ref);
                let data = ctx.data.clone();
                let deadline = inherited_deadline(&data);
                async move {
                    let hook: Arc<dyn Instrumentation> = Arc::new(SlowExecuteEndHook {
                        deadline,
                        wrap_future: false,
                        events: events_ref,
                    });
                    let mut req = ExecutionRequest::new("{ ok }").instrumentation(hook);
                    req.data = data;
                    let resp = run_single_entry(entry, &inner, &doc, req).await;
                    *nested_resp_ref.lock().unwrap() = Some(resp);
                    Ok(Value::from("outer"))
                }
            })
            .build()
            .expect("valid schema");

        let _ = execute(
            &outer_schema,
            ExecutionRequest::new("{ run }").timeout(Some(NESTED_TIMEOUT)),
        )
        .await;
        let resp = nested_resp
            .lock()
            .unwrap()
            .take()
            .expect("nested execute completed");
        assert!(
            !is_timeout_response(&resp),
            "TE-11 ({entry}): committed nested response must be preserved: {resp:?}"
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec!["req_start", "exec_start", "exec_end", "req_end"],
            "TE-11 ({entry}): hooks must pair cleanly without split-brain"
        );
    }
}

/// TE-12: A nested call with its own `timeout` must not outlive an inherited
/// `Cancellation` that is already cancelled: the fresh token of the owned
/// timeout replaces the inherited one, so the entry gate has to check it first.
#[tokio::test]
async fn te12_owned_timeout_honours_already_cancelled_inherited_token() {
    let (cancelled_data, _cancel) = capture_cancelled_inherited_data().await;
    let resolver_ran = Arc::new(AtomicBool::new(false));
    let resolver_ran_ref = Arc::clone(&resolver_ran);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: String! }")
        .sync_resolver("Query", "ok", move |_| {
            resolver_ran_ref.store(true, Ordering::SeqCst);
            Ok(Value::from("done"))
        })
        .build()
        .expect("valid schema");
    let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

    for with_hook in [false, true] {
        for entry in [
            "execute",
            "execute_document",
            "execute_incremental",
            "subscribe",
        ] {
            let start_ran = Arc::new(AtomicBool::new(false));
            let mut req = ExecutionRequest::new("{ ok }").timeout(Some(Duration::from_secs(30)));
            if with_hook {
                req = req.instrumentation(Arc::new(TrackRequestStartHook {
                    respond: false,
                    start_ran: Arc::clone(&start_ran),
                }));
            }
            req.data = cancelled_data.clone();
            let resp = run_single_entry(entry, &schema, &doc, req).await;
            assert!(
                is_timeout_response(&resp),
                "TE-12 ({entry}, with_hook={with_hook}): expected timeout, got: {resp:?}"
            );
            assert!(
                !start_ran.load(Ordering::SeqCst) && !resolver_ran.load(Ordering::SeqCst),
                "TE-12 ({entry}, with_hook={with_hook}): no hook or resolver may run"
            );
        }
    }
}

/// Outer request hook recording how it is closed.
struct RecordRequestHook {
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl Instrumentation for RecordRequestHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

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
}

/// Inner request hook returning `Respond`, optionally only once the token in
/// `ctx.data` has expired, or after removing that token.
struct RespondHook {
    expire: bool,
    remove_token: bool,
}

impl Instrumentation for RespondHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        if self.expire {
            let deadline = inherited_deadline(ctx.data());
            sleep_past_deadline(Some(deadline));
        }
        if self.remove_token {
            ctx.data_mut().remove::<artemis_core::Cancellation>();
        }
        RequestAction::Respond(ExecutionResponse::new(
            Some(Value::object([("ok", Value::from("cached"))])),
            Vec::new(),
        ))
    }
}

/// TE-13: `RequestAction::Respond` commits only while the request is not
/// cancelled, like `ExecuteAction::Respond` (TE-2). After the deadline, started
/// hooks close with `on_request_cancelled` and the caller gets the timeout
/// response. The hook's own edits to `ctx.data` decide which token counts.
#[tokio::test]
async fn te13_request_respond_after_deadline_cancels_hooks_and_times_out() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: String! }")
        .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
        .build()
        .expect("valid schema");
    let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

    for (expire, remove_token, timed_out) in [
        (false, false, false),
        (true, false, true),
        (true, true, false),
    ] {
        for entry in [
            "execute",
            "execute_document",
            "execute_incremental",
            "subscribe",
        ] {
            // The committing cases must not depend on the wall clock.
            let timeout = if expire {
                Duration::from_millis(30)
            } else {
                Duration::from_secs(30)
            };
            let events = Arc::new(Mutex::new(Vec::new()));
            let req = ExecutionRequest::new("{ ok }")
                .timeout(Some(timeout))
                .instrumentation(Arc::new(RecordRequestHook {
                    events: Arc::clone(&events),
                }))
                .instrumentation(Arc::new(RespondHook {
                    expire,
                    remove_token,
                }));
            let resp = run_single_entry(entry, &schema, &doc, req).await;
            let label = format!("TE-13 ({entry}, expire={expire}, remove_token={remove_token})");
            assert_eq!(is_timeout_response(&resp), timed_out, "{label}: {resp:?}");
            let close = if timed_out { "req_cancel" } else { "req_end" };
            assert_eq!(*events.lock().unwrap(), ["req_start", close], "{label}");
        }
    }
}

/// TE-14: A nested timed request (its own `timeout`/`deadline`) inheriting an
/// active outer `Cancellation` with an earlier deadline must clamp its budget
/// to the outer deadline across all four entry points (single-response and
/// incremental `@defer`), so nested resolvers observe the clamped deadline and
/// never outlive the enclosing request's deadline.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn te14_nested_owned_timeout_clamps_to_earlier_active_inherited_deadline() {
    let doc = Arc::new(artemis_parser::parse("{ slow }").into_result().unwrap());

    for entry in [
        "execute",
        "execute_document",
        "execute_incremental",
        "subscribe",
    ] {
        let doc = Arc::clone(&doc);
        let observed_deadline: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
        let observed_outer_deadline: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
        let nested_resp: Arc<Mutex<Option<ExecutionResponse>>> = Arc::new(Mutex::new(None));
        let obs_d = Arc::clone(&observed_deadline);
        let obs_outer_d = Arc::clone(&observed_outer_deadline);
        let resp_ref = Arc::clone(&nested_resp);

        let outer_schema = SchemaBuilder::new()
            .add_sdl("type Query { run: String! }")
            .async_resolver("Query", "run", move |ctx| {
                let doc = Arc::clone(&doc);
                let obs_d = Arc::clone(&obs_d);
                let obs_outer_d = Arc::clone(&obs_outer_d);
                let resp_ref = Arc::clone(&resp_ref);
                let data = ctx.data.clone();
                let outer_deadline = inherited_deadline(&data);
                *obs_outer_d.lock().unwrap() = Some(outer_deadline);
                async move {
                    let obs_d_inner = Arc::clone(&obs_d);
                    let inner_schema = SchemaBuilder::new()
                        .add_sdl("type Query { slow: String! }")
                        .incremental_delivery(true)
                        .async_resolver("Query", "slow", move |ictx| {
                            let obs_d_inner = Arc::clone(&obs_d_inner);
                            let d = ictx.deadline();
                            async move {
                                *obs_d_inner.lock().unwrap() = d;
                                tokio::time::sleep(Duration::from_secs(30)).await;
                                Ok(Value::from("never"))
                            }
                        })
                        .build()
                        .expect("valid schema");

                    // Nested request asks for 30s, but inherits an ~80ms outer deadline.
                    let mut req =
                        ExecutionRequest::new("{ slow }").timeout(Some(Duration::from_secs(30)));
                    req.data = data;
                    let resp = run_single_entry(entry, &inner_schema, &doc, req).await;
                    *resp_ref.lock().unwrap() = Some(resp);
                    Ok(Value::from("outer"))
                }
            })
            .build()
            .expect("valid schema");

        let outer_resp = tokio::time::timeout(
            Duration::from_secs(2),
            execute(
                &outer_schema,
                ExecutionRequest::new("{ run }").timeout(Some(NESTED_TIMEOUT)),
            ),
        )
        .await
        .expect("TE-14: nested request must not hang for 30s");
        assert!(is_timeout_response(&outer_resp));

        let outer_d = observed_outer_deadline.lock().unwrap().expect("outer_d");
        let nested_d = observed_deadline
            .lock()
            .unwrap()
            .expect("nested resolver observed deadline");
        assert_eq!(
            nested_d, outer_d,
            "TE-14 ({entry}): nested deadline must be clamped to active outer deadline"
        );
        // If nested finished before outer dropped it, it must also have timed out.
        if let Some(resp) = nested_resp.lock().unwrap().take() {
            assert!(
                is_timeout_response(&resp),
                "TE-14 ({entry}): nested response must be timeout: {resp:?}"
            );
        }
    }

    // Also verify a standalone (non-awaited-by-outer) nested call with a 30s timeout
    // inheriting an active ~80ms outer Cancellation times out at the outer deadline,
    // including for an incremental `@defer` stream.
    let (tx, rx) = tokio::sync::oneshot::channel();
    let tx = Arc::new(Mutex::new(Some(tx)));
    let outer_schema = SchemaBuilder::new()
        .add_sdl("type Query { hold: String! }")
        .async_resolver("Query", "hold", move |ctx| {
            let tx = Arc::clone(&tx);
            let data = ctx.data.clone();
            async move {
                if let Some(s) = tx.lock().unwrap().take() {
                    let _ = s.send(data);
                }
                std::future::pending::<()>().await;
                Ok(Value::from("never"))
            }
        })
        .build()
        .expect("valid schema");
    let mut outer_fut = Box::pin(execute(
        &outer_schema,
        ExecutionRequest::new("{ hold }").timeout(Some(NESTED_TIMEOUT)),
    ));
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    assert!(outer_fut.as_mut().poll(&mut cx).is_pending());
    let active_data = rx.await.expect("outer data");
    let outer_d = inherited_deadline(&active_data);

    let inner_schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! deferred: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("first")))
        .async_resolver("Query", "deferred", move |ctx| {
            assert_eq!(ctx.deadline(), Some(outer_d));
            async move {
                std::future::pending::<()>().await;
                Ok(Value::from("never"))
            }
        })
        .build()
        .expect("valid schema");

    let mut req = ExecutionRequest::new("{ fast ... @defer { deferred } }")
        .timeout(Some(Duration::from_secs(30)));
    req.data = active_data;
    let mut stream = execute_incremental(&inner_schema, req)
        .await
        .expect("stream starts");
    let first = stream.next().await.expect("initial");
    assert!(!first.is_last());
    let second = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("TE-14 (incremental): clamped StreamTimeout must fire at outer deadline")
        .expect("incremental timeout payload");
    assert!(stream.next().await.is_none());
    assert!(is_timeout_response(&second));
    assert!(second.is_last());
    assert!(second.incremental.is_some());
    drop(outer_fut);
}

/// TE-15: A nested timed request with a tighter deadline than the active outer
/// `Cancellation` keeps its own tighter deadline; timing out or completing
/// normally must leave the outer `Cancellation` active (neither cancelled nor
/// disarmed).
#[tokio::test]
async fn te15_nested_tighter_timeout_keeps_own_deadline_and_preserves_outer() {
    let doc = Arc::new(artemis_parser::parse("{ op }").into_result().unwrap());

    for should_timeout in [true, false] {
        let doc = Arc::clone(&doc);
        let observed_outer_active = Arc::new(AtomicBool::new(false));
        let observed_tighter = Arc::new(AtomicBool::new(false));
        let outer_active_ref = Arc::clone(&observed_outer_active);
        let tighter_ref = Arc::clone(&observed_tighter);

        let outer_schema = SchemaBuilder::new()
            .add_sdl("type Query { run: String! }")
            .async_resolver("Query", "run", move |ctx| {
                let doc = Arc::clone(&doc);
                let outer_active_ref = Arc::clone(&outer_active_ref);
                let tighter_ref = Arc::clone(&tighter_ref);
                let data = ctx.data.clone();
                let outer_cancel = data
                    .get::<artemis_core::Cancellation>()
                    .cloned()
                    .expect("outer cancel");
                let outer_deadline = outer_cancel.deadline().expect("outer deadline");
                async move {
                    let tighter_inner = Arc::clone(&tighter_ref);
                    let inner_schema = SchemaBuilder::new()
                        .add_sdl("type Query { op: String! }")
                        .async_resolver("Query", "op", move |ictx| {
                            let tighter_inner = Arc::clone(&tighter_inner);
                            let nested_d = ictx.deadline().expect("nested deadline");
                            tighter_inner.store(nested_d < outer_deadline, Ordering::SeqCst);
                            async move {
                                if should_timeout {
                                    std::future::pending::<()>().await;
                                }
                                Ok(Value::from("nested_ok"))
                            }
                        })
                        .build()
                        .expect("valid schema");

                    let mut req =
                        ExecutionRequest::new("{ op }").timeout(Some(Duration::from_millis(40)));
                    req.data = data;
                    let resp = run_single_entry("execute", &inner_schema, &doc, req).await;
                    assert_eq!(is_timeout_response(&resp), should_timeout);
                    outer_active_ref.store(!outer_cancel.is_cancelled(), Ordering::SeqCst);
                    Ok(Value::from("outer_ok"))
                }
            })
            .build()
            .expect("valid schema");

        let resp = execute(
            &outer_schema,
            ExecutionRequest::new("{ run }").timeout(Some(Duration::from_secs(10))),
        )
        .await;
        assert!(
            !is_timeout_response(&resp),
            "TE-15 (should_timeout={should_timeout}): outer request must still succeed: {resp:?}"
        );
        assert!(
            observed_tighter.load(Ordering::SeqCst),
            "TE-15 (should_timeout={should_timeout}): nested deadline must stay tighter than outer"
        );
        assert!(
            observed_outer_active.load(Ordering::SeqCst),
            "TE-15 (should_timeout={should_timeout}): outer Cancellation must remain active"
        );
    }
}

/// TE-16: A nested timed request receiving a disarmed outer `Cancellation`
/// (outer completed normally, even after its old deadline has elapsed) uses its
/// own budget unchanged; callers wanting detached work during an active outer
/// request opt out explicitly via `request.data.remove::<Cancellation>()`.
#[tokio::test]
async fn te16_nested_owned_timeout_ignores_disarmed_outer_and_allows_explicit_detach() {
    // 1. Disarmed outer token whose old deadline already elapsed must NOT clamp or abort.
    let captured = Arc::new(Mutex::new(None));
    let cap_ref = Arc::clone(&captured);
    let outer_schema = SchemaBuilder::new()
        .add_sdl("type Query { cap: String! }")
        .sync_resolver("Query", "cap", move |ctx| {
            *cap_ref.lock().unwrap() = Some(ctx.data.clone());
            Ok(Value::from("done"))
        })
        .build()
        .expect("valid schema");
    let resp = execute(
        &outer_schema,
        ExecutionRequest::new("{ cap }").timeout(Some(Duration::from_millis(30))),
    )
    .await;
    assert!(!is_timeout_response(&resp));
    let disarmed_data = captured.lock().unwrap().take().expect("captured");
    let old_deadline = inherited_deadline(&disarmed_data);
    sleep_past_deadline(Some(old_deadline));

    let inner_schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "ok", move |ctx| {
            let d = ctx.deadline().expect("own deadline");
            assert!(
                d > old_deadline,
                "disarmed outer deadline must not clamp new request"
            );
            Ok(Value::from("fresh"))
        })
        .build()
        .expect("valid schema");
    let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

    for entry in [
        "execute",
        "execute_document",
        "execute_incremental",
        "subscribe",
    ] {
        let mut req = ExecutionRequest::new("{ ok }").timeout(Some(Duration::from_secs(10)));
        req.data = disarmed_data.clone();
        let resp = run_single_entry(entry, &inner_schema, &doc, req).await;
        assert!(
            !is_timeout_response(&resp),
            "TE-16 ({entry}): disarmed outer token must not time out new request: {resp:?}"
        );
    }

    // 2. Explicit detach via `data.remove::<Cancellation>()` preserves full nested deadline.
    let detached_exceeded_outer = Arc::new(AtomicBool::new(false));
    let deo = Arc::clone(&detached_exceeded_outer);
    let detach_outer = SchemaBuilder::new()
        .add_sdl("type Query { run: String! }")
        .async_resolver("Query", "run", move |ctx| {
            let deo = Arc::clone(&deo);
            let mut data = ctx.data.clone();
            let outer_d = inherited_deadline(&data);
            data.remove::<artemis_core::Cancellation>();
            async move {
                let inner = SchemaBuilder::new()
                    .add_sdl("type Query { ok: String! }")
                    .sync_resolver("Query", "ok", move |ictx| {
                        let nested_d = ictx.deadline().expect("own deadline");
                        deo.store(nested_d > outer_d, Ordering::SeqCst);
                        Ok(Value::from("detached"))
                    })
                    .build()
                    .expect("valid schema");
                let mut req =
                    ExecutionRequest::new("{ ok }").timeout(Some(Duration::from_secs(30)));
                req.data = data;
                let resp = execute(&inner, req).await;
                assert!(!is_timeout_response(&resp));
                Ok(Value::from("outer"))
            }
        })
        .build()
        .expect("valid schema");

    let resp = execute(
        &detach_outer,
        ExecutionRequest::new("{ run }").timeout(Some(NESTED_TIMEOUT)),
    )
    .await;
    assert!(!is_timeout_response(&resp));
    assert!(
        detached_exceeded_outer.load(Ordering::SeqCst),
        "TE-16: removing Cancellation detaches nested request from outer deadline"
    );
}
