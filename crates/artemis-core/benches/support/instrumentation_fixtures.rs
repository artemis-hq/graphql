//! Shared instrumentation hook implementations and schema builder for
//! `instrumentation` and `instrumentation_allocs` benchmarks.

use std::hint::black_box;
use std::sync::Arc;

use artemis_core::{
    BoxFuture, ExecuteAction, ExecuteContext, ExecutionResponse, FieldTimingInstrumentation,
    FieldWrapContext, FieldWrapper, Instrumentation, InstrumentationPhases, NextExecute, NextField,
    NextParse, NextSubscribe, NextValidate, ParseContext, ParseResult, RequestAction,
    RequestContext, RequestEndContext, ResolveFuture, Schema, SchemaBuilder, SubscribeContext,
    ValidateContext, ValidateResult, Value, subscription,
};

pub(crate) struct NoOpAll;
impl Instrumentation for NoOpAll {}

pub(crate) struct NoOpParseValidate;
impl Instrumentation for NoOpParseValidate {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
    }
}

pub(crate) struct RequestStateHook;
impl Instrumentation for RequestStateHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        ctx.set_state(42_u64);
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        black_box(ctx.state::<u64>());
    }
}

pub(crate) struct ParseWrapper;
impl Instrumentation for ParseWrapper {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::PARSE
    }

    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        next.run(ctx)
    }
}

pub(crate) struct ValidateWrapper;
impl Instrumentation for ValidateWrapper {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::VALIDATE
    }

    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        next.run(ctx)
    }
}

pub(crate) struct ExecuteContinueWrapper;
impl Instrumentation for ExecuteContinueWrapper {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::EXECUTE
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        ExecuteAction::Continue(ctx, next)
    }
}

pub(crate) struct ExecuteFutureWrapper;
impl Instrumentation for ExecuteFutureWrapper {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::EXECUTE
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        ExecuteAction::future(async move { next.run(ctx).await })
    }
}

pub(crate) struct SubscribeWrapper;
impl Instrumentation for SubscribeWrapper {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::SUBSCRIBE
    }

    fn wrap_subscribe<'a>(
        &'a self,
        ctx: SubscribeContext<'a>,
        next: NextSubscribe<'a>,
    ) -> BoxFuture<'a, Result<subscription::EventStream, ExecutionResponse>> {
        next.run(ctx)
    }
}

pub(crate) struct SyncFieldWrap;
impl FieldWrapper for SyncFieldWrap {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        next.resolve(ctx)
    }
}
impl Instrumentation for SyncFieldWrap {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

pub(crate) struct AsyncFieldWrap;
impl FieldWrapper for AsyncFieldWrap {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        ResolveFuture::pending(async move { next.resolve(ctx).await })
    }
}
impl Instrumentation for AsyncFieldWrap {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

pub(crate) fn build_schema() -> Schema {
    let items: Vec<Value> = (0..100_i64)
        .map(|i| {
            Value::object([
                ("id", Value::Int(i)),
                ("title", Value::String(format!("Item {i}"))),
                ("score", Value::Int(i * 10)),
                ("active", Value::Boolean(i % 2 == 0)),
            ])
        })
        .collect();
    let items_arc = Arc::new(items);

    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                ping: String!
                items: [Item!]!
            }
            type Item {
                id: Int!
                title: String!
                score: Int!
                active: Boolean!
            }
            type Subscription {
                tick: Int!
            }
            ",
        )
        .sync_resolver("Query", "ping", |_| Ok(Value::from("pong")))
        .sync_resolver("Query", "items", move |_| {
            Ok(Value::List((*items_arc).clone()))
        })
        .sync_subscription("Subscription", "tick", |_| {
            Ok(subscription::event_stream(subscription::iter([Ok(
                Value::Int(1),
            )])))
        })
        .build()
        .expect("valid schema")
}

pub(crate) struct HookSets {
    pub(crate) noop_all: Vec<Arc<dyn Instrumentation>>,
    pub(crate) noop_pv: Vec<Arc<dyn Instrumentation>>,
    pub(crate) single_pv: Vec<Arc<dyn Instrumentation>>,
    pub(crate) req_state: Vec<Arc<dyn Instrumentation>>,
    pub(crate) exec_future: Vec<Arc<dyn Instrumentation>>,
    pub(crate) sync_fw: Vec<Arc<dyn Instrumentation>>,
    pub(crate) async_fw: Vec<Arc<dyn Instrumentation>>,
    pub(crate) pv_plus_timing: Vec<Arc<dyn Instrumentation>>,
    pub(crate) per_phase_sync: Vec<Arc<dyn Instrumentation>>,
    pub(crate) per_phase_async_exec: Vec<Arc<dyn Instrumentation>>,
    pub(crate) sub_wrap: Vec<Arc<dyn Instrumentation>>,
}

impl HookSets {
    pub(crate) fn new() -> Self {
        Self {
            noop_all: (0..4)
                .map(|_| Arc::new(NoOpAll) as Arc<dyn Instrumentation>)
                .collect(),
            noop_pv: (0..4)
                .map(|_| Arc::new(NoOpParseValidate) as Arc<dyn Instrumentation>)
                .collect(),
            single_pv: vec![Arc::new(NoOpParseValidate)],
            req_state: vec![Arc::new(RequestStateHook)],
            exec_future: vec![Arc::new(ExecuteFutureWrapper)],
            sync_fw: vec![Arc::new(SyncFieldWrap)],
            async_fw: vec![Arc::new(AsyncFieldWrap)],
            pv_plus_timing: vec![
                Arc::new(NoOpParseValidate),
                Arc::new(FieldTimingInstrumentation::new(false)),
            ],
            per_phase_sync: vec![
                Arc::new(RequestStateHook),
                Arc::new(ParseWrapper),
                Arc::new(ValidateWrapper),
                Arc::new(ExecuteContinueWrapper),
                Arc::new(SyncFieldWrap),
            ],
            per_phase_async_exec: vec![
                Arc::new(RequestStateHook),
                Arc::new(ParseWrapper),
                Arc::new(ValidateWrapper),
                Arc::new(ExecuteFutureWrapper),
            ],
            sub_wrap: vec![Arc::new(SubscribeWrapper)],
        }
    }
}
