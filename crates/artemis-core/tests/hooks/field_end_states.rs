//! A field's `on_field_end` is observed when that field completes, on every
//! route: with no field wrapper, and with a `FieldWrapper` installed (the
//! object-level wrapped path added by PR #59, `execute_compiled_fields_wrapped`,
//! used to run every deferred end only after all async siblings finished).

use std::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use artemis_core::{
    ExecutionRequest, FieldInstrumentationContext, FieldWrapContext, FieldWrapper, GraphQLError,
    Instrumentation, InstrumentationPhases, NextField, ResolveFuture, Schema, SchemaBuilder, Value,
    execute,
};
use tokio::sync::Notify;

fn schema(slow_gate: Arc<Notify>) -> Schema {
    SchemaBuilder::new()
        .add_sdl("type Query { fast: Int! slow: Int! }")
        .async_resolver("Query", "fast", |_| async {
            tokio::task::yield_now().await;
            Ok(Value::Int(1))
        })
        .async_resolver("Query", "slow", move |_| {
            let gate = Arc::clone(&slow_gate);
            async move {
                gate.notified().await;
                Ok(Value::Int(2))
            }
        })
        .build()
        .expect("valid schema")
}

/// Records the order `on_field_end` arrives in and whether `fast`'s end fired
/// before `slow`'s gate was released.
struct Recorder {
    ends: Mutex<Vec<String>>,
    fast_ended: Arc<Notify>,
    slow_released: Arc<AtomicBool>,
    fast_ended_before_release: AtomicBool,
}

impl Instrumentation for Recorder {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_start(&self, ctx: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        Some(Box::new(ctx.response_name.to_owned()))
    }

    fn on_field_end(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
        state: Option<Box<dyn Any + Send>>,
        _result: Result<&Value, &GraphQLError>,
    ) {
        let started = *state
            .and_then(|s| s.downcast::<String>().ok())
            .expect("start state");
        assert_eq!(started, ctx.response_name);
        self.ends.lock().unwrap().push(started);
        if ctx.response_name == "fast" {
            self.fast_ended_before_release
                .store(!self.slow_released.load(Ordering::SeqCst), Ordering::SeqCst);
            self.fast_ended.notify_one();
        }
    }
}

/// A pass-through field wrapper (like `artemis-opentelemetry`'s field spans).
struct PassThrough;

impl FieldWrapper for PassThrough {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        next.resolve(ctx)
    }
}

impl Instrumentation for PassThrough {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn has_field_callbacks(&self) -> bool {
        false
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

async fn run(with_wrapper: bool) -> (Vec<String>, bool) {
    let slow_gate = Arc::new(Notify::new());
    let fast_ended = Arc::new(Notify::new());
    let slow_released = Arc::new(AtomicBool::new(false));
    let schema = schema(Arc::clone(&slow_gate));
    let recorder = Arc::new(Recorder {
        ends: Mutex::new(Vec::new()),
        fast_ended: Arc::clone(&fast_ended),
        slow_released: Arc::clone(&slow_released),
        fast_ended_before_release: AtomicBool::new(false),
    });
    let mut req = ExecutionRequest::new("{ fast slow }")
        .instrumentation(Arc::clone(&recorder) as Arc<dyn Instrumentation>);
    if with_wrapper {
        req = req.instrumentation(Arc::new(PassThrough));
    }

    let driver = async {
        tokio::time::timeout(Duration::from_secs(1), fast_ended.notified())
            .await
            .expect("fast on_field_end must fire before slow completes");
        slow_released.store(true, Ordering::SeqCst);
        slow_gate.notify_one();
    };
    let (resp, ()) = tokio::join!(execute(&schema, req), driver);
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    (
        std::mem::take(&mut *recorder.ends.lock().unwrap()),
        recorder.fast_ended_before_release.load(Ordering::SeqCst),
    )
}

fn assert_fast_ends_first((ends, before_release): &(Vec<String>, bool)) {
    assert_eq!(
        ends.as_slice(),
        ["fast", "slow"],
        "ends in completion order: {ends:?}"
    );
    assert!(
        *before_release,
        "fast's on_field_end must fire while slow is still gated"
    );
}

#[tokio::test(start_paused = true)]
async fn field_ends_arrive_when_each_field_completes_without_a_wrapper() {
    assert_fast_ends_first(&run(false).await);
}

/// Before the fix: `fast`'s `on_field_end` was deferred until after `slow` finished.
#[tokio::test(start_paused = true)]
async fn field_ends_arrive_when_each_field_completes_with_a_wrapper() {
    assert_fast_ends_first(&run(true).await);
}
