//! A field's `on_field_end` is observed when that field completes, on every
//! route: with no field wrapper, and with a `FieldWrapper` installed (the
//! object-level wrapped path added by PR #59, `execute_compiled_fields_wrapped`,
//! used to run every deferred end only after all async siblings finished).

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use artemis_core::{
    ExecutionRequest, FieldError, FieldInstrumentationContext, FieldTimingInstrumentation,
    FieldWrapContext, FieldWrapper, GraphQLError, Instrumentation, InstrumentationPhases,
    NextField, PathSegment, ResolveFuture, Schema, SchemaBuilder, Value, execute,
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

/// `FieldTimingInstrumentation` + `FieldWrapper` simultaneously with concurrent
/// async siblings (`fast` ~5 ms, `slow` ~50 ms): verifies `fast` records its
/// own ~5 ms duration (strictly much less than `slow`'s ~50 ms) in both
/// instrumentation registration orders and both response field orders, while
/// preserving exact GraphQL `OrderedMap` key ordering.
#[tokio::test]
async fn field_timing_with_field_wrapper_records_individual_sibling_durations() {
    for (query, expected_keys) in [
        ("{ fast slow }", ["fast", "slow"]),
        ("{ slow fast }", ["slow", "fast"]),
    ] {
        for timing_first in [true, false] {
            let fast_done = Arc::new(Notify::new());
            let fast_done_fast = Arc::clone(&fast_done);
            let fast_done_slow = Arc::clone(&fast_done);

            let schema = SchemaBuilder::new()
                .add_sdl("type Query { fast: Int! slow: Int! }")
                .async_resolver("Query", "fast", move |_| {
                    let done = Arc::clone(&fast_done_fast);
                    async move {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        done.notify_one();
                        Ok(Value::Int(1))
                    }
                })
                .async_resolver("Query", "slow", move |_| {
                    let done = Arc::clone(&fast_done_slow);
                    async move {
                        done.notified().await;
                        tokio::time::sleep(Duration::from_millis(45)).await;
                        Ok(Value::Int(2))
                    }
                })
                .build()
                .expect("valid schema");

            let timing = Arc::new(FieldTimingInstrumentation::new(true));
            let wrapper: Arc<dyn Instrumentation> = Arc::new(PassThrough);
            let req = ExecutionRequest::new(query);
            let req = if timing_first {
                req.instrumentation(Arc::clone(&timing) as Arc<dyn Instrumentation>)
                    .instrumentation(wrapper)
            } else {
                req.instrumentation(wrapper)
                    .instrumentation(Arc::clone(&timing) as Arc<dyn Instrumentation>)
            };

            let resp = execute(&schema, req).await;
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);

            // Response field ordering must match the query's selection order
            // regardless of which sibling resolved first.
            let obj = resp
                .data
                .as_ref()
                .and_then(Value::as_object)
                .expect("object data");
            let actual_keys: Vec<&str> = obj.iter().map(|(k, _)| k.as_str()).collect();
            assert_eq!(
                actual_keys.as_slice(),
                &expected_keys,
                "query={query} timing_first={timing_first}"
            );
            assert_eq!(obj.get("fast"), Some(&Value::Int(1)));
            assert_eq!(obj.get("slow"), Some(&Value::Int(2)));

            let timings = timing.timings();
            let fast_t = timings
                .iter()
                .find(|t| t.field_name == "fast")
                .expect("fast timing");
            let slow_t = timings
                .iter()
                .find(|t| t.field_name == "slow")
                .expect("slow timing");
            assert!(
                slow_t.duration >= Duration::from_millis(45),
                "slow should take >= 45ms, got {:?} (query={query}, timing_first={timing_first})",
                slow_t.duration
            );
            assert!(
                slow_t.duration.saturating_sub(fast_t.duration) >= Duration::from_millis(35),
                "fast ({:?}) must finish well before slow ({:?}) (query={query}, timing_first={timing_first})",
                fast_t.duration,
                slow_t.duration
            );
        }
    }
}

/// Companion wrapped list-element path (`execute_list_objects_wrapped` ->
/// `finish_wrapped_list_async_tail`): verifies `on_field_end` fires
/// immediately for each fast list-element field while slow list-element
/// siblings are still pending, with accurate per-path durations and exact
/// list/field ordering.
#[tokio::test]
async fn wrapped_list_element_siblings_fire_on_field_end_immediately_with_timing() {
    let fast_count = Arc::new(AtomicUsize::new(0));
    let all_fast_done = Arc::new(Notify::new());
    let fast_count_r = Arc::clone(&fast_count);
    let all_fast_done_f = Arc::clone(&all_fast_done);
    let all_fast_done_s = Arc::clone(&all_fast_done);

    let schema = SchemaBuilder::new()
        .add_sdl("type Item { fast: String! slow: String! } type Query { items: [Item!]! }")
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                Value::object([("id", Value::Int(0))]),
                Value::object([("id", Value::Int(1))]),
            ]))
        })
        .async_resolver("Item", "fast", move |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            let count = Arc::clone(&fast_count_r);
            let done = Arc::clone(&all_fast_done_f);
            async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                if count.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                    done.notify_waiters();
                }
                Ok(Value::from(format!("fast-{id}")))
            }
        })
        .async_resolver("Item", "slow", move |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            let done = Arc::clone(&all_fast_done_s);
            async move {
                done.notified().await;
                tokio::time::sleep(Duration::from_millis(45)).await;
                Ok(Value::from(format!("slow-{id}")))
            }
        })
        .build()
        .expect("valid schema");

    let timing = Arc::new(FieldTimingInstrumentation::new(true));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ items { fast slow } }")
            .instrumentation(Arc::clone(&timing) as Arc<dyn Instrumentation>)
            .instrumentation(Arc::new(PassThrough)),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);

    let items = resp
        .data
        .as_ref()
        .and_then(Value::as_object)
        .and_then(|o| o.get("items"))
        .and_then(Value::as_list)
        .expect("items list");
    assert_eq!(items.len(), 2);
    for (idx, item) in items.iter().enumerate() {
        let obj = item.as_object().expect("item object");
        let keys: Vec<&str> = obj.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(keys, vec!["fast", "slow"]);
        assert_eq!(obj.get("fast"), Some(&Value::from(format!("fast-{idx}"))));
        assert_eq!(obj.get("slow"), Some(&Value::from(format!("slow-{idx}"))));
    }

    let timings = timing.timings();
    for idx in 0..2usize {
        let path_for = |field: &str| {
            vec![
                PathSegment::Field("items".to_owned()),
                PathSegment::Index(idx),
                PathSegment::Field(field.to_owned()),
            ]
        };
        let fast_t = timings
            .iter()
            .find(|t| t.path == path_for("fast"))
            .expect("fast list-element timing");
        let slow_t = timings
            .iter()
            .find(|t| t.path == path_for("slow"))
            .expect("slow list-element timing");
        assert!(
            slow_t.duration.saturating_sub(fast_t.duration) >= Duration::from_millis(35),
            "items[{idx}].fast ({:?}) must finish well before items[{idx}].slow ({:?})",
            fast_t.duration,
            slow_t.duration
        );
    }
}

struct FieldEndRecord {
    name: String,
    path: Vec<PathSegment>,
    result: Result<Value, String>,
}

struct ErrorEndRecorder {
    records: Mutex<Vec<FieldEndRecord>>,
    fast_ended: Arc<Notify>,
    slow_released: Arc<AtomicBool>,
    fast_ended_before_release: AtomicBool,
}

impl Instrumentation for ErrorEndRecorder {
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
        result: Result<&Value, &GraphQLError>,
    ) {
        let started = *state
            .and_then(|s| s.downcast::<String>().ok())
            .expect("start state");
        assert_eq!(started, ctx.response_name);
        let mapped = match result {
            Ok(v) => Ok(v.clone()),
            Err(e) => Err(e.message.clone()),
        };
        self.records.lock().unwrap().push(FieldEndRecord {
            name: started,
            path: ctx.path.to_vec(),
            result: mapped,
        });
        if ctx.response_name == "fastErr" {
            self.fast_ended_before_release
                .store(!self.slow_released.load(Ordering::SeqCst), Ordering::SeqCst);
            self.fast_ended.notify_one();
        }
    }
}

/// Error handling and non-null bubbling on concurrent wrapped siblings:
/// `on_field_end` receives the exact `Err(&GraphQLError)` (with message and
/// path) immediately when the failing sibling resolves — while its slower
/// sibling is still gated — and non-null bubbling still preserves exact
/// GraphQL error propagation and response semantics.
#[tokio::test(start_paused = true)]
async fn wrapped_siblings_error_and_non_null_bubbling_fire_immediate_end() {
    for (non_null, sdl) in [
        (false, "type Query { fastErr: String slowOk: String! }"),
        (true, "type Query { fastErr: String! slowOk: String! }"),
    ] {
        let slow_gate = Arc::new(Notify::new());
        let slow_gate_r = Arc::clone(&slow_gate);
        let schema = SchemaBuilder::new()
            .add_sdl(sdl)
            .async_resolver("Query", "fastErr", |_| async {
                tokio::task::yield_now().await;
                Err(FieldError::new("boom-fast"))
            })
            .async_resolver("Query", "slowOk", move |_| {
                let gate = Arc::clone(&slow_gate_r);
                async move {
                    gate.notified().await;
                    Ok(Value::from("slow-val"))
                }
            })
            .build()
            .expect("valid schema");

        let fast_ended = Arc::new(Notify::new());
        let slow_released = Arc::new(AtomicBool::new(false));
        let recorder = Arc::new(ErrorEndRecorder {
            records: Mutex::new(Vec::new()),
            fast_ended: Arc::clone(&fast_ended),
            slow_released: Arc::clone(&slow_released),
            fast_ended_before_release: AtomicBool::new(false),
        });

        let req = ExecutionRequest::new("{ slowOk fastErr }")
            .instrumentation(Arc::clone(&recorder) as Arc<dyn Instrumentation>)
            .instrumentation(Arc::new(PassThrough));

        let driver = async {
            tokio::time::timeout(Duration::from_secs(1), fast_ended.notified())
                .await
                .expect("fastErr on_field_end must fire while slowOk is still gated");
            slow_released.store(true, Ordering::SeqCst);
            slow_gate.notify_one();
        };

        let (resp, ()) = tokio::join!(execute(&schema, req), driver);
        assert!(
            recorder.fast_ended_before_release.load(Ordering::SeqCst),
            "non_null={non_null}: fastErr end must fire before slowOk gate release"
        );
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(resp.errors[0].message, "boom-fast");
        assert_eq!(
            resp.errors[0].path,
            vec![PathSegment::Field("fastErr".to_owned())]
        );

        let recs = recorder.records.lock().unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].name, "fastErr");
        assert_eq!(recs[0].path, vec![PathSegment::Field("fastErr".to_owned())]);
        assert_eq!(recs[0].result, Err("boom-fast".to_owned()));
        assert_eq!(recs[1].name, "slowOk");
        assert_eq!(recs[1].path, vec![PathSegment::Field("slowOk".to_owned())]);
        assert_eq!(recs[1].result, Ok(Value::from("slow-val")));

        if non_null {
            assert_eq!(resp.data, Some(Value::Null));
        } else {
            let obj = resp
                .data
                .as_ref()
                .and_then(Value::as_object)
                .expect("nullable error keeps object");
            let keys: Vec<&str> = obj.iter().map(|(k, _)| k.as_str()).collect();
            assert_eq!(keys, vec!["slowOk", "fastErr"]);
            assert_eq!(obj.get("slowOk"), Some(&Value::from("slow-val")));
            assert_eq!(obj.get("fastErr"), Some(&Value::Null));
        }
    }
}

struct BalanceTracker {
    starts: Mutex<HashMap<String, usize>>,
    ends: Mutex<HashMap<String, usize>>,
    target_end_path: String,
    target_ended: Arc<Notify>,
}

impl BalanceTracker {
    fn new(target_end_path: &str, target_ended: Arc<Notify>) -> Self {
        Self {
            starts: Mutex::new(HashMap::new()),
            ends: Mutex::new(HashMap::new()),
            target_end_path: target_end_path.to_owned(),
            target_ended,
        }
    }

    fn path_key(path: &[PathSegment]) -> String {
        path.iter()
            .map(|seg| match seg {
                PathSegment::Field(f) => f.clone(),
                PathSegment::Index(i) => i.to_string(),
            })
            .collect::<Vec<_>>()
            .join(".")
    }
}

impl Instrumentation for BalanceTracker {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_start(&self, ctx: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        let key = Self::path_key(ctx.path);
        *self.starts.lock().unwrap().entry(key.clone()).or_insert(0) += 1;
        Some(Box::new(key))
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
        let key = Self::path_key(ctx.path);
        assert_eq!(started, key);
        let count = {
            let mut ends = self.ends.lock().unwrap();
            let entry = ends.entry(key.clone()).or_insert(0);
            *entry += 1;
            *entry
        };
        assert_eq!(
            count, 1,
            "on_field_end must never fire twice for `{key}` (fired {count} times)"
        );
        if key == self.target_end_path {
            self.target_ended.notify_one();
        }
    }
}

/// Hostile future cancellation/drop mid-`.await` on both wrapped object siblings
/// and wrapped list-element siblings: after `fast` resolves and fires
/// `on_field_end`, dropping the outer execution future while `slow` is still
/// pending must NEVER fire `on_field_end` a second time, NEVER fire
/// `on_field_end` for an unresolved field, and NEVER panic.
#[tokio::test(start_paused = true)]
async fn wrapped_siblings_hostile_drop_mid_await_never_double_fires_on_field_end() {
    // 1. Object siblings (`execute_compiled_fields_wrapped`): drop while `slow` is pending.
    {
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { fast: Int! slow: Int! }")
            .async_resolver("Query", "fast", |_| async {
                tokio::task::yield_now().await;
                Ok(Value::Int(1))
            })
            .async_resolver("Query", "slow", |_| async {
                std::future::pending::<()>().await;
                Ok(Value::Int(2))
            })
            .build()
            .expect("valid schema");

        let fast_ended = Arc::new(Notify::new());
        let tracker = Arc::new(BalanceTracker::new("fast", Arc::clone(&fast_ended)));
        {
            let exec_fut = execute(
                &schema,
                ExecutionRequest::new("{ fast slow }")
                    .instrumentation(Arc::clone(&tracker) as Arc<dyn Instrumentation>)
                    .instrumentation(Arc::new(PassThrough)),
            );
            tokio::pin!(exec_fut);
            tokio::select! {
                biased;
                () = fast_ended.notified() => {}
                _ = &mut exec_fut => panic!("slow sibling is pending forever"),
            }
        }

        let starts = tracker.starts.lock().unwrap();
        let ends = tracker.ends.lock().unwrap();
        assert_eq!(starts.get("fast"), Some(&1));
        assert_eq!(ends.get("fast"), Some(&1));
        assert_eq!(starts.get("slow"), Some(&1));
        assert_eq!(ends.get("slow"), None);
    }

    // 2. List-element siblings (`execute_list_objects_wrapped` -> `finish_wrapped_list_async_tail`).
    {
        let schema = SchemaBuilder::new()
            .add_sdl("type Item { fast: Int! slow: Int! } type Query { items: [Item!]! }")
            .sync_resolver("Query", "items", |_| {
                Ok(Value::List(vec![Value::object([("id", Value::Int(0))])]))
            })
            .async_resolver("Item", "fast", |_| async {
                tokio::task::yield_now().await;
                Ok(Value::Int(10))
            })
            .async_resolver("Item", "slow", |_| async {
                std::future::pending::<()>().await;
                Ok(Value::Int(20))
            })
            .build()
            .expect("valid schema");

        let fast_ended = Arc::new(Notify::new());
        let tracker = Arc::new(BalanceTracker::new("items.0.fast", Arc::clone(&fast_ended)));
        {
            let exec_fut = execute(
                &schema,
                ExecutionRequest::new("{ items { fast slow } }")
                    .instrumentation(Arc::clone(&tracker) as Arc<dyn Instrumentation>)
                    .instrumentation(Arc::new(PassThrough)),
            );
            tokio::pin!(exec_fut);
            tokio::select! {
                biased;
                () = fast_ended.notified() => {}
                _ = &mut exec_fut => panic!("slow list sibling is pending forever"),
            }
        }

        let starts = tracker.starts.lock().unwrap();
        let ends = tracker.ends.lock().unwrap();
        assert_eq!(starts.get("items"), Some(&1));
        assert_eq!(ends.get("items"), Some(&1));
        assert_eq!(starts.get("items.0.fast"), Some(&1));
        assert_eq!(ends.get("items.0.fast"), Some(&1));
        assert_eq!(starts.get("items.0.slow"), Some(&1));
        assert_eq!(ends.get("items.0.slow"), None);
    }
}

/// Fast path with `FieldWrapper` where `has_field_callbacks() == false` and no
/// callback-bearing instrumentation is installed: concurrent resolution still
/// preserves exact response field ordering in both completion orders.
#[tokio::test(start_paused = true)]
async fn wrapped_siblings_without_field_callbacks_preserve_concurrency_and_order() {
    for (query, expected_keys) in [
        ("{ fast slow }", ["fast", "slow"]),
        ("{ slow fast }", ["slow", "fast"]),
    ] {
        let fast_done = Arc::new(Notify::new());
        let fast_done_f = Arc::clone(&fast_done);
        let fast_done_s = Arc::clone(&fast_done);
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { fast: Int! slow: Int! }")
            .async_resolver("Query", "fast", move |_| {
                let done = Arc::clone(&fast_done_f);
                async move {
                    tokio::task::yield_now().await;
                    done.notify_one();
                    Ok(Value::Int(1))
                }
            })
            .async_resolver("Query", "slow", move |_| {
                let done = Arc::clone(&fast_done_s);
                async move {
                    done.notified().await;
                    Ok(Value::Int(2))
                }
            })
            .build()
            .expect("valid schema");

        let resp = execute(
            &schema,
            ExecutionRequest::new(query).instrumentation(Arc::new(PassThrough)),
        )
        .await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        let obj = resp
            .data
            .as_ref()
            .and_then(Value::as_object)
            .expect("object data");
        let actual_keys: Vec<&str> = obj.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(actual_keys.as_slice(), &expected_keys);
        assert_eq!(obj.get("fast"), Some(&Value::Int(1)));
        assert_eq!(obj.get("slow"), Some(&Value::Int(2)));
    }
}
