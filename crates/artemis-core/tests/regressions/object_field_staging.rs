//! Regression and state-machine tests for object field staging in
//! `src/executor/fields/` (`FieldStep`, `PendingObjectFields`,
//! `HybridCustomQueue`, `HybridPhase1`, `Phase1Errors`, `ObjectResult`,
//! `ResultSlot`, and `ObjectBuilder`).

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use artemis_core::resolver::{FieldResolver, OwnedResolveContext, ResolveContext, ResolveFuture};
use artemis_core::{
    ExecutionRequest, FieldError, FieldInstrumentationContext, GraphQLError, Instrumentation,
    InstrumentationPhases, ObjectField, OrderedMap, PathSegment, ScalarCoercer, SchemaBuilder,
    TypedObject, Value, execute, is_timeout_response,
};

type ValueFn = Arc<dyn Fn(&Value) -> Result<Value, FieldError> + Send + Sync>;

/// A `FieldResolver` that exercises `resolve_detached_borrowed` -> `Pending`,
/// producing `FieldStep::PendingDetached`.
struct DetachedAsyncResolver {
    delay_yields: usize,
    value_fn: ValueFn,
    calls: Option<Arc<AtomicUsize>>,
}

impl FieldResolver for DetachedAsyncResolver {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let out = (self.value_fn)(ctx.parent);
        let yields = self.delay_yields;
        let calls = self.calls.clone();
        ResolveFuture::pending(async move {
            if let Some(c) = calls {
                c.fetch_add(1, Ordering::SeqCst);
            }
            for _ in 0..yields {
                tokio::task::yield_now().await;
            }
            out.map(Into::into)
        })
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let out = (self.value_fn)(ctx.parent);
        let yields = self.delay_yields;
        let calls = self.calls.clone();
        Some(ResolveFuture::pending(async move {
            if let Some(c) = calls {
                c.fetch_add(1, Ordering::SeqCst);
            }
            for _ in 0..yields {
                tokio::task::yield_now().await;
            }
            out.map(Into::into)
        }))
    }
}

/// A `FieldResolver` that forces the borrowing `resolve()` fallback (returns
/// `None` from both `resolve_detached_borrowed` and `resolve_owned`), producing
/// `FieldStep::PendingFuture`.
struct BoxedFallbackAsyncResolver {
    delay_yields: usize,
    value_fn: ValueFn,
}

impl FieldResolver for BoxedFallbackAsyncResolver {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let out = (self.value_fn)(ctx.parent);
        let yields = self.delay_yields;
        ResolveFuture::pending(async move {
            for _ in 0..yields {
                tokio::task::yield_now().await;
            }
            out.map(Into::into)
        })
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        _ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        None
    }

    fn resolve_owned<'a>(
        &'a self,
        _ctx: &mut Option<OwnedResolveContext<'a>>,
    ) -> Option<ResolveFuture<'a>> {
        None
    }
}

/// A custom `TypedObject` for testing `execute_compiled_fields_hybrid_typed_raw`.
#[derive(Clone)]
struct TypedItem {
    id: String,
    label: Option<String>,
    tag: String,
}

impl TypedObject for TypedItem {
    fn type_name(&self) -> &'static str {
        "Item"
    }

    fn field(&self, name: &str) -> Option<ObjectField<'_>> {
        match name {
            "id" => Some(ObjectField::Str(&self.id)),
            "label" => match &self.label {
                Some(s) => Some(ObjectField::Str(s)),
                None => Some(ObjectField::Null),
            },
            "tag" => Some(ObjectField::Str(&self.tag)),
            _ => None,
        }
    }

    fn take_field(&mut self, name: &str) -> Option<Value> {
        match name {
            "id" => Some(Value::String(std::mem::take(&mut self.id))),
            "label" => self.label.take().map(Value::String).or(Some(Value::Null)),
            "tag" => Some(Value::String(std::mem::take(&mut self.tag))),
            _ => None,
        }
    }

    fn to_value_object(&self) -> OrderedMap<String, Value> {
        let mut map = OrderedMap::with_capacity(3);
        map.insert("id".to_owned(), Value::String(self.id.clone()));
        map.insert(
            "label".to_owned(),
            self.label
                .as_ref()
                .map_or(Value::Null, |s| Value::String(s.clone())),
        );
        map.insert("tag".to_owned(), Value::String(self.tag.clone()));
        map
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync + 'static) {
        self
    }

    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync + 'static> {
        self
    }
}

struct CountingScalar {
    calls: Arc<AtomicUsize>,
}

impl ScalarCoercer for CountingScalar {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(value.clone())
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        Ok(value.clone())
    }
}

/// Detached fields (1 detached, 2 detached, detached + boxed future, boxed
/// future + detached) and non-null bubbling on `BorrowedOnly` parallel objects
/// and serial mutations.
#[tokio::test]
#[expect(clippy::too_many_lines)]
async fn borrowed_parallel_and_serial_detached_combinations_and_bubbling() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                node: Node
            }
            type Mutation {
                step1: String!
                step2: String!
                step3: String!
            }
            type Node {
                det1: String!
                det2: String!
                boxed: String!
                syncOk: String!
                syncFail: String!
                detErr: String
            }
            ",
        )
        .sync_resolver("Query", "node", |_| {
            Ok(Value::object([("seed", Value::Int(1))]))
        })
        .resolver_impl(
            "Node",
            "det1",
            DetachedAsyncResolver {
                delay_yields: 1,
                value_fn: Arc::new(|_| Ok(Value::from("d1"))),
                calls: None,
            },
        )
        .resolver_impl(
            "Node",
            "det2",
            DetachedAsyncResolver {
                delay_yields: 2,
                value_fn: Arc::new(|_| Ok(Value::from("d2"))),
                calls: None,
            },
        )
        .resolver_impl(
            "Node",
            "boxed",
            BoxedFallbackAsyncResolver {
                delay_yields: 1,
                value_fn: Arc::new(|_| Ok(Value::from("bx"))),
            },
        )
        .sync_resolver("Node", "syncOk", |_| Ok(Value::from("ok")))
        .sync_resolver("Node", "syncFail", |_| Err(FieldError::new("sync-boom")))
        .resolver_impl(
            "Node",
            "detErr",
            DetachedAsyncResolver {
                delay_yields: 1,
                value_fn: Arc::new(|_| Err(FieldError::new("det-sibling-err"))),
                calls: None,
            },
        )
        .resolver_impl(
            "Mutation",
            "step1",
            DetachedAsyncResolver {
                delay_yields: 1,
                value_fn: Arc::new(|_| Ok(Value::from("m1"))),
                calls: None,
            },
        )
        .resolver_impl(
            "Mutation",
            "step2",
            DetachedAsyncResolver {
                delay_yields: 1,
                value_fn: Arc::new(|_| Ok(Value::from("m2"))),
                calls: None,
            },
        )
        .resolver_impl(
            "Mutation",
            "step3",
            BoxedFallbackAsyncResolver {
                delay_yields: 1,
                value_fn: Arc::new(|_| Ok(Value::from("m3"))),
            },
        )
        .build()
        .expect("valid schema");

    // 1. Single detached + sync ok (`OneDetached`)
    let r = execute(&schema, ExecutionRequest::new("{ node { syncOk det1 } }")).await;
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(
        r.to_json_string(),
        r#"{"data":{"node":{"syncOk":"ok","det1":"d1"}}}"#
    );

    // 2. Two detached (`OneDetached -> Many`)
    let r = execute(&schema, ExecutionRequest::new("{ node { det1 det2 } }")).await;
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(
        r.to_json_string(),
        r#"{"data":{"node":{"det1":"d1","det2":"d2"}}}"#
    );

    // 3. Detached then boxed future (`OneDetached -> Many`)
    let r = execute(&schema, ExecutionRequest::new("{ node { det1 boxed } }")).await;
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(
        r.to_json_string(),
        r#"{"data":{"node":{"det1":"d1","boxed":"bx"}}}"#
    );

    // 4. Boxed future then detached (`OneFuture -> Many`)
    let r = execute(&schema, ExecutionRequest::new("{ node { boxed det1 } }")).await;
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(
        r.to_json_string(),
        r#"{"data":{"node":{"boxed":"bx","det1":"d1"}}}"#
    );

    // 5. Sync non-null bubble BEFORE pending detached field: object bubbles to
    //    null, sibling pending detached field STILL runs and reports its error,
    //    and `ResultSlot::Discarded` prevents any OOB write.
    let r = execute(
        &schema,
        ExecutionRequest::new("{ node { syncFail detErr det1 } }"),
    )
    .await;
    assert_eq!(r.data, Some(Value::object([("node", Value::Null)])));
    let msgs: Vec<&str> = r.errors.iter().map(|e| e.message.as_str()).collect();
    assert_eq!(msgs, vec!["sync-boom", "det-sibling-err"]);

    // 6. Serial mutation with multiple detached + boxed resolvers.
    let r = execute(
        &schema,
        ExecutionRequest::new("mutation { step1 step2 step3 }"),
    )
    .await;
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(
        r.to_json_string(),
        r#"{"data":{"step1":"m1","step2":"m2","step3":"m3"}}"#
    );
}

/// Exercises all four hybrid parent representations (owned `Value::Object`,
/// uniquely-owned `SharedSlice`, shared `SharedSlice`, and `Value::Typed` both
/// unique and shared) across:
/// - Phase 1 bubble + pending detached field (pre-bubbled `ResultSlot::Discarded`)
/// - Phase 2 default non-null bubble + pending detached field
/// - Multi-custom-field `HybridCustomQueue` (`ManyFutures`, `ManyWithDetached`,
///   and two detached fields on the same object)
/// - Exact document-order Phase 1 + Phase 2 error merging
#[tokio::test]
#[expect(clippy::too_many_lines)]
async fn hybrid_paths_detached_bubbling_and_phase1_phase2_error_ordering() {
    let shared_typed = Arc::new(TypedItem {
        id: "typed-shared".to_owned(),
        label: None,
        tag: "ts".to_owned(),
    });
    let shared_typed_clone = Arc::clone(&shared_typed);

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                ownedObj: Item
                uniqueTyped: Item
                sharedTyped: Item
                items: [Item]
            }
            type Item {
                id: String!
                label: String!
                tag: String!
                det1: String
                det2: String
                syncErr: String
                syncFail: String!
                detErr: String
            }
            ",
        )
        .sync_resolver("Query", "ownedObj", |_| {
            Ok(Value::object([
                ("id", Value::from("owned-1")),
                ("label", Value::Null),
                ("tag", Value::from("o")),
            ]))
        })
        .sync_resolver("Query", "uniqueTyped", |_| {
            Ok(Value::Typed(Arc::new(TypedItem {
                id: "typed-uniq".to_owned(),
                label: None,
                tag: "tu".to_owned(),
            })))
        })
        .sync_resolver("Query", "sharedTyped", move |_| {
            Ok(Value::Typed(
                Arc::clone(&shared_typed_clone) as Arc<dyn TypedObject>
            ))
        })
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                // Item 0: pre-bubbles on default `label: String!` while `det1` is pending
                Value::object([
                    ("id", Value::from("i0")),
                    ("label", Value::Null),
                    ("tag", Value::from("t0")),
                ]),
                // Item 1: active with pending detached `det1`
                Value::object([
                    ("id", Value::from("i1")),
                    ("label", Value::from("ok1")),
                    ("tag", Value::from("t1")),
                ]),
            ]))
        })
        .resolver_impl(
            "Item",
            "det1",
            DetachedAsyncResolver {
                delay_yields: 1,
                value_fn: Arc::new(|_| Ok(Value::from("D1"))),
                calls: None,
            },
        )
        .resolver_impl(
            "Item",
            "det2",
            DetachedAsyncResolver {
                delay_yields: 2,
                value_fn: Arc::new(|_| Ok(Value::from("D2"))),
                calls: None,
            },
        )
        .sync_resolver("Item", "syncErr", |_| {
            Err(FieldError::new("custom-phase1-err"))
        })
        .sync_resolver("Item", "syncFail", |_| {
            Err(FieldError::new("custom-phase1-bubble"))
        })
        .resolver_impl(
            "Item",
            "detErr",
            DetachedAsyncResolver {
                delay_yields: 1,
                value_fn: Arc::new(|_| Err(FieldError::new("detached-err"))),
                calls: None,
            },
        )
        .build()
        .expect("valid schema");

    for root in ["ownedObj", "uniqueTyped", "sharedTyped"] {
        // Case A: Phase 1 custom error (idx 2) + Phase 2 default non-null error
        // (idx 1) + pending detached field (idx 3) -> document order preserved
        // (`label` error before `syncErr` error, followed by async `detErr`).
        let q = format!("{{ {root} {{ id label syncErr detErr }} }}");
        let resp = execute(&schema, ExecutionRequest::new(q)).await;
        assert_eq!(
            resp.data,
            Some(Value::object([(root, Value::Null)])),
            "root={root}: expected null bubble"
        );
        let paths: Vec<String> = resp
            .errors
            .iter()
            .map(|e| {
                e.path
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(".")
            })
            .collect();
        assert_eq!(
            paths,
            vec![
                format!("{root}.label"),
                format!("{root}.syncErr"),
                format!("{root}.detErr"),
            ],
            "root={root}: document-order error mismatch: {:?}",
            resp.errors
        );

        // Case B: Phase 1 non-null bubble (`syncFail`) + 2 detached fields
        // (`det1`, `det2`) + default field (`id`): exercises `ManyWithDetached`
        // with incoming 2nd detached field boxed AND `ResultSlot::Discarded`.
        let q = format!("{{ {root} {{ id det1 syncFail det2 }} }}");
        let resp = execute(&schema, ExecutionRequest::new(q)).await;
        assert_eq!(
            resp.data,
            Some(Value::object([(root, Value::Null)])),
            "root={root}: expected null bubble"
        );
        assert_eq!(resp.errors.len(), 1, "root={root}: {:?}", resp.errors);
        assert_eq!(resp.errors[0].message, "custom-phase1-bubble");

        // Case C: Active object with default fields + 2 detached + sync custom
        // (`ManyWithDetached` with detached in middle of custom fields).
        let q = format!("{{ {root} {{ id syncErr det1 tag det2 }} }}");
        let resp = execute(&schema, ExecutionRequest::new(q)).await;
        assert_eq!(resp.errors.len(), 1, "root={root}: {:?}", resp.errors);
        let obj = resp
            .data
            .as_ref()
            .and_then(Value::as_object)
            .and_then(|o| o.get(root))
            .and_then(Value::as_object)
            .expect("object present");
        assert_eq!(obj.get("det1"), Some(&Value::from("D1")));
        assert_eq!(obj.get("det2"), Some(&Value::from("D2")));
        assert_eq!(obj.get("syncErr"), Some(&Value::Null));
    }

    // Case D: List items mixing pre-bubbled detached item 0 and active detached item 1.
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ items { id label det1 } }"),
    )
    .await;
    assert_eq!(resp.errors.len(), 1, "{:?}", resp.errors);
    assert_eq!(
        resp.to_json_string(),
        r#"{"errors":[{"message":"Cannot return null for non-nullable field Item.label.","locations":[{"line":1,"column":14}],"path":["items",0,"label"]}],"data":{"items":[null,{"id":"i1","label":"ok1","det1":"D1"}]}}"#
    );
}

/// OFS-1 regression (`spec/ObjectFieldStaging.tla`, `NoPhase2WorkWhenCancelled`):
/// When cooperative cancellation latches during Phase 1's last custom field on
/// an owned `Value::Object`, uniquely-owned `SharedSlice`, or `Value::Typed`
/// parent, Phase 2 MUST abort immediately without executing remaining default
/// fields (verified via a counting custom scalar coercer).
#[tokio::test]
async fn ofs1_hybrid_phase2_aborts_immediately_on_cooperative_cancellation() {
    for root in ["ownedObj", "uniqueTyped"] {
        let phase2_scalar_calls = Arc::new(AtomicUsize::new(0));
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                scalar Tracked
                type Query {
                    ownedObj: Item
                    uniqueTyped: Item
                }
                type Item {
                    customTrigger: String!
                    tag: Tracked!
                }
                ",
            )
            .scalar_coercer(
                "Tracked",
                CountingScalar {
                    calls: Arc::clone(&phase2_scalar_calls),
                },
            )
            .sync_resolver("Query", "ownedObj", |_| {
                Ok(Value::object([("tag", Value::from("t"))]))
            })
            .sync_resolver("Query", "uniqueTyped", |_| {
                Ok(Value::Typed(Arc::new(TypedItem {
                    id: "1".to_owned(),
                    label: Some("ok".to_owned()),
                    tag: "t".to_owned(),
                })))
            })
            .sync_resolver("Item", "customTrigger", |ctx| {
                // Cross the deadline synchronously so Phase 1 finishes and
                // hands off to Phase 2 with `is_cancelled() == true`.
                crate::common::sleep_past_deadline(ctx.deadline());
                assert!(ctx.is_cancelled());
                Err(FieldError::new("phase1-before-cancel-handoff"))
            })
            .build()
            .expect("valid schema");

        let resp = execute(
            &schema,
            ExecutionRequest::new(format!("{{ {root} {{ customTrigger tag }} }}"))
                .timeout(Some(Duration::from_millis(100))),
        )
        .await;

        assert!(
            is_timeout_response(&resp),
            "root={root}: expected timeout response, got {resp:?}"
        );
        assert_eq!(
            phase2_scalar_calls.load(Ordering::SeqCst),
            0,
            "root={root}: Phase 2 must NOT run default field scalar coercer after cooperative cancellation"
        );
    }
}

/// Scalar whose first `serialize` call outlives the request deadline.
struct DeadlineCrossingScalar {
    calls: Arc<AtomicUsize>,
}

impl ScalarCoercer for DeadlineCrossingScalar {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(150));
        Ok(value.clone())
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        Ok(value.clone())
    }
}

/// OFS-1: a deadline that passes in the middle of Phase 2 stops the next field
/// that would run user code, even though the built-in leaf and staged custom
/// field in between skip the check.
#[tokio::test]
async fn ofs1_hybrid_phase2_stops_user_code_when_deadline_passes_mid_phase2() {
    for root in ["ownedObj", "uniqueTyped"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let item = || TypedItem {
            id: "1".to_owned(),
            label: Some("ok".to_owned()),
            tag: "t".to_owned(),
        };
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                scalar Slow
                type Query { ownedObj: Item uniqueTyped: Item }
                type Item { id: Slow! label: String! custom: String! tag: Slow! }
                ",
            )
            .scalar_coercer(
                "Slow",
                DeadlineCrossingScalar {
                    calls: Arc::clone(&calls),
                },
            )
            .sync_resolver("Query", "ownedObj", move |_| {
                Ok(Value::Object(item().to_value_object()))
            })
            .sync_resolver("Query", "uniqueTyped", move |_| {
                Ok(Value::Typed(Arc::new(item())))
            })
            .sync_resolver("Item", "custom", |_| Ok(Value::from("c")))
            .build()
            .expect("valid schema");

        let resp = execute(
            &schema,
            ExecutionRequest::new(format!("{{ {root} {{ id label custom tag }} }}"))
                .timeout(Some(Duration::from_millis(100))),
        )
        .await;
        assert!(is_timeout_response(&resp), "root={root}: {resp:?}");
        assert!(
            calls.load(Ordering::SeqCst) <= 1,
            "root={root}: `tag` must not be coerced after the deadline passed during `id`"
        );
    }
}

/// Counts `on_field_start` / `on_field_end` calls for the field `late`.
#[derive(Default)]
struct LateFieldHooks {
    starts: AtomicUsize,
    ends: AtomicUsize,
}

impl Instrumentation for LateFieldHooks {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_start(&self, ctx: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        if ctx.response_name == "late" {
            self.starts.fetch_add(1, Ordering::SeqCst);
        }
        None
    }

    fn on_field_end(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
        _state: Option<Box<dyn Any + Send>>,
        _result: Result<&Value, &GraphQLError>,
    ) {
        if ctx.response_name == "late" {
            self.ends.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Detached resolver whose future settles only after cooperative cancellation
/// latched, all within one poll, so the executor always observes its result with
/// `is_cancelled() == true`.
struct SettlesAfterCancelResolver;

impl FieldResolver for SettlesAfterCancelResolver {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        self.resolve_detached_borrowed(ctx)
            .expect("always detaches")
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let cancel = ctx.cancellation().expect("request has a timeout").clone();
        Some(ResolveFuture::pending(async move {
            crate::common::sleep_past_deadline(cancel.deadline());
            assert!(cancel.is_cancelled());
            Ok(Value::from("late").into())
        }))
    }
}

/// A detached resolver that settles after cancellation latched still pairs its
/// `on_field_start` with `on_field_end` on every detached continuation: one
/// pending field, several pending fields, and first / last / only serial
/// mutation fields.
#[tokio::test]
async fn detached_field_settling_after_cancellation_still_runs_on_field_end() {
    let quick = || DetachedAsyncResolver {
        delay_yields: 1,
        value_fn: Arc::new(|_| Ok(Value::from("quick"))),
        calls: None,
    };
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { late: String quick: String ok: String }
            type Mutation { late: String quick: String }
            ",
        )
        .resolver_impl("Query", "late", SettlesAfterCancelResolver)
        .resolver_impl("Query", "quick", quick())
        .sync_resolver("Query", "ok", |_| Ok(Value::from("ok")))
        .resolver_impl("Mutation", "late", SettlesAfterCancelResolver)
        .resolver_impl("Mutation", "quick", quick())
        .build()
        .expect("valid schema");

    for query in [
        "{ ok late }",
        "{ late quick }",
        "mutation { late }",
        "mutation { late quick }",
        "mutation { quick late }",
    ] {
        let hooks = Arc::new(LateFieldHooks::default());
        let resp = execute(
            &schema,
            ExecutionRequest::new(query)
                .instrumentation(Arc::clone(&hooks) as Arc<dyn Instrumentation>)
                .timeout(Some(Duration::from_millis(100))),
        )
        .await;
        assert!(is_timeout_response(&resp), "{query}: {resp:?}");
        assert_eq!(hooks.starts.load(Ordering::SeqCst), 1, "{query}: started");
        assert_eq!(
            hooks.ends.load(Ordering::SeqCst),
            1,
            "{query}: on_field_end must run for the settled resolver"
        );
    }
}

/// Each ordered selection of up to four fields drives a distinct
/// `HybridCustomQueue` / `PendingObjectFields` push and take sequence (compact,
/// detached, and boxed entries, with default fields in between). Every single
/// and pair ordering plus a fixed sample of longer ones must produce every
/// field once, in document order.
#[tokio::test]
async fn hybrid_selection_orders_yield_document_order_values() {
    let detached = |out: &'static str, delay_yields| DetachedAsyncResolver {
        delay_yields,
        value_fn: Arc::new(move |_| Ok(Value::from(out))),
        calls: None,
    };
    let item = || TypedItem {
        id: "id".to_owned(),
        label: None,
        tag: "tag".to_owned(),
    };
    let shared = Arc::new(item());
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ownedObj: Item uniqueTyped: Item sharedTyped: Item }
            type Item {
                id: String! tag: String!
                s1: String! s2: String! d1: String! d2: String! bx: String!
            }
            ",
        )
        .sync_resolver("Query", "ownedObj", move |_| {
            Ok(Value::Object(item().to_value_object()))
        })
        .sync_resolver("Query", "uniqueTyped", move |_| {
            Ok(Value::Typed(Arc::new(item())))
        })
        .sync_resolver("Query", "sharedTyped", move |_| {
            Ok(Value::Typed(Arc::clone(&shared) as Arc<dyn TypedObject>))
        })
        .sync_resolver("Item", "s1", |_| Ok(Value::from("s1")))
        .sync_resolver("Item", "s2", |_| Ok(Value::from("s2")))
        .resolver_impl("Item", "d1", detached("d1", 2))
        .resolver_impl("Item", "d2", detached("d2", 1))
        .resolver_impl(
            "Item",
            "bx",
            BoxedFallbackAsyncResolver {
                delay_yields: 1,
                value_fn: Arc::new(|_| Ok(Value::from("bx"))),
            },
        )
        .build()
        .expect("valid schema");

    // Representative orderings covering every `HybridCustomQueue` /
    // `PendingObjectFields` transition: all length 1..=2 selections, curated
    // 3..=4-field interleavings, plus a deterministic seeded sample of 4-field
    // orderings (instead of enumerating all 3,297 permutations).
    let fields = ["id", "tag", "s1", "s2", "d1", "d2", "bx"];
    let mut selections: Vec<Vec<&'static str>> = Vec::new();
    for &f1 in &fields {
        selections.push(vec![f1]);
        for &f2 in &fields {
            if f2 != f1 {
                selections.push(vec![f1, f2]);
            }
        }
    }
    selections.extend([
        vec!["id", "d1", "s1"],
        vec!["d1", "id", "d2"],
        vec!["bx", "d1", "s1"],
        vec!["s1", "d1", "bx", "tag"],
        vec!["d1", "d2", "s1", "bx"],
        vec!["id", "d1", "bx", "d2"],
        vec!["bx", "id", "d1", "d2"],
        vec!["s1", "s2", "d1", "d2"],
        vec!["d2", "tag", "s2", "bx"],
        vec!["id", "tag", "s1", "d1"],
    ]);
    let mut rng = 0x517C_C1B7_2722_0A95_u64;
    for _ in 0..32 {
        let mut pick = Vec::with_capacity(4);
        while pick.len() < 4 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let f = fields[usize::try_from(rng % 7).unwrap()];
            if !pick.contains(&f) {
                pick.push(f);
            }
        }
        selections.push(pick);
    }

    for root in ["ownedObj", "uniqueTyped", "sharedTyped"] {
        for fields in &selections {
            let query = format!("{{ {root} {{ {} }} }}", fields.join(" "));
            let resp = execute(&schema, ExecutionRequest::new(query.clone())).await;
            let body = fields
                .iter()
                .map(|f| format!(r#""{f}":"{f}""#))
                .collect::<Vec<_>>()
                .join(",");
            assert_eq!(
                resp.to_json_string(),
                format!(r#"{{"data":{{"{root}":{{{body}}}}}}}"#),
                "{query}"
            );
        }
    }
}

/// Scalar coercer that counts both `serialize` and `parse_value`/`parse_literal`
/// invocations so cancellation gating tests can prove neither output coercion
/// nor argument coercion runs after cooperative cancellation latches.
struct CountingArgAndOutputScalar {
    serialize_calls: Arc<AtomicUsize>,
    parse_calls: Arc<AtomicUsize>,
}

impl ScalarCoercer for CountingArgAndOutputScalar {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        self.serialize_calls.fetch_add(1, Ordering::SeqCst);
        Ok(value.clone())
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        self.parse_calls.fetch_add(1, Ordering::SeqCst);
        Ok(value.clone())
    }

    fn parse_literal(&self, literal: &artemis_parser::Value) -> Result<Value, FieldError> {
        self.parse_calls.fetch_add(1, Ordering::SeqCst);
        match &literal.kind {
            artemis_parser::ValueKind::String(s) => Ok(Value::String(s.value.as_str().to_owned())),
            _ => Err(FieldError::new("expected string")),
        }
    }
}

/// Instrumentation that counts `on_field_start` calls for a target field name.
struct FieldStartCounter {
    target: &'static str,
    starts: Arc<AtomicUsize>,
}

impl Instrumentation for FieldStartCounter {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_start(&self, ctx: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        if ctx.response_name == self.target {
            self.starts.fetch_add(1, Ordering::SeqCst);
        }
        None
    }
}

/// Verifies `borrowed_checks_cancellation` and
/// `hybrid_borrowed_checks_cancellation` across:
/// - `execute_compiled_fields_borrowed` (parallel `BorrowedOnly` and serial `Mutation`)
/// - `execute_compiled_fields_borrowed_parallel_raw` (borrowed list with duplicate field)
/// - `execute_compiled_fields_hybrid_borrowed_raw` (borrowed/shared object with custom + default)
/// covering index-0 cancellation, custom resolvers, custom scalars, nested
/// non-leaf fields, argumented default fields, and active field hooks even when
/// built-in leaves and `__typename` sit in between.
#[tokio::test]
#[expect(clippy::too_many_lines)]
async fn borrowed_and_hybrid_borrowed_cancellation_gating_stops_user_code_and_nested_fields() {
    let custom_calls = Arc::new(AtomicUsize::new(0));
    let nested_calls = Arc::new(AtomicUsize::new(0));
    let serialize_calls = Arc::new(AtomicUsize::new(0));
    let parse_calls = Arc::new(AtomicUsize::new(0));

    let custom_calls_ref = Arc::clone(&custom_calls);
    let custom_calls_mut = Arc::clone(&custom_calls);
    let nested_calls_ref = Arc::clone(&nested_calls);

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            scalar Tracked
            type Query {
                borrowedObj: Item
                borrowedList: [Item!]!
                preCancelledChild: Outer
            }
            type Mutation {
                trigger: String!
                id: String!
                afterCustom: String!
            }
            type Outer {
                trigger: String!
                item: Item
            }
            type Item {
                trigger: String!
                id: String!
                label: String!
                afterCustom: String!
                afterScalar: Tracked!
                child: Child
                withArg(x: Tracked): String!
            }
            type Child {
                nestedCustom: String!
            }
            ",
        )
        .scalar_coercer(
            "Tracked",
            CountingArgAndOutputScalar {
                serialize_calls: Arc::clone(&serialize_calls),
                parse_calls: Arc::clone(&parse_calls),
            },
        )
        .sync_resolver("Outer", "trigger", |ctx| {
            while !ctx.is_cancelled() {
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(Value::from("triggered"))
        })
        .sync_resolver("Item", "trigger", |ctx| {
            while !ctx.is_cancelled() {
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(Value::from("triggered"))
        })
        .sync_resolver("Item", "afterCustom", move |_| {
            custom_calls_ref.fetch_add(1, Ordering::SeqCst);
            Ok(Value::from("custom"))
        })
        .sync_resolver("Child", "nestedCustom", move |_| {
            nested_calls_ref.fetch_add(1, Ordering::SeqCst);
            Ok(Value::from("nested"))
        })
        .sync_resolver("Mutation", "trigger", |ctx| {
            while !ctx.is_cancelled() {
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(Value::from("m-triggered"))
        })
        .sync_resolver("Mutation", "afterCustom", move |_| {
            custom_calls_mut.fetch_add(1, Ordering::SeqCst);
            Ok(Value::from("m-custom"))
        })
        .build()
        .expect("valid schema");

    let item_val = || {
        Value::object([
            ("id", Value::from("i1")),
            ("label", Value::from("l1")),
            ("afterScalar", Value::from("s1")),
            ("withArg", Value::from("w1")),
            ("child", Value::object([("nestedCustom", Value::from("n"))])),
        ])
    };
    let root_val = Value::object([
        ("borrowedObj", item_val()),
        ("borrowedList", Value::List(vec![item_val()])),
        ("preCancelledChild", Value::object([("item", item_val())])),
        ("id", Value::from("m-id")),
    ]);

    let reset = || {
        custom_calls.store(0, Ordering::SeqCst);
        nested_calls.store(0, Ordering::SeqCst);
        serialize_calls.store(0, Ordering::SeqCst);
        parse_calls.store(0, Ordering::SeqCst);
    };

    // 1. Index-0 cancellation on entry to child object whose index-0 field is a
    //    built-in leaf (`id`), across borrowed-only (`id dup: id`) and hybrid-borrowed.
    for query in [
        "{ preCancelledChild { trigger item { id label afterCustom } } }",
        "{ preCancelledChild { trigger item { id dup: id label afterCustom } } }",
    ] {
        reset();
        let mut req = ExecutionRequest::new(query)
            .validate(false)
            .timeout(Some(Duration::from_millis(20)));
        req.root_value = root_val.clone();
        let resp = execute(&schema, req).await;
        assert!(is_timeout_response(&resp), "{query}: {resp:?}");
        assert_eq!(custom_calls.load(Ordering::SeqCst), 0, "{query}");
    }

    // 2. Mid-object cancellation across built-in leaves + `__typename`:
    //    a) `execute_compiled_fields_hybrid_borrowed_raw` (borrowedObj, borrowedList)
    //    b) `execute_compiled_fields_borrowed` parallel (duplicate alias forces BorrowedOnly)
    //    c) `execute_compiled_fields_borrowed_parallel_raw` (borrowedList with duplicate alias)
    //    d) `execute_compiled_fields_borrowed` serial (mutation)
    let mid_object_queries = [
        // hybrid_borrowed_raw (single object + borrowed list)
        "{ borrowedObj { trigger id __typename label afterCustom } }",
        "{ borrowedObj { trigger id __typename afterScalar } }",
        "{ borrowedObj { trigger id __typename child { nestedCustom } } }",
        "{ borrowedList { trigger id __typename afterCustom afterScalar child { nestedCustom } } }",
        // borrowed parallel (duplicate alias `dup: id` forces OwnedParentMode::BorrowedOnly)
        "{ borrowedObj { trigger id dup: id __typename afterCustom } }",
        "{ borrowedObj { trigger id dup: id __typename afterScalar } }",
        "{ borrowedObj { trigger id dup: id __typename child { nestedCustom } } }",
        "{ borrowedObj { trigger id __typename withArg(x: \"v\") } }",
        // borrowed_parallel_raw (borrowed list + BorrowedOnly + custom)
        "{ borrowedList { trigger id dup: id __typename afterCustom afterScalar child { nestedCustom } } }",
        // serial mutation (built-in leaf `id` sits between `trigger` and `afterCustom`)
        "mutation { trigger id afterCustom }",
    ];

    for query in mid_object_queries {
        reset();
        let mut req = ExecutionRequest::new(query)
            .validate(false)
            .timeout(Some(Duration::from_millis(20)));
        req.root_value = root_val.clone();
        let resp = execute(&schema, req).await;
        assert!(is_timeout_response(&resp), "{query}: {resp:?}");
        assert_eq!(
            custom_calls.load(Ordering::SeqCst),
            0,
            "{query}: custom resolver must not run after cancellation"
        );
        assert_eq!(
            nested_calls.load(Ordering::SeqCst),
            0,
            "{query}: nested selection must not run after cancellation"
        );
        assert_eq!(
            serialize_calls.load(Ordering::SeqCst),
            0,
            "{query}: custom scalar serialize must not run after cancellation"
        );
        assert_eq!(
            parse_calls.load(Ordering::SeqCst),
            0,
            "{query}: custom scalar arg coercion must not run after cancellation"
        );
    }

    // 3. Field instrumentation hooks active: even a built-in leaf (`label`) after
    //    `trigger` must observe cancellation before running `on_field_start`.
    let label_starts = Arc::new(AtomicUsize::new(0));
    let mut req = ExecutionRequest::new("{ borrowedObj { trigger label } }")
        .validate(false)
        .timeout(Some(Duration::from_millis(20)))
        .instrumentation(Arc::new(FieldStartCounter {
            target: "label",
            starts: Arc::clone(&label_starts),
        }) as Arc<dyn Instrumentation>);
    req.root_value = root_val.clone();
    let resp = execute(&schema, req).await;
    assert!(is_timeout_response(&resp), "{resp:?}");
    assert_eq!(
        label_starts.load(Ordering::SeqCst),
        0,
        "built-in leaf must not invoke on_field_start after cancellation"
    );
}

/// Exercises `HybridCustomQueue` across 1, 2, 3 (inline) and 4, 5 (heap-spilled)
/// custom fields, plus mixed detached + spilled compact fields in both orders
/// (`detached` before spill and `detached` after spill), verifying exact
/// document-order values and error ordering across owned, typed, and shared parents.
#[tokio::test]
#[expect(clippy::too_many_lines)]
async fn hybrid_multi_custom_fields_inline_and_heap_spill_order_and_errors() {
    let item = || TypedItem {
        id: "id".to_owned(),
        label: Some("lbl".to_owned()),
        tag: "tag".to_owned(),
    };
    let shared_typed = Arc::new(item());
    let detached = |val: &'static str| DetachedAsyncResolver {
        delay_yields: 1,
        value_fn: Arc::new(move |_| Ok(Value::from(val))),
        calls: None,
    };

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                ownedObj: Item
                uniqueTyped: Item
                sharedTyped: Item
            }
            type Item {
                id: String!
                label: String!
                tag: String!
                c1: String
                c2: String
                c3: String
                c4: String
                c5: String
                det: String
                err1: String
                err4: String
            }
            ",
        )
        .sync_resolver("Query", "ownedObj", move |_| {
            Ok(Value::Object(item().to_value_object()))
        })
        .sync_resolver("Query", "uniqueTyped", move |_| {
            Ok(Value::Typed(Arc::new(item())))
        })
        .sync_resolver("Query", "sharedTyped", move |_| {
            Ok(Value::Typed(
                Arc::clone(&shared_typed) as Arc<dyn TypedObject>
            ))
        })
        .sync_resolver("Item", "c1", |_| Ok(Value::from("v1")))
        .sync_resolver("Item", "c2", |_| Ok(Value::from("v2")))
        .sync_resolver("Item", "c3", |_| Ok(Value::from("v3")))
        .sync_resolver("Item", "c4", |_| Ok(Value::from("v4")))
        .sync_resolver("Item", "c5", |_| Ok(Value::from("v5")))
        .resolver_impl("Item", "det", detached("vd"))
        .sync_resolver("Item", "err1", |_| Err(FieldError::new("e1")))
        .sync_resolver("Item", "err4", |_| Err(FieldError::new("e4")))
        .build()
        .expect("valid schema");

    for root in ["ownedObj", "uniqueTyped", "sharedTyped"] {
        // 3 custom fields (inline CompactEntries)
        let r = execute(
            &schema,
            ExecutionRequest::new(format!("{{ {root} {{ id c1 label c2 tag c3 }} }}")),
        )
        .await;
        assert!(r.errors.is_empty(), "root={root}: {:?}", r.errors);
        assert_eq!(
            r.to_json_string(),
            format!(
                r#"{{"data":{{"{root}":{{"id":"id","c1":"v1","label":"lbl","c2":"v2","tag":"tag","c3":"v3"}}}}}}"#
            )
        );

        // 5 custom fields (spills CompactEntries::Inline -> Heap)
        let r = execute(
            &schema,
            ExecutionRequest::new(format!("{{ {root} {{ id c1 c2 label c3 c4 tag c5 }} }}")),
        )
        .await;
        assert!(r.errors.is_empty(), "root={root}: {:?}", r.errors);
        assert_eq!(
            r.to_json_string(),
            format!(
                r#"{{"data":{{"{root}":{{"id":"id","c1":"v1","c2":"v2","label":"lbl","c3":"v3","c4":"v4","tag":"tag","c5":"v5"}}}}}}"#
            )
        );

        // 4 compact custom fields (spill) THEN detached (`ManyFutures(Heap) -> ManyWithDetached`)
        let r = execute(
            &schema,
            ExecutionRequest::new(format!("{{ {root} {{ id c1 c2 c3 c4 det tag }} }}")),
        )
        .await;
        assert!(r.errors.is_empty(), "root={root}: {:?}", r.errors);
        assert_eq!(
            r.to_json_string(),
            format!(
                r#"{{"data":{{"{root}":{{"id":"id","c1":"v1","c2":"v2","c3":"v3","c4":"v4","det":"vd","tag":"tag"}}}}}}"#
            )
        );

        // Detached FIRST, then 4 compact custom fields (`OneDetached -> ManyWithDetached`)
        let r = execute(
            &schema,
            ExecutionRequest::new(format!("{{ {root} {{ det id c1 c2 c3 c4 tag }} }}")),
        )
        .await;
        assert!(r.errors.is_empty(), "root={root}: {:?}", r.errors);
        assert_eq!(
            r.to_json_string(),
            format!(
                r#"{{"data":{{"{root}":{{"det":"vd","id":"id","c1":"v1","c2":"v2","c3":"v3","c4":"v4","tag":"tag"}}}}}}"#
            )
        );

        // Document-order error preservation across heap-spilled custom fields
        let r = execute(
            &schema,
            ExecutionRequest::new(format!("{{ {root} {{ id err1 c1 c2 c3 err4 tag }} }}")),
        )
        .await;
        let msgs: Vec<&str> = r.errors.iter().map(|e| e.message.as_str()).collect();
        assert_eq!(msgs, vec!["e1", "e4"], "root={root}: {:?}", r.errors);
    }
}

/// Detached fields of deep list items complete through one path buffer reused
/// across siblings (parent path beyond the inline `SavedPath` capacity). Every
/// error raised below them must still carry its own item index and aliased
/// response name.
#[tokio::test]
async fn deep_list_detached_fields_report_exact_error_paths() {
    let detached_child = || DetachedAsyncResolver {
        delay_yields: 1,
        value_fn: Arc::new(|_| Ok(Value::Object(OrderedMap::new()))),
        calls: None,
    };
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { outer: Outer }
            type Outer { items: [Item] }
            type Item { id: Int child: Child }
            type Child { fail: String nested: Child }
            ",
        )
        .sync_resolver("Query", "outer", |_| {
            let items = (0..3)
                .map(|i| {
                    let mut m = OrderedMap::new();
                    m.insert("id".to_owned(), Value::Int(i));
                    Value::Object(m)
                })
                .collect::<Vec<_>>();
            let mut outer = OrderedMap::new();
            outer.insert("items".to_owned(), Value::from(items));
            Ok(Value::Object(outer))
        })
        .resolver_impl("Item", "child", detached_child())
        .sync_resolver("Child", "nested", |_| Ok(Value::Object(OrderedMap::new())))
        .sync_resolver("Child", "fail", |_| Err(FieldError::new("boom")))
        .build()
        .expect("valid schema");

    let resp = execute(
        &schema,
        ExecutionRequest::new(
            "{ outer { items { id kid: child { fail nested { bad: fail } } } } }",
        ),
    )
    .await;

    let field = |name: &str| PathSegment::Field(name.to_owned());
    let mut expected = Vec::new();
    for i in 0..3 {
        let kid = [
            field("outer"),
            field("items"),
            PathSegment::Index(i),
            field("kid"),
        ];
        expected.push([&kid[..], &[field("fail")]].concat());
        expected.push([&kid[..], &[field("nested"), field("bad")]].concat());
    }
    assert_eq!(resp.errors.len(), expected.len(), "{:?}", resp.errors);
    for path in &expected {
        assert_eq!(
            resp.errors.iter().filter(|e| e.path == *path).count(),
            1,
            "missing {path:?} in {:?}",
            resp.errors
        );
    }
}
