//! Regression tests for the field-wrapper onion chain (`NextField::resolve`,
//! `DeferredFieldEnds`) and wrapped object/list cooperative cancellation &
//! sync-to-async tail (`spec/WrappedField.tla`, `spec/asis/WrappedFieldAsIs.tla`).

use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use artemis_core::{
    ExecutionRequest, FieldInstrumentationContext, FieldWrapContext, FieldWrapper, GraphQLError,
    Instrumentation, InstrumentationPhases, NextField, OrderedMap, ResolveFuture, ResolvedValue,
    SchemaBuilder, Value, execute, is_timeout_response,
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

struct LifecycleRecorder {
    label: &'static str,
    events: Arc<Mutex<Vec<String>>>,
}

impl LifecycleRecorder {
    fn arc(label: &'static str, events: &Arc<Mutex<Vec<String>>>) -> Arc<dyn Instrumentation> {
        Arc::new(Self {
            label,
            events: Arc::clone(events),
        })
    }
}

impl Instrumentation for LifecycleRecorder {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_start(&self, ctx: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:start:{}", self.label, ctx.response_name));
        Some(Box::new(self.label))
    }

    fn on_field_end(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
        state: Option<Box<dyn Any + Send>>,
        result: Result<&Value, &GraphQLError>,
    ) {
        let tag = *state
            .and_then(|s| s.downcast::<&'static str>().ok())
            .expect("matching start state");
        assert_eq!(tag, self.label);
        let status = if result.is_ok() { "ok" } else { "err" };
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:end:{}:{status}", self.label, ctx.response_name));
    }
}

#[derive(Clone, Copy)]
enum DropUnpolledMode {
    SyncDropResolve,
    AsyncDropResolve,
    SyncDropResolveWithParent,
}

struct DropUnpolledWrapper {
    mode: DropUnpolledMode,
}

impl FieldWrapper for DropUnpolledWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        match self.mode {
            DropUnpolledMode::SyncDropResolve => {
                let fut = next.resolve(ctx);
                drop(fut);
                ResolveFuture::ready_value(Ok(Value::from("fallback")))
            }
            DropUnpolledMode::AsyncDropResolve => {
                let fut = next.resolve(ctx);
                ResolveFuture::Pending(Box::pin(async move {
                    tokio::task::yield_now().await;
                    drop(fut);
                    Ok(ResolvedValue::new(Value::from("fallback")))
                }))
            }
            DropUnpolledMode::SyncDropResolveWithParent => {
                let fut = next.resolve_with_parent(ctx, Value::Null);
                drop(fut);
                ResolveFuture::ready_value(Ok(Value::from("fallback")))
            }
        }
    }
}

impl Instrumentation for DropUnpolledWrapper {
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

// ---------------------------------------------------------------------------
// WF-1: Unpolled NextField::resolve future must not leak inner on_field_start
// ---------------------------------------------------------------------------

/// Trace (`asis/WrappedFieldAsIs.tla`, `NoUnpolledInnerStartLeak`):
/// `OuterObs::on_field_start` -> `OuterWrap` calls `next.resolve(ctx)` (async
/// inner resolver) -> drops returned `ResolveFuture::Pending` without polling
/// -> returns fallback -> `OuterObs::on_field_end` runs while
/// `InnerObs::on_field_start` ran without any matching `InnerObs::on_field_end`.
#[tokio::test]
async fn wf1_next_field_resolve_dropped_unpolled_does_not_leak_inner_on_field_start() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { x: String! }")
        .async_resolver("Query", "x", |_| async {
            tokio::task::yield_now().await;
            Ok(Value::from("resolved"))
        })
        .build()
        .expect("valid schema");

    for mode in [
        DropUnpolledMode::SyncDropResolve,
        DropUnpolledMode::AsyncDropResolve,
        DropUnpolledMode::SyncDropResolveWithParent,
    ] {
        let events = Arc::new(Mutex::new(Vec::new()));
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ x }")
                .instrumentation(LifecycleRecorder::arc("outer", &events))
                .instrumentation(Arc::new(DropUnpolledWrapper { mode }))
                .instrumentation(LifecycleRecorder::arc("inner", &events)),
        )
        .await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            resp.data,
            Some(Value::object([("x", Value::from("fallback"))]))
        );

        let recorded = events.lock().unwrap().clone();
        assert_eq!(
            recorded,
            vec!["outer:start:x", "outer:end:x:ok"],
            "unpolled NextField future must not leak inner on_field_start: {recorded:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// WF-2 / WF-3: Cooperative cancellation in wrapped list sync & async-tail loops
// ---------------------------------------------------------------------------

struct CountingPassThroughWrapper {
    wrap_calls: Arc<AtomicUsize>,
    start_calls: Arc<AtomicUsize>,
    expire_on_call: Option<usize>,
}

impl FieldWrapper for CountingPassThroughWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let call = self.wrap_calls.fetch_add(1, Ordering::SeqCst);
        if self.expire_on_call == Some(call) {
            while !ctx.resolve.is_cancelled() {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        next.resolve(ctx)
    }
}

impl Instrumentation for CountingPassThroughWrapper {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_start(
        &self,
        _ctx: &FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn Any + Send>> {
        self.start_calls.fetch_add(1, Ordering::SeqCst);
        None
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

/// Trace (`asis/WrappedFieldAsIs.tla`, `NoWrappedListSyncWorkWhenCancelled`):
/// `execute_list_objects_wrapped` does not check `ctx.is_cancelled()` in its
/// item/field loops; after the timeout expires on item 0 field 0, it keeps
/// invoking `FieldWrapper::wrap_field`, `on_field_start`, and resolvers for
/// every remaining field and item in the list.
#[tokio::test]
async fn wf2_wrapped_list_sync_loop_stops_on_cooperative_cancellation() {
    let resolver_calls = Arc::new(AtomicUsize::new(0));
    let r_calls = Arc::clone(&resolver_calls);

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Item { a: String! b: String! }
            type Query { items: [Item!]! }
            ",
        )
        .sync_resolver("Query", "items", |_| {
            let items: Vec<Value> = (0..5)
                .map(|i| {
                    Value::object([
                        ("a", Value::from(format!("a{i}"))),
                        ("b", Value::from(format!("b{i}"))),
                    ])
                })
                .collect();
            Ok(Value::List(items))
        })
        .sync_resolver("Item", "a", move |ctx| {
            r_calls.fetch_add(1, Ordering::SeqCst);
            Ok(ctx
                .parent
                .as_object()
                .and_then(|o| o.get("a"))
                .cloned()
                .unwrap_or(Value::Null))
        })
        .build()
        .expect("valid schema");

    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let start_calls = Arc::new(AtomicUsize::new(0));
    // Call 0 is `Query.items`; call 1 is `items[0].a` inside `execute_list_objects_wrapped`.
    let wrapper = Arc::new(CountingPassThroughWrapper {
        wrap_calls: Arc::clone(&wrap_calls),
        start_calls: Arc::clone(&start_calls),
        expire_on_call: Some(1),
    });

    let resp = execute(
        &schema,
        ExecutionRequest::new("{ items { a b } }")
            .instrumentation(wrapper)
            .timeout(Some(Duration::from_millis(80))),
    )
    .await;

    assert!(is_timeout_response(&resp), "expected timeout: {resp:?}");
    // Query.items (1) + items[0].a (1) = 2; items[0].b and items[1..5] must NOT run!
    assert_eq!(
        wrap_calls.load(Ordering::SeqCst),
        2,
        "execute_list_objects_wrapped must stop invoking FieldWrapper after cancellation"
    );
    assert_eq!(
        start_calls.load(Ordering::SeqCst),
        2,
        "execute_list_objects_wrapped must stop invoking on_field_start after cancellation"
    );
    assert_eq!(
        resolver_calls.load(Ordering::SeqCst),
        1,
        "execute_list_objects_wrapped must stop invoking resolvers after cancellation"
    );
}

/// Trace (`asis/WrappedFieldAsIs.tla`, `NoWrappedListTailWorkWhenCancelled`):
/// `items[0].a` returns `ResolveFuture::Pending`, switching
/// `execute_list_objects_wrapped` into `finish_wrapped_list_async_tail`.
/// `items[0].b` (sync) expires the timeout; remaining items 1..5 must NOT
/// invoke `FieldWrapper::wrap_field`, `on_field_start`, or resolvers.
#[tokio::test]
async fn wf3_wrapped_list_async_tail_stops_on_cooperative_cancellation() {
    let b_resolver_calls = Arc::new(AtomicUsize::new(0));
    let b_calls = Arc::clone(&b_resolver_calls);

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Item { a: String! b: String! }
            type Query { items: [Item!]! }
            ",
        )
        .sync_resolver("Query", "items", |_| {
            let items: Vec<Value> = (0..5)
                .map(|i| {
                    Value::object([
                        ("a", Value::from(format!("a{i}"))),
                        ("b", Value::from(format!("b{i}"))),
                    ])
                })
                .collect();
            Ok(Value::List(items))
        })
        .async_resolver("Item", "a", |_| async {
            tokio::task::yield_now().await;
            Ok(Value::from("async-a"))
        })
        .sync_resolver("Item", "b", move |ctx| {
            let n = b_calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                while !ctx.is_cancelled() {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            Ok(Value::from("sync-b"))
        })
        .build()
        .expect("valid schema");

    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let start_calls = Arc::new(AtomicUsize::new(0));
    let wrapper = Arc::new(CountingPassThroughWrapper {
        wrap_calls: Arc::clone(&wrap_calls),
        start_calls: Arc::clone(&start_calls),
        expire_on_call: None,
    });

    let resp = execute(
        &schema,
        ExecutionRequest::new("{ items { a b } }")
            .instrumentation(wrapper)
            .timeout(Some(Duration::from_millis(80))),
    )
    .await;

    assert!(is_timeout_response(&resp), "expected timeout: {resp:?}");
    // Query.items (1) + items[0].a (1, enters AsyncTail) + items[0].b (1, expires timeout) = 3.
    // items[1..5] must NOT run!
    assert_eq!(
        wrap_calls.load(Ordering::SeqCst),
        3,
        "finish_wrapped_list_async_tail must stop invoking FieldWrapper after cancellation"
    );
    assert_eq!(
        start_calls.load(Ordering::SeqCst),
        3,
        "finish_wrapped_list_async_tail must stop invoking on_field_start after cancellation"
    );
    assert_eq!(
        b_resolver_calls.load(Ordering::SeqCst),
        1,
        "finish_wrapped_list_async_tail must stop invoking resolvers after cancellation"
    );
}

// ---------------------------------------------------------------------------
// WF-4a / WF-4b: execute_field_wrapped & complete_abstract_list_step cancellation
// ---------------------------------------------------------------------------

struct BoxValOnlyWrapper {
    wrap_calls: Arc<AtomicUsize>,
}

impl FieldWrapper for BoxValOnlyWrapper {
    fn wraps_field(
        &self,
        parent_type: &artemis_core::ObjectType,
        _field_def: &artemis_core::FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        parent_type.name == "Box"
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        self.wrap_calls.fetch_add(1, Ordering::SeqCst);
        next.resolve(ctx)
    }
}

impl Instrumentation for BoxValOnlyWrapper {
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

struct CountingItemTypeResolver(Arc<AtomicUsize>);

impl artemis_core::TypeResolver for CountingItemTypeResolver {
    fn resolve_type(
        &self,
        _value: &Value,
        _abstract_type: &str,
        _data: &artemis_core::RequestData,
    ) -> Option<String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Some("Item".to_owned())
    }
}

/// Trace (`asis/WrappedFieldAsIs.tla`, `NoWrappedSingleWorkWhenCancelled`):
/// Two sibling objects each select a single wrapped field (`collected.len() == 1`),
/// queueing two `execute_field_wrapped` futures into `JoinAll`. Polling the first
/// expires the timeout synchronously; polling the second must NOT invoke
/// `on_field_start` / `FieldWrapper` / resolver.
#[tokio::test]
async fn wf4a_execute_field_wrapped_stops_on_cooperative_cancellation() {
    let val_calls = Arc::new(AtomicUsize::new(0));
    let vc = Arc::clone(&val_calls);

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Box { val: String! }
            type Query { first: Box! second: Box! }
            ",
        )
        .sync_resolver("Query", "first", |_| Ok(Value::Object(OrderedMap::new())))
        .sync_resolver("Query", "second", |_| Ok(Value::Object(OrderedMap::new())))
        .sync_resolver("Box", "val", move |ctx| {
            let n = vc.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                while !ctx.is_cancelled() {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            Ok(Value::from("ok"))
        })
        .build()
        .expect("valid schema");

    // Wrap ONLY `Box.val` (not `Query.first` / `Query.second`), so `Query`
    // stays unwrapped and `Box` has `collected.len() == 1` -> `execute_field_wrapped`.
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ first { val } second { val } }")
            .instrumentation(Arc::new(BoxValOnlyWrapper {
                wrap_calls: Arc::clone(&wrap_calls),
            }))
            .timeout(Some(Duration::from_millis(80))),
    )
    .await;

    assert!(is_timeout_response(&resp), "expected timeout: {resp:?}");
    assert_eq!(
        wrap_calls.load(Ordering::SeqCst),
        1,
        "second execute_field_wrapped future must not run after cancellation"
    );
    assert_eq!(
        val_calls.load(Ordering::SeqCst),
        1,
        "second Box.val resolver must not run after cancellation"
    );
}

/// Trace (`asis/WrappedFieldAsIs.tla`, `NoAbstractListWorkWhenCancelled`):
/// `complete_abstract_list_step` omits `ctx.is_cancelled()` in its item loop;
/// after item 0 expires the timeout, items 1..5 must NOT run `resolve_type` or
/// item resolvers.
#[tokio::test]
async fn wf4b_abstract_list_stops_on_cooperative_cancellation() {
    let type_resolve_calls = Arc::new(AtomicUsize::new(0));
    let trc = Arc::clone(&type_resolve_calls);
    let val_calls = Arc::new(AtomicUsize::new(0));
    let vc = Arc::clone(&val_calls);

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            interface Node { id: ID! }
            type Item implements Node { id: ID! val: String! }
            type Query { nodes: [Node!]! }
            ",
        )
        .type_resolver_impl("Node", CountingItemTypeResolver(trc))
        .sync_resolver("Query", "nodes", |_| {
            let items: Vec<Value> = (0..5)
                .map(|i| Value::object([("id", Value::from(format!("{i}")))]))
                .collect();
            Ok(Value::List(items))
        })
        .sync_resolver("Item", "val", move |ctx| {
            let n = vc.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                while !ctx.is_cancelled() {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            Ok(Value::from("ok"))
        })
        .build()
        .expect("valid schema");

    let resp = execute(
        &schema,
        ExecutionRequest::new("{ nodes { ... on Item { id val } } }")
            .timeout(Some(Duration::from_millis(80))),
    )
    .await;

    assert!(is_timeout_response(&resp), "expected timeout: {resp:?}");
    assert_eq!(
        type_resolve_calls.load(Ordering::SeqCst),
        1,
        "complete_abstract_list_step must stop resolving abstract members after cancellation"
    );
    assert_eq!(
        val_calls.load(Ordering::SeqCst),
        1,
        "complete_abstract_list_step must stop invoking item resolvers after cancellation"
    );
}

/// Exercises the `ValueInput::Borrowed` arm of `complete_abstract_list_step`
/// (default-resolved list field on a parent object) under cooperative cancellation.
#[tokio::test]
async fn wf4b_abstract_list_borrowed_stops_on_cooperative_cancellation() {
    let type_resolve_calls = Arc::new(AtomicUsize::new(0));
    let trc = Arc::clone(&type_resolve_calls);
    let val_calls = Arc::new(AtomicUsize::new(0));
    let vc = Arc::clone(&val_calls);

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            interface Node { id: ID! }
            type Item implements Node { id: ID! val: String! }
            type Container { nodes: [Node!]! }
            type Query { container: Container! }
            ",
        )
        .type_resolver_impl("Node", CountingItemTypeResolver(trc))
        .sync_resolver("Query", "container", |_| {
            let items: Vec<Value> = (0..5)
                .map(|i| Value::object([("id", Value::from(format!("{i}")))]))
                .collect();
            Ok(Value::object([("nodes", Value::List(items))]))
        })
        .sync_resolver("Item", "val", move |ctx| {
            let n = vc.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                while !ctx.is_cancelled() {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            Ok(Value::from("ok"))
        })
        .build()
        .expect("valid schema");

    let resp = execute(
        &schema,
        ExecutionRequest::new("{ container { nodes { ... on Item { id val } } } }")
            .timeout(Some(Duration::from_millis(80))),
    )
    .await;

    assert!(is_timeout_response(&resp), "expected timeout: {resp:?}");
    assert_eq!(
        type_resolve_calls.load(Ordering::SeqCst),
        1,
        "borrowed complete_abstract_list_step must stop resolving abstract members after cancellation"
    );
    assert_eq!(
        val_calls.load(Ordering::SeqCst),
        1,
        "borrowed complete_abstract_list_step must stop invoking item resolvers after cancellation"
    );
}

/// Verifies `NextFieldDispatch::EagerSyncLayer` (default property lookup with
/// inner observer stays `ResolveFuture::Ready` and pairs start/end immediately)
/// and `NextFieldDispatch::LazyAsyncLayer` (polled to completion preserves exact
/// onion order).
#[tokio::test]
async fn next_field_dispatch_preserves_sync_ready_fast_path_and_lazy_onion_order() {
    struct ReadyCheckWrapper {
        saw_ready: Arc<AtomicUsize>,
    }
    impl FieldWrapper for ReadyCheckWrapper {
        fn wrap_field<'a>(
            &'a self,
            ctx: FieldWrapContext<'a>,
            next: NextField<'a>,
        ) -> ResolveFuture<'a> {
            let fut = next.resolve(ctx);
            if matches!(fut, ResolveFuture::Ready(_)) {
                self.saw_ready.fetch_add(1, Ordering::SeqCst);
            }
            fut
        }
    }
    impl Instrumentation for ReadyCheckWrapper {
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

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Item { syncDefault: String! asyncCustom: String! }
            type Query { item: Item! }
            ",
        )
        .sync_resolver("Query", "item", |_| {
            Ok(Value::object([("syncDefault", Value::from("fast"))]))
        })
        .async_resolver("Item", "asyncCustom", |_| async {
            tokio::task::yield_now().await;
            Ok(Value::from("slow"))
        })
        .build()
        .expect("valid schema");

    let events = Arc::new(Mutex::new(Vec::new()));
    let saw_ready = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ item { syncDefault asyncCustom } }")
            .instrumentation(LifecycleRecorder::arc("outer", &events))
            .instrumentation(Arc::new(ReadyCheckWrapper {
                saw_ready: Arc::clone(&saw_ready),
            }))
            .instrumentation(LifecycleRecorder::arc("inner", &events)),
    )
    .await;

    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "item",
            Value::object([
                ("syncDefault", Value::from("fast")),
                ("asyncCustom", Value::from("slow")),
            ])
        )]))
    );
    // `Item.syncDefault` has `!has_custom_resolver` and no inner wrapper, so
    // `NextField::resolve` takes `EagerSyncLayer` -> `ResolveFuture::Ready`.
    assert_eq!(
        saw_ready.load(Ordering::SeqCst),
        1,
        "default field with inner observer must stay ResolveFuture::Ready"
    );

    let recorded = events.lock().unwrap().clone();
    // Verify both syncDefault and asyncCustom observed strict onion order.
    let sync_events: Vec<&str> = recorded
        .iter()
        .filter(|e| e.contains(":syncDefault"))
        .map(String::as_str)
        .collect();
    assert_eq!(
        sync_events,
        vec![
            "outer:start:syncDefault",
            "inner:start:syncDefault",
            "inner:end:syncDefault:ok",
            "outer:end:syncDefault:ok",
        ]
    );
    let async_events: Vec<&str> = recorded
        .iter()
        .filter(|e| e.contains(":asyncCustom"))
        .map(String::as_str)
        .collect();
    assert_eq!(
        async_events,
        vec![
            "outer:start:asyncCustom",
            "inner:start:asyncCustom",
            "inner:end:asyncCustom:ok",
            "outer:end:asyncCustom:ok",
        ]
    );
}

struct PathRecorder {
    end_paths: Arc<Mutex<Vec<String>>>,
}

impl Instrumentation for PathRecorder {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_end(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
        _state: Option<Box<dyn Any + Send>>,
        _result: Result<&Value, &GraphQLError>,
    ) {
        let p = ctx
            .path
            .iter()
            .map(|seg| match seg {
                artemis_core::PathSegment::Field(f) => f.clone(),
                artemis_core::PathSegment::Index(i) => i.to_string(),
            })
            .collect::<Vec<_>>()
            .join(".");
        self.end_paths.lock().unwrap().push(p);
    }
}

struct NoopWrap;

impl FieldWrapper for NoopWrap {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        next.resolve(ctx)
    }
}

impl Instrumentation for NoopWrap {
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

/// Exercises `execute_list_objects_wrapped` -> `finish_wrapped_list_async_tail`
/// with mixed `ListFieldPath::FirstSync` and `ListFieldPath::TailFlat`, plus
/// non-null bubbling producing `ResultSlot::Discarded` on a nullable-item list.
#[tokio::test]
async fn wrapped_list_async_tail_preserves_paths_and_discarded_slot_bubbling() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Item { a: String! b: String! }
            type Query { items: [Item]! }
            ",
        )
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                Value::object([("id", Value::Int(0))]),
                Value::object([("id", Value::Int(1))]),
            ]))
        })
        // Item 0: `a` bubbles null synchronously -> `b` is async with ResultSlot::Discarded
        //         and triggers `FirstSync` handoff to `finish_wrapped_list_async_tail`.
        // Item 1: `a` resolves synchronously ("ok-1"), `b` resolves async via `TailFlat`.
        .sync_resolver("Item", "a", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            if id == 0 {
                Err(artemis_core::FieldError::new("boom-item-0"))
            } else {
                Ok(Value::from("ok-1"))
            }
        })
        .async_resolver("Item", "b", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            async move {
                tokio::task::yield_now().await;
                Ok(Value::from(format!("b-{id}")))
            }
        })
        .build()
        .expect("valid schema");

    let end_paths = Arc::new(Mutex::new(Vec::new()));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ items { a b } }")
            .instrumentation(Arc::new(PathRecorder {
                end_paths: Arc::clone(&end_paths),
            }))
            .instrumentation(Arc::new(NoopWrap)),
    )
    .await;

    assert_eq!(resp.errors.len(), 1);
    assert_eq!(resp.errors[0].message, "boom-item-0");
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "items",
            Value::List(vec![
                Value::Null,
                Value::object([("a", Value::from("ok-1")), ("b", Value::from("b-1"))]),
            ])
        )]))
    );

    let mut paths = end_paths.lock().unwrap().clone();
    paths.sort();
    assert_eq!(
        paths,
        vec!["items", "items.0.a", "items.0.b", "items.1.a", "items.1.b",]
    );
}
