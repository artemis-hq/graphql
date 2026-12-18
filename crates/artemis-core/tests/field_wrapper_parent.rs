//! Integration tests for `NextField::resolve_with_parent` in `FieldWrapper`.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use artemis_core::{
    BatchDispatcher, BoxFuture, ExecutionRequest, ExecutionResponse, FieldDef, FieldError,
    FieldInstrumentationContext, FieldResolver, FieldWrapContext, FieldWrapper, GraphQLError,
    Instrumentation, InstrumentationPhases, NextField, ObjectType, ResolveContext, ResolveFuture,
    Schema, SchemaBuilder, Value, execute, execute_incremental,
};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderRegistry};

struct RegistryDispatcher(Arc<LoaderRegistry>);

impl BatchDispatcher for RegistryDispatcher {
    fn has_pending(&self) -> bool {
        self.0.has_pending()
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(self.0.dispatch_all())
    }
}

struct BlockBatchLoader {
    batch_calls: Arc<AtomicUsize>,
    total_keys: Arc<AtomicUsize>,
}

impl BatchLoader for BlockBatchLoader {
    type Key = i64;
    type Value = Value;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl std::future::Future<Output = Result<HashMap<i64, Self::Value>, Self::Error>> + Send
    {
        self.batch_calls.fetch_add(1, Ordering::SeqCst);
        self.total_keys.fetch_add(keys.len(), Ordering::SeqCst);
        let keys = keys.to_vec();
        async move {
            tokio::task::yield_now().await;
            if keys.contains(&999) {
                return Err("hydration failed for block 999".to_owned());
            }
            let out = keys
                .into_iter()
                .map(|id| {
                    (
                        id,
                        Value::object([
                            ("blockId", Value::Int(id)),
                            ("title", Value::String(format!("Hydrated #{id}"))),
                            ("subtitle", Value::String(format!("Sub #{id}"))),
                            ("secretPayload", Value::String(format!("secret-{id}"))),
                            (
                                "details",
                                Value::object([
                                    ("label", Value::String(format!("Label #{id}"))),
                                    ("extra", Value::String(format!("Extra #{id}"))),
                                ]),
                            ),
                        ]),
                    )
                })
                .collect();
            Ok(out)
        }
    }
}

struct BlockHydrationInstrumentation {
    wrap_calls: Arc<AtomicUsize>,
}

impl BlockHydrationInstrumentation {
    fn new(wrap_calls: Arc<AtomicUsize>) -> Self {
        Self { wrap_calls }
    }
}

impl FieldWrapper for BlockHydrationInstrumentation {
    fn wraps_field(
        &self,
        parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        parent_type.name == "Block" && field_def.name != "blockId" && field_def.name != "__typename"
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        self.wrap_calls.fetch_add(1, Ordering::SeqCst);
        let Some(ref_id) = ctx
            .resolve
            .parent
            .as_object()
            .and_then(|o| o.get("__ref"))
            .and_then(Value::as_i64)
        else {
            return next.resolve(ctx);
        };
        let Some(registry) = ctx.resolve.data_arc::<LoaderRegistry>() else {
            return ResolveFuture::ready_value(Err(FieldError::new(
                "missing LoaderRegistry in RequestData",
            )));
        };
        ResolveFuture::Pending(Box::pin(async move {
            let loader = registry
                .get::<BlockBatchLoader>()
                .ok_or_else(|| FieldError::new("missing BlockBatchLoader"))?;
            let hydrated = loader
                .load(ref_id)
                .await
                .map_err(FieldError::new)?
                .ok_or_else(|| FieldError::new(format!("block {ref_id} not found")))?;
            next.resolve_with_parent(ctx, hydrated).await
        }))
    }
}

impl Instrumentation for BlockHydrationInstrumentation {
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

struct InspectAndTransformWrapper {
    observed_parents: Arc<Mutex<Vec<(String, Value)>>>,
    tag: &'static str,
}

impl FieldWrapper for InspectAndTransformWrapper {
    fn wraps_field(
        &self,
        parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        parent_type.name == "Block" && field_def.name != "blockId" && field_def.name != "__typename"
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        self.observed_parents.lock().unwrap().push((
            ctx.resolve.field_def.name.clone(),
            ctx.resolve.parent.clone(),
        ));
        let tag = self.tag;
        next.resolve(ctx).map_value(move |res| {
            res.map(|val| match val {
                Value::String(s) => Value::String(format!("{s}[{tag}]")),
                other => other,
            })
        })
    }
}

impl Instrumentation for InspectAndTransformWrapper {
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

struct SecondParentReplacerWrapper {
    observed_parents: Arc<Mutex<Vec<Value>>>,
}

impl FieldWrapper for SecondParentReplacerWrapper {
    fn wraps_field(
        &self,
        parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        parent_type.name == "Block" && field_def.name != "blockId" && field_def.name != "__typename"
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let seen_parent = ctx.resolve.parent.clone();
        self.observed_parents
            .lock()
            .unwrap()
            .push(seen_parent.clone());
        ResolveFuture::Pending(Box::pin(async move {
            let mut map = seen_parent
                .as_object()
                .cloned()
                .expect("hydrated parent object");
            map.insert("title".to_owned(), Value::from("DoubleReplaced"));
            map.insert("secretPayload".to_owned(), Value::from("inner-secret"));
            next.resolve_with_parent(ctx, Value::Object(map)).await
        }))
    }
}

impl Instrumentation for SecondParentReplacerWrapper {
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

struct FieldLifecycleObserver {
    label: &'static str,
    events: Arc<Mutex<Vec<String>>>,
}

impl Instrumentation for FieldLifecycleObserver {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_start(&self, ctx: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        if ctx.parent_type.name == "Block" {
            self.events
                .lock()
                .unwrap()
                .push(format!("{}:start:{}", self.label, ctx.response_name));
        }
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
            .expect("start state preserved");
        assert_eq!(tag, self.label);
        if ctx.parent_type.name == "Block" {
            let status = match result {
                Ok(v) => format!("Ok({})", v.to_json_string()),
                Err(e) => format!("Err({})", e.message),
            };
            self.events
                .lock()
                .unwrap()
                .push(format!("{}:end:{}:{status}", self.label, ctx.response_name));
        }
    }
}

struct BorrowingAsyncSecretResolver;

impl FieldResolver for BorrowingAsyncSecretResolver {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        // Deliberately borrow `ctx.parent` across `.await` without implementing
        // `resolve_detached*` so `WrappedFieldBase::resolve_with_parent` exercises
        // its borrowing-future fallback path.
        ResolveFuture::pending_value(async move {
            tokio::task::yield_now().await;
            let secret = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("secretPayload"))
                .and_then(Value::as_str)
                .unwrap_or("missing");
            Ok(Value::String(format!("borrowed:{secret}")))
        })
    }
}

fn block_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                ping: String!
                block(id: Int!): Block!
                blocks: [Block!]!
            }
            type Block {
                blockId: Int!
                title: String!
                subtitle: String
                details: BlockDetails!
                syncComputed: String!
                asyncComputed: String!
                borrowedAsyncComputed: String!
                failAfterHydrate: String
            }
            type BlockDetails {
                label: String!
                extra: String!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "ping", |_| Ok(Value::from("pong")))
        .sync_resolver("Query", "block", |ctx| {
            let id = ctx.arg_value("id").and_then(Value::as_i64).unwrap_or(0);
            Ok(Value::object([
                ("blockId", Value::Int(id)),
                ("__ref", Value::Int(id)),
            ]))
        })
        .sync_resolver("Query", "blocks", |_| {
            Ok(Value::List(vec![
                Value::object([("blockId", Value::Int(1)), ("__ref", Value::Int(1))]),
                Value::object([("blockId", Value::Int(2)), ("__ref", Value::Int(2))]),
            ]))
        })
        .sync_resolver("Block", "syncComputed", |ctx| {
            let secret = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("secretPayload"))
                .and_then(Value::as_str)
                .unwrap_or("missing");
            Ok(Value::String(format!("sync:{secret}")))
        })
        .async_resolver("Block", "asyncComputed", |ctx| {
            let secret = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("secretPayload"))
                .and_then(Value::as_str)
                .unwrap_or("missing")
                .to_owned();
            async move {
                tokio::task::yield_now().await;
                Ok(Value::String(format!("async:{secret}")))
            }
        })
        .resolver_impl(
            "Block",
            "borrowedAsyncComputed",
            BorrowingAsyncSecretResolver,
        )
        .sync_resolver("Block", "failAfterHydrate", |ctx| {
            let secret = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("secretPayload"))
                .and_then(Value::as_str)
                .unwrap_or("missing");
            Err(FieldError::new(format!("boom:{secret}")))
        })
        .build()
        .expect("valid block schema")
}

fn make_loader_env() -> (
    Arc<LoaderRegistry>,
    Arc<RegistryDispatcher>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
) {
    let batch_calls = Arc::new(AtomicUsize::new(0));
    let total_keys = Arc::new(AtomicUsize::new(0));
    let loader = DataLoader::new(BlockBatchLoader {
        batch_calls: Arc::clone(&batch_calls),
        total_keys: Arc::clone(&total_keys),
    });
    let registry = Arc::new(LoaderRegistry::new().loader(loader));
    let dispatcher = Arc::new(RegistryDispatcher(Arc::clone(&registry)));
    (registry, dispatcher, batch_calls, total_keys)
}

#[tokio::test]
async fn resolve_with_parent_hydrates_stub_via_dataloader_for_default_property_getter() {
    let schema = block_schema();

    // 1. Single wrapped field on an object (hits `execute_field_wrapped`).
    {
        let (registry, dispatcher, batch_calls, total_keys) = make_loader_env();
        let wrap_calls = Arc::new(AtomicUsize::new(0));
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ block(id: 42) { title } }")
                .data_arc(registry)
                .dispatcher(dispatcher)
                .instrumentation(Arc::new(BlockHydrationInstrumentation::new(Arc::clone(
                    &wrap_calls,
                )))),
        )
        .await;

        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            resp.data,
            Some(Value::object([(
                "block",
                Value::object([("title", Value::from("Hydrated #42"))]),
            )]))
        );
        assert_eq!(wrap_calls.load(Ordering::SeqCst), 1);
        assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
        assert_eq!(total_keys.load(Ordering::SeqCst), 1);
    }

    // 2. Multiple fields on an object (`execute_compiled_fields_wrapped`).
    {
        let (registry, dispatcher, batch_calls, _) = make_loader_env();
        let wrap_calls = Arc::new(AtomicUsize::new(0));
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ block(id: 42) { blockId title subtitle } }")
                .data_arc(registry)
                .dispatcher(dispatcher)
                .instrumentation(Arc::new(BlockHydrationInstrumentation::new(Arc::clone(
                    &wrap_calls,
                )))),
        )
        .await;

        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            resp.data,
            Some(Value::object([(
                "block",
                Value::object([
                    ("blockId", Value::Int(42)),
                    ("title", Value::from("Hydrated #42")),
                    ("subtitle", Value::from("Sub #42")),
                ]),
            )]))
        );
        assert_eq!(wrap_calls.load(Ordering::SeqCst), 2);
        assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
    }

    // 3. List of stub blocks (`execute_list_objects_wrapped`) batched in one wave.
    {
        let (registry, dispatcher, batch_calls, total_keys) = make_loader_env();
        let wrap_calls = Arc::new(AtomicUsize::new(0));
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ blocks { blockId title subtitle } }")
                .data_arc(registry)
                .dispatcher(dispatcher)
                .instrumentation(Arc::new(BlockHydrationInstrumentation::new(Arc::clone(
                    &wrap_calls,
                )))),
        )
        .await;

        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            resp.data,
            Some(Value::object([(
                "blocks",
                Value::List(vec![
                    Value::object([
                        ("blockId", Value::Int(1)),
                        ("title", Value::from("Hydrated #1")),
                        ("subtitle", Value::from("Sub #1")),
                    ]),
                    Value::object([
                        ("blockId", Value::Int(2)),
                        ("title", Value::from("Hydrated #2")),
                        ("subtitle", Value::from("Sub #2")),
                    ]),
                ]),
            )]))
        );
        assert_eq!(wrap_calls.load(Ordering::SeqCst), 4);
        assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
        assert_eq!(total_keys.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn resolve_with_parent_hydrates_stub_for_incremental_defer_spine() {
    let schema = block_schema();
    let (registry, dispatcher, batch_calls, _) = make_loader_env();
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new(
            "{ block(id: 42) { blockId details { label ... @defer { extra } } } }",
        )
        .data_arc(registry)
        .dispatcher(dispatcher)
        .instrumentation(Arc::new(BlockHydrationInstrumentation::new(Arc::clone(
            &wrap_calls,
        )))),
    )
    .await
    .expect("incremental stream");

    let mut payloads = Vec::new();
    while let Some(payload) = stream.next().await {
        payloads.push(payload.to_json_string());
    }
    assert_eq!(
        payloads,
        vec![
            r#"{"data":{"block":{"blockId":42,"details":{"label":"Label #42"}}},"pending":[{"id":"0","path":["block","details"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"extra":"Extra #42"}}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
    assert_eq!(wrap_calls.load(Ordering::SeqCst), 1);
    assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn resolve_with_parent_delegates_to_sync_and_async_custom_resolvers() {
    let schema = block_schema();
    let (registry, dispatcher, batch_calls, _) = make_loader_env();
    let wrap_calls = Arc::new(AtomicUsize::new(0));

    let resp = execute(
        &schema,
        ExecutionRequest::new(
            "{ block(id: 7) { syncComputed asyncComputed borrowedAsyncComputed } }",
        )
        .data_arc(registry)
        .dispatcher(dispatcher)
        .instrumentation(Arc::new(BlockHydrationInstrumentation::new(Arc::clone(
            &wrap_calls,
        )))),
    )
    .await;

    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "block",
            Value::object([
                ("syncComputed", Value::from("sync:secret-7")),
                ("asyncComputed", Value::from("async:secret-7")),
                ("borrowedAsyncComputed", Value::from("borrowed:secret-7")),
            ]),
        )]))
    );
    assert_eq!(wrap_calls.load(Ordering::SeqCst), 3);
    assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn stacked_field_wrappers_observe_replaced_parent_and_transform_result() {
    let schema = block_schema();
    let (registry, dispatcher, _, _) = make_loader_env();
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::new(Mutex::new(Vec::new()));

    let resp = execute(
        &schema,
        ExecutionRequest::new("{ block(id: 5) { title syncComputed borrowedAsyncComputed } }")
            .data_arc(registry)
            .dispatcher(dispatcher)
            .instrumentation(Arc::new(BlockHydrationInstrumentation::new(wrap_calls)))
            .instrumentation(Arc::new(InspectAndTransformWrapper {
                observed_parents: Arc::clone(&observed),
                tag: "inner",
            })),
    )
    .await;

    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "block",
            Value::object([
                ("title", Value::from("Hydrated #5[inner]")),
                ("syncComputed", Value::from("sync:secret-5[inner]")),
                (
                    "borrowedAsyncComputed",
                    Value::from("borrowed:secret-5[inner]"),
                ),
            ]),
        )]))
    );

    let seen = observed.lock().unwrap();
    assert_eq!(seen.len(), 3);
    for (_field, parent) in seen.iter() {
        let obj = parent.as_object().expect("parent object");
        assert_eq!(obj.get("__ref"), None, "stub marker must be replaced");
        assert_eq!(obj.get("title"), Some(&Value::from("Hydrated #5")));
        assert_eq!(obj.get("secretPayload"), Some(&Value::from("secret-5")));
    }
}

#[tokio::test]
async fn stacked_field_wrappers_chain_multiple_parent_replacements() {
    let schema = block_schema();
    let (registry, dispatcher, _, _) = make_loader_env();
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::new(Mutex::new(Vec::new()));

    let resp = execute(
        &schema,
        ExecutionRequest::new("{ block(id: 9) { title asyncComputed } }")
            .data_arc(registry)
            .dispatcher(dispatcher)
            .instrumentation(Arc::new(BlockHydrationInstrumentation::new(wrap_calls)))
            .instrumentation(Arc::new(SecondParentReplacerWrapper {
                observed_parents: Arc::clone(&observed),
            })),
    )
    .await;

    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "block",
            Value::object([
                ("title", Value::from("DoubleReplaced")),
                ("asyncComputed", Value::from("async:inner-secret")),
            ]),
        )]))
    );

    let seen = observed.lock().unwrap();
    assert_eq!(seen.len(), 2);
    for parent in seen.iter() {
        assert_eq!(
            parent.as_object().and_then(|o| o.get("title")),
            Some(&Value::from("Hydrated #9"))
        );
    }
}

#[tokio::test]
async fn wraps_field_fast_filter_skips_wrap_field_entirely() {
    let schema = block_schema();

    let (registry, dispatcher, batch_calls, _) = make_loader_env();
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ ping block(id: 42) { blockId __typename } }")
            .data_arc(registry)
            .dispatcher(dispatcher)
            .instrumentation(Arc::new(BlockHydrationInstrumentation::new(Arc::clone(
                &wrap_calls,
            )))),
    )
    .await;

    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([
            ("ping", Value::from("pong")),
            (
                "block",
                Value::object([
                    ("blockId", Value::Int(42)),
                    ("__typename", Value::from("Block")),
                ]),
            ),
        ]))
    );
    assert_eq!(wrap_calls.load(Ordering::SeqCst), 0);
    assert_eq!(batch_calls.load(Ordering::SeqCst), 0);

    let (registry2, dispatcher2, batch_calls2, _) = make_loader_env();
    let wrap_calls2 = Arc::new(AtomicUsize::new(0));
    let resp2 = execute(
        &schema,
        ExecutionRequest::new("{ block(id: 42) { blockId __typename title } }")
            .data_arc(registry2)
            .dispatcher(dispatcher2)
            .instrumentation(Arc::new(BlockHydrationInstrumentation::new(Arc::clone(
                &wrap_calls2,
            )))),
    )
    .await;

    assert!(resp2.errors.is_empty(), "{:?}", resp2.errors);
    assert_eq!(
        resp2.data,
        Some(Value::object([(
            "block",
            Value::object([
                ("blockId", Value::Int(42)),
                ("__typename", Value::from("Block")),
                ("title", Value::from("Hydrated #42")),
            ]),
        )]))
    );
    assert_eq!(wrap_calls2.load(Ordering::SeqCst), 1);
    assert_eq!(batch_calls2.load(Ordering::SeqCst), 1);
}

async fn run_lifecycle_case(schema: &Schema, query: &str) -> (ExecutionResponse, Vec<String>) {
    let (registry, dispatcher, _, _) = make_loader_env();
    let events = Arc::new(Mutex::new(Vec::new()));
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        schema,
        ExecutionRequest::new(query)
            .data_arc(registry)
            .dispatcher(dispatcher)
            .instrumentation(Arc::new(FieldLifecycleObserver {
                label: "outer",
                events: Arc::clone(&events),
            }))
            .instrumentation(Arc::new(BlockHydrationInstrumentation::new(wrap_calls)))
            .instrumentation(Arc::new(FieldLifecycleObserver {
                label: "inner",
                events: Arc::clone(&events),
            })),
    )
    .await;
    let recorded = std::mem::take(&mut *events.lock().unwrap());
    (resp, recorded)
}

#[tokio::test]
async fn resolve_with_parent_preserves_field_start_end_hooks_and_error_paths() {
    let schema = block_schema();

    // 1. Success path with outer observer -> hydrating wrapper -> inner observer.
    let (ok_resp, ok_events) = run_lifecycle_case(&schema, "{ block(id: 3) { title } }").await;
    assert!(ok_resp.errors.is_empty(), "{:?}", ok_resp.errors);
    assert_eq!(
        ok_events,
        vec![
            "outer:start:title",
            "inner:start:title",
            "inner:end:title:Ok(\"Hydrated #3\")",
            "outer:end:title:Ok(\"Hydrated #3\")",
        ]
    );

    // 2. Downstream resolver fails after `resolve_with_parent`.
    let (err_resp, err_events) =
        run_lifecycle_case(&schema, "{ block(id: 3) { failAfterHydrate } }").await;
    assert_eq!(err_resp.errors.len(), 1);
    assert_eq!(err_resp.errors[0].message, "boom:secret-3");
    assert_eq!(
        err_events,
        vec![
            "outer:start:failAfterHydrate",
            "inner:start:failAfterHydrate",
            "inner:end:failAfterHydrate:Err(boom:secret-3)",
            "outer:end:failAfterHydrate:Err(boom:secret-3)",
        ]
    );

    // 3. Hydration fails before `resolve_with_parent` is called.
    let (load_err_resp, load_err_events) =
        run_lifecycle_case(&schema, "{ block(id: 999) { subtitle } }").await;
    assert_eq!(load_err_resp.errors.len(), 1);
    assert_eq!(
        load_err_resp.errors[0].message,
        "hydration failed for block 999"
    );
    assert_eq!(
        load_err_events,
        vec![
            "outer:start:subtitle",
            "outer:end:subtitle:Err(hydration failed for block 999)",
        ]
    );
}

#[tokio::test]
async fn resolve_with_parent_moves_nested_object_out_of_owned_parent() {
    // The owned default-property path moves `details` out of the hydrated
    // parent instead of deep-cloning it; sibling fields and nested child
    // selections must still resolve against intact values.
    let schema = block_schema();
    let (registry, dispatcher, batch_calls, total_keys) = make_loader_env();
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ block(id: 7) { details { label extra } title blockId } }")
            .data_arc(registry)
            .dispatcher(dispatcher)
            .instrumentation(Arc::new(BlockHydrationInstrumentation::new(Arc::clone(
                &wrap_calls,
            )))),
    )
    .await;

    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "block",
            Value::object([
                (
                    "details",
                    Value::object([
                        ("label", Value::from("Label #7")),
                        ("extra", Value::from("Extra #7")),
                    ]),
                ),
                ("title", Value::from("Hydrated #7")),
                ("blockId", Value::Int(7)),
            ]),
        )]))
    );
    assert_eq!(wrap_calls.load(Ordering::SeqCst), 2);
    assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(total_keys.load(Ordering::SeqCst), 1);
}
