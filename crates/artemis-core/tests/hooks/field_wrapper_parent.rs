//! Integration tests for `NextField::resolve_with_parent` in `FieldWrapper`.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use artemis_core::{
    ExecutionRequest, ExecutionResponse, FieldDef, FieldError, FieldInstrumentationContext,
    FieldResolver, FieldWrapContext, FieldWrapper, GraphQLError, Instrumentation,
    InstrumentationPhases, NextField, ObjectField, ObjectType, OrderedMap, ResolveContext,
    ResolveFuture, Schema, SchemaBuilder, TypedObject, Value, execute, execute_incremental,
};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderRegistry};

use crate::common::RegistryDispatcher;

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

// ---------------------------------------------------------------------------
// `FieldWrapper::wraps_parent` tests
// ---------------------------------------------------------------------------

struct LazyRef {
    id: i64,
    id_val: Value,
}

impl LazyRef {
    fn new(id: i64) -> Self {
        Self {
            id,
            id_val: Value::Int(id),
        }
    }
}

impl TypedObject for LazyRef {
    fn type_name(&self) -> &'static str {
        "Article"
    }

    fn field(&self, name: &str) -> Option<ObjectField<'_>> {
        match name {
            "id" => Some(ObjectField::Value(&self.id_val)),
            _ => None,
        }
    }

    fn to_value_object(&self) -> OrderedMap<String, Value> {
        let mut map = OrderedMap::with_capacity(1);
        map.insert("id".to_owned(), self.id_val.clone());
        map
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }

    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

struct HydratedArticle {
    id: Value,
    title: Value,
    body: Value,
    tag: Value,
    details: Value,
}

impl HydratedArticle {
    fn new(id: i64) -> Self {
        Self {
            id: Value::Int(id),
            title: Value::String(format!("Title #{id}")),
            body: Value::String(format!("Body #{id}")),
            tag: Value::String(format!("tag-{id}")),
            details: Value::object([
                ("label", Value::String(format!("Label #{id}"))),
                ("extra", Value::String(format!("Extra #{id}"))),
            ]),
        }
    }

    fn expected_value(id: i64, include_tag: bool) -> Value {
        if include_tag {
            Value::object([
                ("id", Value::Int(id)),
                ("title", Value::from(format!("Title #{id}"))),
                ("body", Value::from(format!("Body #{id}"))),
                ("tag", Value::from(format!("tag-{id}"))),
            ])
        } else {
            Value::object([
                ("id", Value::Int(id)),
                ("title", Value::from(format!("Title #{id}"))),
                ("body", Value::from(format!("Body #{id}"))),
            ])
        }
    }
}

impl TypedObject for HydratedArticle {
    fn type_name(&self) -> &'static str {
        "Article"
    }

    fn field(&self, name: &str) -> Option<ObjectField<'_>> {
        match name {
            "id" => Some(ObjectField::Value(&self.id)),
            "title" => Some(ObjectField::Value(&self.title)),
            "body" => Some(ObjectField::Value(&self.body)),
            "tag" => Some(ObjectField::Value(&self.tag)),
            "details" => Some(ObjectField::Value(&self.details)),
            _ => None,
        }
    }

    fn to_value_object(&self) -> OrderedMap<String, Value> {
        let mut map = OrderedMap::with_capacity(5);
        map.insert("id".to_owned(), self.id.clone());
        map.insert("title".to_owned(), self.title.clone());
        map.insert("body".to_owned(), self.body.clone());
        map.insert("tag".to_owned(), self.tag.clone());
        map.insert("details".to_owned(), self.details.clone());
        map
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }

    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

fn typed_val<T: TypedObject + 'static>(obj: T) -> Value {
    Value::Typed(Arc::new(obj))
}

fn article_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                hydratedSingle: Article!
                lazySingle: Article!
                hydratedList100: [Article!]!
                lazyList: [Article!]!
                mixedList: [Article!]!
                mixedListLeadingLazy: [Article]!
            }

            type Article {
                id: Int!
                title: String!
                body: String!
                tag: String!
                details: ArticleDetails!
            }

            type ArticleDetails {
                label: String!
                extra: String!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "hydratedSingle", |_ctx| {
            Ok(typed_val(HydratedArticle::new(1)))
        })
        .sync_resolver("Query", "lazySingle", |_ctx| Ok(typed_val(LazyRef::new(1))))
        .sync_resolver("Query", "hydratedList100", |_ctx| {
            let items: Vec<Value> = (0..100)
                .map(|i| typed_val(HydratedArticle::new(i)))
                .collect();
            Ok(Value::List(items))
        })
        .sync_resolver("Query", "lazyList", |_ctx| {
            let items: Vec<Value> = (0..4).map(|i| typed_val(LazyRef::new(i))).collect();
            Ok(Value::List(items))
        })
        .sync_resolver("Query", "mixedList", |_ctx| {
            Ok(Value::List(vec![
                typed_val(HydratedArticle::new(0)),
                typed_val(LazyRef::new(1)),
                typed_val(HydratedArticle::new(2)),
                typed_val(LazyRef::new(3)),
            ]))
        })
        .sync_resolver("Query", "mixedListLeadingLazy", |_ctx| {
            Ok(Value::List(vec![
                typed_val(LazyRef::new(0)),
                typed_val(HydratedArticle::new(1)),
                Value::Null,
                typed_val(HydratedArticle::new(3)),
                typed_val(LazyRef::new(4)),
            ]))
        })
        .build()
        .expect("valid article schema")
}

struct LazyRefHydrationWrapper {
    filter_parent: bool,
    async_hydrate: bool,
    wraps_parent_calls: Arc<AtomicUsize>,
    wrap_calls: Arc<AtomicUsize>,
}

impl LazyRefHydrationWrapper {
    fn new(
        filter_parent: bool,
        async_hydrate: bool,
        wraps_parent_calls: Arc<AtomicUsize>,
        wrap_calls: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            filter_parent,
            async_hydrate,
            wraps_parent_calls,
            wrap_calls,
        }
    }
}

impl FieldWrapper for LazyRefHydrationWrapper {
    fn wraps_field(
        &self,
        parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        parent_type.name == "Article" && field_def.name != "id" && field_def.name != "__typename"
    }

    fn wraps_parent(&self, parent: &Value) -> bool {
        self.wraps_parent_calls.fetch_add(1, Ordering::SeqCst);
        if !self.filter_parent {
            return true;
        }
        matches!(parent, Value::Typed(obj) if obj.as_any().is::<LazyRef>())
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        self.wrap_calls.fetch_add(1, Ordering::SeqCst);
        let lazy_id = match ctx.resolve.parent {
            Value::Typed(obj) => obj.as_any().downcast_ref::<LazyRef>().map(|r| r.id),
            _ => None,
        };
        let Some(id) = lazy_id else {
            return next.resolve(ctx);
        };
        if self.async_hydrate {
            ResolveFuture::Pending(Box::pin(async move {
                tokio::task::yield_now().await;
                let hydrated = typed_val(HydratedArticle::new(id));
                next.resolve_with_parent(ctx, hydrated).await
            }))
        } else {
            let hydrated = typed_val(HydratedArticle::new(id));
            next.resolve_with_parent(ctx, hydrated)
        }
    }
}

impl Instrumentation for LazyRefHydrationWrapper {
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

struct TypedParentTagWrapper {
    match_hydrated: bool,
    tag: &'static str,
    wrap_calls: Arc<AtomicUsize>,
}

impl FieldWrapper for TypedParentTagWrapper {
    fn wraps_field(
        &self,
        parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        parent_type.name == "Article" && field_def.name != "id" && field_def.name != "__typename"
    }

    fn wraps_parent(&self, parent: &Value) -> bool {
        match parent {
            Value::Typed(obj) if self.match_hydrated => obj.as_any().is::<HydratedArticle>(),
            Value::Typed(obj) => obj.as_any().is::<LazyRef>(),
            _ => false,
        }
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        self.wrap_calls.fetch_add(1, Ordering::SeqCst);
        let tag = self.tag;
        next.resolve(ctx).map_value(move |res| {
            res.map(|val| match val {
                Value::String(s) => Value::String(format!("{s}[{tag}]")),
                other => other,
            })
        })
    }
}

impl Instrumentation for TypedParentTagWrapper {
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

struct ArticleLifecycleObserver {
    label: &'static str,
    events: Arc<Mutex<Vec<String>>>,
}

impl Instrumentation for ArticleLifecycleObserver {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_start(&self, ctx: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        if ctx.parent_type.name == "Article" {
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
        if ctx.parent_type.name == "Article" {
            let status = match result {
                Ok(_) => "Ok",
                Err(_) => "Err",
            };
            self.events
                .lock()
                .unwrap()
                .push(format!("{}:end:{}:{status}", self.label, ctx.response_name));
        }
    }
}

#[tokio::test]
async fn wraps_parent_skips_hydrated_typed_single_and_100_item_list() {
    let schema = article_schema();

    // 1. Single already-hydrated TypedObject (multi-field and single-field):
    //    `wrap_field` must never be invoked.
    for (query, expected) in [
        (
            "{ hydratedSingle { id title body } }",
            Value::object([("hydratedSingle", HydratedArticle::expected_value(1, false))]),
        ),
        (
            "{ hydratedSingle { title } }",
            Value::object([(
                "hydratedSingle",
                Value::object([("title", Value::from("Title #1"))]),
            )]),
        ),
    ] {
        let parent_checks = Arc::new(AtomicUsize::new(0));
        let wrap_calls = Arc::new(AtomicUsize::new(0));
        let resp = execute(
            &schema,
            ExecutionRequest::new(query).instrumentation(Arc::new(LazyRefHydrationWrapper::new(
                true,
                true,
                Arc::clone(&parent_checks),
                Arc::clone(&wrap_calls),
            ))),
        )
        .await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(resp.data, Some(expected));
        assert_eq!(wrap_calls.load(Ordering::SeqCst), 0);
    }

    // 2. 100-item list of already-hydrated TypedObjects: `wrap_field` count is 0.
    let parent_checks = Arc::new(AtomicUsize::new(0));
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ hydratedList100 { id title body tag } }").instrumentation(
            Arc::new(LazyRefHydrationWrapper::new(
                true,
                true,
                Arc::clone(&parent_checks),
                Arc::clone(&wrap_calls),
            )),
        ),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    let expected_list = Value::List(
        (0..100)
            .map(|i| HydratedArticle::expected_value(i, true))
            .collect(),
    );
    assert_eq!(
        resp.data,
        Some(Value::object([("hydratedList100", expected_list)]))
    );
    assert_eq!(wrap_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn wraps_parent_wraps_lazy_refs_and_skips_check_when_wraps_field_is_false() {
    let schema = article_schema();

    // 1. Single LazyRef: `wrap_field` count matches exact non-identity field count.
    for (query, expected_calls) in [
        ("{ lazySingle { id title body } }", 2),
        ("{ lazySingle { title } }", 1),
    ] {
        let parent_checks = Arc::new(AtomicUsize::new(0));
        let wrap_calls = Arc::new(AtomicUsize::new(0));
        let resp = execute(
            &schema,
            ExecutionRequest::new(query).instrumentation(Arc::new(LazyRefHydrationWrapper::new(
                true,
                true,
                Arc::clone(&parent_checks),
                Arc::clone(&wrap_calls),
            ))),
        )
        .await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(wrap_calls.load(Ordering::SeqCst), expected_calls);
    }

    // 2. List of 4 LazyRefs with 2 non-identity fields -> exactly 8 wrap calls.
    let parent_checks = Arc::new(AtomicUsize::new(0));
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ lazyList { id title body } }").instrumentation(Arc::new(
            LazyRefHydrationWrapper::new(
                true,
                true,
                Arc::clone(&parent_checks),
                Arc::clone(&wrap_calls),
            ),
        )),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "lazyList",
            Value::List(
                (0..4)
                    .map(|i| HydratedArticle::expected_value(i, false))
                    .collect()
            ),
        )]))
    );
    assert_eq!(wrap_calls.load(Ordering::SeqCst), 8);

    // 3. `wraps_parent` is never called when `wraps_field` returns `false`
    //    (identity-only selection on a LazyRef).
    let parent_checks = Arc::new(AtomicUsize::new(0));
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ lazySingle { id } lazyList { id } }").instrumentation(Arc::new(
            LazyRefHydrationWrapper::new(
                true,
                true,
                Arc::clone(&parent_checks),
                Arc::clone(&wrap_calls),
            ),
        )),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(parent_checks.load(Ordering::SeqCst), 0);
    assert_eq!(wrap_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn wraps_parent_mixed_list_wraps_only_lazy_items_and_matches_unfiltered() {
    let schema = article_schema();

    // [Hydrated(0), LazyRef(1), Hydrated(2), LazyRef(3)] in both sync and async modes.
    for async_hydrate in [false, true] {
        let filtered_wrap_calls = Arc::new(AtomicUsize::new(0));
        let filtered_resp = execute(
            &schema,
            ExecutionRequest::new("{ mixedList { id title body } }").instrumentation(Arc::new(
                LazyRefHydrationWrapper::new(
                    true,
                    async_hydrate,
                    Arc::new(AtomicUsize::new(0)),
                    Arc::clone(&filtered_wrap_calls),
                ),
            )),
        )
        .await;

        let unfiltered_wrap_calls = Arc::new(AtomicUsize::new(0));
        let unfiltered_resp = execute(
            &schema,
            ExecutionRequest::new("{ mixedList { id title body } }").instrumentation(Arc::new(
                LazyRefHydrationWrapper::new(
                    false,
                    async_hydrate,
                    Arc::new(AtomicUsize::new(0)),
                    Arc::clone(&unfiltered_wrap_calls),
                ),
            )),
        )
        .await;

        assert!(
            filtered_resp.errors.is_empty(),
            "{:?}",
            filtered_resp.errors
        );
        assert!(
            unfiltered_resp.errors.is_empty(),
            "{:?}",
            unfiltered_resp.errors
        );
        assert_eq!(filtered_resp.data, unfiltered_resp.data);
        // Only the 2 LazyRef items x 2 non-identity fields are wrapped.
        assert_eq!(filtered_wrap_calls.load(Ordering::SeqCst), 4);
        assert_eq!(unfiltered_wrap_calls.load(Ordering::SeqCst), 8);
    }

    // [LazyRef(0), Hydrated(1), Null, Hydrated(3), LazyRef(4)] with async hydration:
    // Item 0 suspends and enters `finish_wrapped_list_async_tail`, exercising
    // per-item bypass and null handling inside the async tail.
    let tail_filtered_calls = Arc::new(AtomicUsize::new(0));
    let tail_filtered = execute(
        &schema,
        ExecutionRequest::new("{ mixedListLeadingLazy { id title body } }").instrumentation(
            Arc::new(LazyRefHydrationWrapper::new(
                true,
                true,
                Arc::new(AtomicUsize::new(0)),
                Arc::clone(&tail_filtered_calls),
            )),
        ),
    )
    .await;

    let tail_unfiltered_calls = Arc::new(AtomicUsize::new(0));
    let tail_unfiltered = execute(
        &schema,
        ExecutionRequest::new("{ mixedListLeadingLazy { id title body } }").instrumentation(
            Arc::new(LazyRefHydrationWrapper::new(
                false,
                true,
                Arc::new(AtomicUsize::new(0)),
                Arc::clone(&tail_unfiltered_calls),
            )),
        ),
    )
    .await;

    assert!(
        tail_filtered.errors.is_empty(),
        "{:?}",
        tail_filtered.errors
    );
    assert!(
        tail_unfiltered.errors.is_empty(),
        "{:?}",
        tail_unfiltered.errors
    );
    assert_eq!(tail_filtered.data, tail_unfiltered.data);
    // 2 LazyRef items x 2 non-identity fields = 4; 2 Hydrated items + 1 Null = 0.
    assert_eq!(tail_filtered_calls.load(Ordering::SeqCst), 4);
    assert_eq!(tail_unfiltered_calls.load(Ordering::SeqCst), 8);
}

#[tokio::test]
async fn wraps_parent_onion_rechecks_inner_wrappers_against_replaced_parent() {
    let schema = article_schema();

    let run_onion = |query: &'static str| {
        let schema = &schema;
        async move {
            let outer_calls = Arc::new(AtomicUsize::new(0));
            let inner_lazy_calls = Arc::new(AtomicUsize::new(0));
            let inner_hydrated_calls = Arc::new(AtomicUsize::new(0));

            let resp = execute(
                schema,
                ExecutionRequest::new(query)
                    // Outer: intercepts LazyRef and calls `next.resolve_with_parent(ctx, HydratedArticle)`.
                    .instrumentation(Arc::new(LazyRefHydrationWrapper::new(
                        true,
                        true,
                        Arc::new(AtomicUsize::new(0)),
                        Arc::clone(&outer_calls),
                    )))
                    // Inner 1: matches ONLY LazyRef -> must be SKIPPED after outer replaces parent.
                    .instrumentation(Arc::new(TypedParentTagWrapper {
                        match_hydrated: false,
                        tag: "lazy-inner",
                        wrap_calls: Arc::clone(&inner_lazy_calls),
                    }))
                    // Inner 2: matches HydratedArticle -> must be INVOKED on the replaced parent.
                    .instrumentation(Arc::new(TypedParentTagWrapper {
                        match_hydrated: true,
                        tag: "hydrated-inner",
                        wrap_calls: Arc::clone(&inner_hydrated_calls),
                    })),
            )
            .await;

            (
                resp,
                outer_calls.load(Ordering::SeqCst),
                inner_lazy_calls.load(Ordering::SeqCst),
                inner_hydrated_calls.load(Ordering::SeqCst),
            )
        }
    };

    // 1. Lazy single object: outer wraps (2), inner-lazy skipped (0), inner-hydrated invoked (2).
    let (resp, outer, inner_lazy, inner_hydrated) =
        run_onion("{ lazySingle { id title body } }").await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "lazySingle",
            Value::object([
                ("id", Value::Int(1)),
                ("title", Value::from("Title #1[hydrated-inner]")),
                ("body", Value::from("Body #1[hydrated-inner]")),
            ]),
        )]))
    );
    assert_eq!(outer, 2);
    assert_eq!(inner_lazy, 0);
    assert_eq!(inner_hydrated, 2);

    // 2. Hydrated single object: outer skipped (0), inner-lazy skipped (0), inner-hydrated invoked (2).
    let (resp, outer, inner_lazy, inner_hydrated) =
        run_onion("{ hydratedSingle { id title body } }").await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "hydratedSingle",
            Value::object([
                ("id", Value::Int(1)),
                ("title", Value::from("Title #1[hydrated-inner]")),
                ("body", Value::from("Body #1[hydrated-inner]")),
            ]),
        )]))
    );
    assert_eq!(outer, 0);
    assert_eq!(inner_lazy, 0);
    assert_eq!(inner_hydrated, 2);

    // 3. Mixed list: outer runs only on the 2 LazyRef items (4), inner-lazy never runs (0),
    //    inner-hydrated runs on all 4 items (8).
    let (resp, outer, inner_lazy, inner_hydrated) =
        run_onion("{ mixedList { id title body } }").await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    let expected_mixed = Value::List(
        (0..4)
            .map(|i| {
                Value::object([
                    ("id", Value::Int(i)),
                    ("title", Value::from(format!("Title #{i}[hydrated-inner]"))),
                    ("body", Value::from(format!("Body #{i}[hydrated-inner]"))),
                ])
            })
            .collect(),
    );
    assert_eq!(
        resp.data,
        Some(Value::object([("mixedList", expected_mixed)]))
    );
    assert_eq!(outer, 4);
    assert_eq!(inner_lazy, 0);
    assert_eq!(inner_hydrated, 8);
}

#[tokio::test]
async fn wraps_parent_preserves_field_callbacks_when_wrapper_skips_parent() {
    let schema = article_schema();

    // 1. Hydrated single + observer (`has_field_callbacks() == true`):
    //    wrapper is skipped via `wraps_parent`, but `on_field_start`/`on_field_end` still run.
    let events = Arc::new(Mutex::new(Vec::new()));
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ hydratedSingle { id title } }")
            .instrumentation(Arc::new(ArticleLifecycleObserver {
                label: "obs",
                events: Arc::clone(&events),
            }))
            .instrumentation(Arc::new(LazyRefHydrationWrapper::new(
                true,
                true,
                Arc::new(AtomicUsize::new(0)),
                Arc::clone(&wrap_calls),
            ))),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(wrap_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "obs:start:id",
            "obs:end:id:Ok",
            "obs:start:title",
            "obs:end:title:Ok",
        ]
    );

    // 2. Mixed list + observer: callbacks run for every item (hydrated AND lazy),
    //    while `wrap_field` only runs for lazy items.
    let list_events = Arc::new(Mutex::new(Vec::new()));
    let list_wrap_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ mixedList { id title } }")
            .instrumentation(Arc::new(ArticleLifecycleObserver {
                label: "obs",
                events: Arc::clone(&list_events),
            }))
            .instrumentation(Arc::new(LazyRefHydrationWrapper::new(
                true,
                true,
                Arc::new(AtomicUsize::new(0)),
                Arc::clone(&list_wrap_calls),
            ))),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(list_wrap_calls.load(Ordering::SeqCst), 2);
    let recorded = list_events.lock().unwrap().clone();
    // 4 items x 2 fields x (start + end) = 16 events.
    assert_eq!(recorded.len(), 16);
    assert_eq!(recorded.iter().filter(|e| e.contains(":start:")).count(), 8);
    assert_eq!(recorded.iter().filter(|e| e.contains(":end:")).count(), 8);

    // 3. `NextField::resolve` (no parent replacement) with outer matching wrapper ->
    //    inner observer -> inner wrapper skipped by `wraps_parent` on a sync default field.
    let inner_events = Arc::new(Mutex::new(Vec::new()));
    let outer_calls = Arc::new(AtomicUsize::new(0));
    let skipped_inner_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ hydratedSingle { title } }")
            .instrumentation(Arc::new(TypedParentTagWrapper {
                match_hydrated: true,
                tag: "outer",
                wrap_calls: Arc::clone(&outer_calls),
            }))
            .instrumentation(Arc::new(ArticleLifecycleObserver {
                label: "inner-obs",
                events: Arc::clone(&inner_events),
            }))
            .instrumentation(Arc::new(TypedParentTagWrapper {
                match_hydrated: false,
                tag: "skipped",
                wrap_calls: Arc::clone(&skipped_inner_calls),
            })),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "hydratedSingle",
            Value::object([("title", Value::from("Title #1[outer]"))]),
        )]))
    );
    assert_eq!(outer_calls.load(Ordering::SeqCst), 1);
    assert_eq!(skipped_inner_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        *inner_events.lock().unwrap(),
        vec!["inner-obs:start:title", "inner-obs:end:title:Ok"]
    );
}

#[tokio::test]
async fn wraps_parent_filters_incremental_defer_fields() {
    let schema = article_schema();
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new(
            "{ hydratedSingle { id ... @defer { title } } lazySingle { id ... @defer { title } } }",
        )
        .instrumentation(Arc::new(LazyRefHydrationWrapper::new(
            true,
            true,
            Arc::new(AtomicUsize::new(0)),
            Arc::clone(&wrap_calls),
        ))),
    )
    .await
    .expect("incremental stream");

    let mut json_payloads = Vec::new();
    while let Some(payload) = stream.next().await {
        assert!(payload.errors.is_empty(), "unexpected error: {payload:?}");
        json_payloads.push(payload.to_json_string());
    }

    // Only `lazySingle.title` is wrapped; `hydratedSingle.title` stays unwrapped.
    assert_eq!(wrap_calls.load(Ordering::SeqCst), 1);
    assert!(
        json_payloads.len() >= 2,
        "expected initial + deferred payloads, got {json_payloads:?}"
    );
    let title_hits: usize = json_payloads
        .iter()
        .map(|s| s.matches(r#""title":"Title #1""#).count())
        .sum();
    assert_eq!(title_hits, 2, "payloads={json_payloads:?}");

    // Spine field (`details` contains `@defer`) hits `incremental/exec.rs`
    // directly: `hydratedSingle.details` stays unwrapped while
    // `lazySingle.details` is wrapped and hydrated.
    let spine_wrap_calls = Arc::new(AtomicUsize::new(0));
    let mut spine_stream = execute_incremental(
        &schema,
        ExecutionRequest::new(
            "{ hydratedSingle { id details { label ... @defer { extra } } } lazySingle { id details { label ... @defer { extra } } } }",
        )
        .instrumentation(Arc::new(LazyRefHydrationWrapper::new(
            true,
            true,
            Arc::new(AtomicUsize::new(0)),
            Arc::clone(&spine_wrap_calls),
        ))),
    )
    .await
    .expect("incremental spine stream");

    let mut spine_payloads = Vec::new();
    while let Some(payload) = spine_stream.next().await {
        assert!(payload.errors.is_empty(), "unexpected error: {payload:?}");
        spine_payloads.push(payload.to_json_string());
    }

    assert_eq!(spine_wrap_calls.load(Ordering::SeqCst), 1);
    assert!(
        spine_payloads.len() >= 2,
        "expected initial + deferred spine payloads, got {spine_payloads:?}"
    );
    let label_hits: usize = spine_payloads
        .iter()
        .map(|s| s.matches(r#""label":"Label #1""#).count())
        .sum();
    let extra_hits: usize = spine_payloads
        .iter()
        .map(|s| s.matches(r#""extra":"Extra #1""#).count())
        .sum();
    assert_eq!(label_hits, 2, "payloads={spine_payloads:?}");
    assert_eq!(extra_hits, 2, "payloads={spine_payloads:?}");
}

struct NoopFieldInstrumentation;

impl Instrumentation for NoopFieldInstrumentation {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn has_field_callbacks(&self) -> bool {
        false
    }
}

#[tokio::test]
async fn wraps_parent_works_with_more_than_64_instrumentations() {
    let schema = article_schema();
    let noop: Arc<dyn Instrumentation> = Arc::new(NoopFieldInstrumentation);

    let add_65_noops = |mut req: ExecutionRequest| {
        for _ in 0..65 {
            req = req.instrumentation(Arc::clone(&noop));
        }
        req
    };

    // 1. Hydrated single + 100-item hydrated list with wrapper at slot 65 (> 64):
    //    must stay unwrapped with 0 `wrap_field` calls and no bitmask overflow.
    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let req = add_65_noops(ExecutionRequest::new(
        "{ hydratedSingle { id title } hydratedList100 { id title } }",
    ))
    .instrumentation(Arc::new(LazyRefHydrationWrapper::new(
        true,
        true,
        Arc::new(AtomicUsize::new(0)),
        Arc::clone(&wrap_calls),
    )));
    let resp = execute(&schema, req).await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(wrap_calls.load(Ordering::SeqCst), 0);

    // 2. Mixed list + leading-lazy mixed list + onion `resolve_with_parent`
    //    at slots 65, 66, 67 (> 64).
    let outer_calls = Arc::new(AtomicUsize::new(0));
    let inner_lazy_calls = Arc::new(AtomicUsize::new(0));
    let inner_hydrated_calls = Arc::new(AtomicUsize::new(0));
    let req = add_65_noops(ExecutionRequest::new(
        "{ mixedList { id title } mixedListLeadingLazy { id title } }",
    ))
    .instrumentation(Arc::new(LazyRefHydrationWrapper::new(
        true,
        true,
        Arc::new(AtomicUsize::new(0)),
        Arc::clone(&outer_calls),
    )))
    .instrumentation(Arc::new(TypedParentTagWrapper {
        match_hydrated: false,
        tag: "lazy-inner",
        wrap_calls: Arc::clone(&inner_lazy_calls),
    }))
    .instrumentation(Arc::new(TypedParentTagWrapper {
        match_hydrated: true,
        tag: "hydrated-inner",
        wrap_calls: Arc::clone(&inner_hydrated_calls),
    }));
    let resp = execute(&schema, req).await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    // 2 lazy items in `mixedList` + 2 lazy items in `mixedListLeadingLazy` = 4.
    assert_eq!(outer_calls.load(Ordering::SeqCst), 4);
    assert_eq!(inner_lazy_calls.load(Ordering::SeqCst), 0);
    // 4 non-null items in `mixedList` + 4 non-null items in `mixedListLeadingLazy` = 8.
    assert_eq!(inner_hydrated_calls.load(Ordering::SeqCst), 8);
    let expected_mixed = Value::List(
        (0..4)
            .map(|i| {
                Value::object([
                    ("id", Value::Int(i)),
                    ("title", Value::from(format!("Title #{i}[hydrated-inner]"))),
                ])
            })
            .collect(),
    );
    let expected_leading = Value::List(vec![
        Value::object([
            ("id", Value::Int(0)),
            ("title", Value::from("Title #0[hydrated-inner]")),
        ]),
        Value::object([
            ("id", Value::Int(1)),
            ("title", Value::from("Title #1[hydrated-inner]")),
        ]),
        Value::Null,
        Value::object([
            ("id", Value::Int(3)),
            ("title", Value::from("Title #3[hydrated-inner]")),
        ]),
        Value::object([
            ("id", Value::Int(4)),
            ("title", Value::from("Title #4[hydrated-inner]")),
        ]),
    ]);
    assert_eq!(
        resp.data,
        Some(Value::object([
            ("mixedList", expected_mixed),
            ("mixedListLeadingLazy", expected_leading),
        ]))
    );
}

struct SingleFieldParentTagWrapper {
    field_name: &'static str,
    match_hydrated: bool,
    tag: &'static str,
    wrap_calls: Arc<AtomicUsize>,
}

impl FieldWrapper for SingleFieldParentTagWrapper {
    fn wraps_field(
        &self,
        parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        parent_type.name == "Article" && field_def.name == self.field_name
    }

    fn wraps_parent(&self, parent: &Value) -> bool {
        match parent {
            Value::Typed(obj) if self.match_hydrated => obj.as_any().is::<HydratedArticle>(),
            Value::Typed(obj) => obj.as_any().is::<LazyRef>(),
            _ => false,
        }
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        self.wrap_calls.fetch_add(1, Ordering::SeqCst);
        let tag = self.tag;
        next.resolve(ctx).map_value(move |res| {
            res.map(|val| match val {
                Value::String(s) => Value::String(format!("{s}[{tag}]")),
                other => other,
            })
        })
    }
}

impl Instrumentation for SingleFieldParentTagWrapper {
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

#[tokio::test]
async fn wraps_parent_disjoint_multi_wrapper_mixed_list_and_single_field_list() {
    let schema = article_schema();

    // 1. Disjoint `(field, parent)` masks across a mixed list:
    //    - Wrapper 0 hydrates `LazyRef` on `title`/`body`.
    //    - Wrapper 1 tags ONLY `title` when parent is `HydratedArticle`.
    //    - Wrapper 2 tags ONLY `body` when parent is `HydratedArticle`.
    //    On `mixedListLeadingLazy`, item 0 suspends so items 1..4 run inside
    //    `finish_wrapped_list_async_tail` with per-field bitmasks.
    let hydrate_calls = Arc::new(AtomicUsize::new(0));
    let title_calls = Arc::new(AtomicUsize::new(0));
    let body_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ mixedListLeadingLazy { id title body } }")
            .instrumentation(Arc::new(LazyRefHydrationWrapper::new(
                true,
                true,
                Arc::new(AtomicUsize::new(0)),
                Arc::clone(&hydrate_calls),
            )))
            .instrumentation(Arc::new(SingleFieldParentTagWrapper {
                field_name: "title",
                match_hydrated: true,
                tag: "T",
                wrap_calls: Arc::clone(&title_calls),
            }))
            .instrumentation(Arc::new(SingleFieldParentTagWrapper {
                field_name: "body",
                match_hydrated: true,
                tag: "B",
                wrap_calls: Arc::clone(&body_calls),
            })),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(hydrate_calls.load(Ordering::SeqCst), 4);
    assert_eq!(title_calls.load(Ordering::SeqCst), 4);
    assert_eq!(body_calls.load(Ordering::SeqCst), 4);
    let expected = Value::List(vec![
        Value::object([
            ("id", Value::Int(0)),
            ("title", Value::from("Title #0[T]")),
            ("body", Value::from("Body #0[B]")),
        ]),
        Value::object([
            ("id", Value::Int(1)),
            ("title", Value::from("Title #1[T]")),
            ("body", Value::from("Body #1[B]")),
        ]),
        Value::Null,
        Value::object([
            ("id", Value::Int(3)),
            ("title", Value::from("Title #3[T]")),
            ("body", Value::from("Body #3[B]")),
        ]),
        Value::object([
            ("id", Value::Int(4)),
            ("title", Value::from("Title #4[T]")),
            ("body", Value::from("Body #4[B]")),
        ]),
    ]);
    assert_eq!(
        resp.data,
        Some(Value::object([("mixedListLeadingLazy", expected)]))
    );

    // 2. Single-field mixed list (`collected.len() == 1` bypasses
    //    `execute_list_objects_wrapped` and dispatches per item).
    let single_field_calls = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ mixedList { title } }").instrumentation(Arc::new(
            LazyRefHydrationWrapper::new(
                true,
                true,
                Arc::new(AtomicUsize::new(0)),
                Arc::clone(&single_field_calls),
            ),
        )),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(single_field_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "mixedList",
            Value::List(
                (0..4)
                    .map(|i| Value::object([("title", Value::from(format!("Title #{i}")))]))
                    .collect()
            ),
        )]))
    );
}

struct DropUnpolledNextWrapper;

impl FieldWrapper for DropUnpolledNextWrapper {
    fn wraps_field(
        &self,
        parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        parent_type.name == "Article" && field_def.name == "title"
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let unpolled = next.resolve(ctx);
        drop(unpolled);
        ResolveFuture::ready_value(Ok(Value::from("fallback")))
    }
}

impl Instrumentation for DropUnpolledNextWrapper {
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

#[tokio::test]
async fn wraps_parent_eager_sync_layer_never_leaks_callbacks_when_inner_dropped_unpolled() {
    let schema = article_schema();

    // Case A (`EagerSyncLayer`): parent is Hydrated, inner wrapper matches ONLY
    // LazyRef (`wraps_parent == false`), base is sync default field. Inner
    // observer's `on_field_start` and `on_field_end` both run synchronously
    // before `next.resolve(ctx)` returns, so dropping the returned future never
    // leaves an unpaired `on_field_start`.
    let events_hydrated = Arc::new(Mutex::new(Vec::new()));
    let inner_calls_hydrated = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ hydratedSingle { title } }")
            .instrumentation(Arc::new(DropUnpolledNextWrapper))
            .instrumentation(Arc::new(ArticleLifecycleObserver {
                label: "inner",
                events: Arc::clone(&events_hydrated),
            }))
            .instrumentation(Arc::new(TypedParentTagWrapper {
                match_hydrated: false,
                tag: "lazy-only",
                wrap_calls: Arc::clone(&inner_calls_hydrated),
            })),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "hydratedSingle",
            Value::object([("title", Value::from("fallback"))]),
        )]))
    );
    assert_eq!(inner_calls_hydrated.load(Ordering::SeqCst), 0);
    assert_eq!(
        *events_hydrated.lock().unwrap(),
        vec!["inner:start:title", "inner:end:title:Ok"]
    );

    // Case B (`LazyAsyncLayer`): parent is LazyRef, inner wrapper matches
    // LazyRef (`wraps_parent == true`). Inner observer is deferred until first
    // poll, so dropping the unpolled future fires neither start nor end.
    let events_lazy = Arc::new(Mutex::new(Vec::new()));
    let inner_calls_lazy = Arc::new(AtomicUsize::new(0));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ lazySingle { title } }")
            .instrumentation(Arc::new(DropUnpolledNextWrapper))
            .instrumentation(Arc::new(ArticleLifecycleObserver {
                label: "inner",
                events: Arc::clone(&events_lazy),
            }))
            .instrumentation(Arc::new(TypedParentTagWrapper {
                match_hydrated: false,
                tag: "lazy-only",
                wrap_calls: Arc::clone(&inner_calls_lazy),
            })),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "lazySingle",
            Value::object([("title", Value::from("fallback"))]),
        )]))
    );
    assert_eq!(inner_calls_lazy.load(Ordering::SeqCst), 0);
    assert!(events_lazy.lock().unwrap().is_empty());
}
