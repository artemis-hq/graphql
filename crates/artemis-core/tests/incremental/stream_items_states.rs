//! Failing-then-passing reproduction tests for implicit state machine #12
//! (`DetachedListAndObjectWork`: `executor/stream_items.rs`,
//! `executor/complete.rs`, and `executor/fields.rs`).
//!
//! Covers:
//! 1. `ManyDetached` mixed error-ordering divergence on streamed list items vs
//!    non-streamed `execute` and `on_general`.
//! 2. `ManyDetached` mixed wave-coalescing divergence (detached item Stage-2
//!    `DataLoader` loads stalled behind pending items in `stream_items.rs`).
//! 3. Missing cooperative cancellation check between Stage 1 (`detached_futs`)
//!    and Stage 2 (`complete_detached_field_step` + `child_futs`) in
//!    `finalize_list_detached`, `finalize_list_mixed_detached`, and
//!    `await_stream_items_pending` (`OneDetached` + `ManyDetached`).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use artemis_core::incremental::__private::{FastPath, IncrementalPathProbe};
use artemis_core::{
    BatchDispatcher, BoxFuture, ExecutionRequest, FieldError, FieldResolver, ResolveContext,
    ResolveFuture, ResolvedValue, ScalarCoercer, Schema, SchemaBuilder, Value, execute,
    execute_incremental, is_timeout_response,
};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderRegistry};

struct LocalDispatcher(Arc<LoaderRegistry>);

impl BatchDispatcher for LocalDispatcher {
    fn has_pending(&self) -> bool {
        self.0.has_pending()
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(self.0.dispatch_all())
    }
}

/// Custom resolver that completes synchronously for items matching `sync_id`
/// (leaving the item with a single detached field -> `HybridStep::OneDetached`)
/// and returns a pending future for all other items (putting the item into
/// `PendingObjectFields::Many` -> `HybridStep::Pending`).
struct SyncOnIdAsyncOtherwise {
    sync_id: &'static str,
}

impl FieldResolver for SyncOnIdAsyncOtherwise {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        self.resolve_detached_borrowed(ctx)
            .expect("detached_borrowed always returns Some")
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let id = ctx
            .parent
            .as_object()
            .and_then(|m| m.get("id"))
            .and_then(Value::as_str);
        if id == Some(self.sync_id) {
            Some(ResolveFuture::Ready(Ok(ResolvedValue::from(Value::from(
                "sync-extra",
            )))))
        } else {
            Some(ResolveFuture::Pending(Box::pin(async {
                Ok(ResolvedValue::from(Value::from("async-extra")))
            })))
        }
    }
}

struct TrackedScalar {
    serialize_calls: Arc<AtomicUsize>,
}

impl ScalarCoercer for TrackedScalar {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        self.serialize_calls.fetch_add(1, Ordering::SeqCst);
        Ok(value.clone())
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        Ok(value.clone())
    }
}

struct LabelLoader {
    batch_calls: Arc<AtomicUsize>,
    batch_sizes: Arc<std::sync::Mutex<Vec<usize>>>,
}

impl BatchLoader for LabelLoader {
    type Key = String;
    type Value = String;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl std::future::Future<Output = Result<HashMap<String, Self::Value>, Self::Error>> + Send
    {
        self.batch_calls.fetch_add(1, Ordering::SeqCst);
        self.batch_sizes
            .lock()
            .expect("batch_sizes lock")
            .push(keys.len());
        let map = keys
            .iter()
            .map(|k| (k.clone(), format!("label-{k}")))
            .collect();
        std::future::ready(Ok(map))
    }
}

struct ChildObjLoader {
    batch_calls: Arc<AtomicUsize>,
}

impl BatchLoader for ChildObjLoader {
    type Key = String;
    type Value = Value;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl std::future::Future<Output = Result<HashMap<String, Self::Value>, Self::Error>> + Send
    {
        self.batch_calls.fetch_add(1, Ordering::SeqCst);
        let map = keys
            .iter()
            .map(|k| {
                let mut obj = artemis_core::OrderedMap::new();
                obj.insert("cid".to_owned(), Value::from(k.as_str()));
                (k.clone(), Value::Object(obj))
            })
            .collect();
        std::future::ready(Ok(map))
    }
}

async fn run_stream_payloads(
    schema: &Schema,
    query: &str,
    root: &str,
    force_general: bool,
    dispatcher: Option<Arc<LoaderRegistry>>,
) -> (Vec<String>, Arc<IncrementalPathProbe>) {
    let mut request = ExecutionRequest::new(query);
    request.root_value = Value::from_json(root).expect("valid root json");
    let probe = Arc::new(if force_general {
        IncrementalPathProbe::force_general()
    } else {
        IncrementalPathProbe::observe()
    });
    request.data.insert_arc(Arc::clone(&probe));
    if let Some(reg) = dispatcher {
        request.data.insert(Arc::clone(&reg));
        request = request.dispatcher(Arc::new(LocalDispatcher(reg)));
    }
    let mut stream = execute_incremental(schema, request)
        .await
        .expect("incremental stream");
    let mut out = Vec::new();
    while let Some(payload) = stream.next().await {
        out.push(payload.to_json_string());
    }
    (out, probe)
}

/// Bug 1a: In `PendingStreamItems::ManyDetached` (`stream_items.rs:761-843`),
/// mixed detached (item 0) + multi-pending (item 1) emitted item 1's error
/// BEFORE item 0's detached completion error, diverging from non-streamed
/// `execute` (`complete.rs::finalize_list_mixed_detached`) and `on_general`.
#[tokio::test]
async fn many_detached_mixed_stream_error_order_matches_execute() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { items: [Item] }
            type Item { id: ID a: String b: String }
            ",
        )
        .incremental_delivery(true)
        .async_resolver("Item", "a", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("?")
                .to_owned();
            async move { Err(FieldError::new(format!("err-a-{id}"))) }
        })
        .resolver_impl("Item", "b", SyncOnIdAsyncOtherwise { sync_id: "0" })
        .build()
        .expect("valid schema");

    let root = r#"{"items": [{"id": "0"}, {"id": "1"}]}"#;

    // 1. Initial streamed prefix (`initialCount: 9` > list length): must match
    // `execute` and `on_general` byte-for-byte, including error order (`err-a-0` before `err-a-1`).
    let stream_query = "{ items @stream(initialCount: 9) { id a b } }";
    let plain_query = stream_query.replace("@stream(initialCount: 9)", "                        ");

    let (fast, probe) = run_stream_payloads(&schema, stream_query, root, false, None).await;
    let (general, _) = run_stream_payloads(&schema, stream_query, root, true, None).await;
    assert!(
        probe.taken(FastPath::CompiledItems) > 0,
        "expected CompiledItems fast path to run"
    );

    let mut plain_req = ExecutionRequest::new(plain_query);
    plain_req.root_value = Value::from_json(root).expect("valid root json");
    let plain_json = execute(&schema, plain_req).await.to_json_string();

    assert_eq!(
        fast,
        vec![plain_json.clone()],
        "streamed fast path error order must match non-streamed execute"
    );
    assert_eq!(
        fast, general,
        "streamed fast path must match general incremental path"
    );

    // 2. Subsequent streamed batch (`initialCount: 0`, async stream yielding 2 items
    // in one batch? With Sync source `initialCount: 0` emits 1 item per batch, so
    // also test `initialCount: 2` with 3 items where items 0..2 are initial and
    // verify reverse order where item 0 is multi-pending and item 1 is detached).
    let rev_schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { items: [Item] }
            type Item { id: ID a: String b: String }
            ",
        )
        .incremental_delivery(true)
        .async_resolver("Item", "a", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("?")
                .to_owned();
            async move { Err(FieldError::new(format!("err-a-{id}"))) }
        })
        .resolver_impl("Item", "b", SyncOnIdAsyncOtherwise { sync_id: "1" })
        .build()
        .expect("valid schema");

    let (fast_rev, _) = run_stream_payloads(&rev_schema, stream_query, root, false, None).await;
    let (general_rev, _) = run_stream_payloads(&rev_schema, stream_query, root, true, None).await;
    assert_eq!(fast_rev, general_rev);
}

/// Bug 1b: In `PendingStreamItems::ManyDetached` (`stream_items.rs:761-843`),
/// mixed detached (item 0) + multi-pending (item 1) blocked item 0's
/// `complete_detached_field_step` and Stage-2 child `DataLoader` load until
/// item 1 finished completely, splitting what should be a single coalesced
/// child `DataLoader` wave into two separate waves.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn many_detached_mixed_stream_coalesces_stage2_dataloader_waves() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { items: [Item!]! }
            type Item { id: ID! child: Child! extra: String }
            type Child { cid: ID! label: String! }
            ",
        )
        .incremental_delivery(true)
        .async_resolver("Item", "child", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("?")
                .to_owned();
            let reg = Arc::clone(
                ctx.data
                    .get::<Arc<LoaderRegistry>>()
                    .expect("registry in data"),
            );
            async move {
                let loader = reg.get::<ChildObjLoader>().expect("child loader");
                loader
                    .load(id)
                    .await
                    .map(|opt| opt.unwrap_or(Value::Null))
                    .map_err(FieldError::new)
            }
        })
        .resolver_impl("Item", "extra", SyncOnIdAsyncOtherwise { sync_id: "0" })
        .async_resolver("Child", "label", |ctx| {
            let cid = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("cid"))
                .and_then(Value::as_str)
                .unwrap_or("?")
                .to_owned();
            let reg = Arc::clone(
                ctx.data
                    .get::<Arc<LoaderRegistry>>()
                    .expect("registry in data"),
            );
            async move {
                let loader = reg.get::<LabelLoader>().expect("label loader");
                loader
                    .load(cid)
                    .await
                    .map(|opt| opt.map_or(Value::Null, Value::from))
                    .map_err(FieldError::new)
            }
        })
        .build()
        .expect("valid schema");

    let root = r#"{"items": [{"id": "0"}, {"id": "1"}]}"#;

    // Baseline: non-streamed `execute` coalesces both items' `Child.label` loads into 1 wave.
    let exec_child_batches = Arc::new(AtomicUsize::new(0));
    let exec_label_batches = Arc::new(AtomicUsize::new(0));
    let exec_label_sizes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let exec_registry = Arc::new(
        LoaderRegistry::new()
            .loader(DataLoader::new(ChildObjLoader {
                batch_calls: Arc::clone(&exec_child_batches),
            }))
            .loader(DataLoader::new(LabelLoader {
                batch_calls: Arc::clone(&exec_label_batches),
                batch_sizes: Arc::clone(&exec_label_sizes),
            })),
    );
    let mut exec_req = ExecutionRequest::new("{ items { id extra child { cid label } } }");
    exec_req.root_value = Value::from_json(root).expect("valid root json");
    exec_req.data.insert(Arc::clone(&exec_registry));
    exec_req = exec_req.dispatcher(Arc::new(LocalDispatcher(exec_registry)));
    let exec_resp = execute(&schema, exec_req).await;
    assert!(exec_resp.errors.is_empty(), "{:?}", exec_resp.errors);
    assert_eq!(exec_child_batches.load(Ordering::SeqCst), 1);
    assert_eq!(
        exec_label_batches.load(Ordering::SeqCst),
        1,
        "non-streamed execute coalesces Stage-2 child loads into 1 wave"
    );
    assert_eq!(*exec_label_sizes.lock().expect("lock"), vec![2]);

    // Streamed fast path: MUST also coalesce both items' `Child.label` loads into 1 wave!
    let stream_child_batches = Arc::new(AtomicUsize::new(0));
    let stream_label_batches = Arc::new(AtomicUsize::new(0));
    let stream_label_sizes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let stream_reg = Arc::new(
        LoaderRegistry::new()
            .loader(DataLoader::new(ChildObjLoader {
                batch_calls: Arc::clone(&stream_child_batches),
            }))
            .loader(DataLoader::new(LabelLoader {
                batch_calls: Arc::clone(&stream_label_batches),
                batch_sizes: Arc::clone(&stream_label_sizes),
            })),
    );
    let (payloads, probe) = run_stream_payloads(
        &schema,
        "{ items @stream(initialCount: 9) { id extra child { cid label } } }",
        root,
        false,
        Some(stream_reg),
    )
    .await;
    assert!(probe.taken(FastPath::CompiledItems) > 0);
    assert_eq!(payloads, vec![exec_resp.to_json_string()]);
    assert_eq!(stream_child_batches.load(Ordering::SeqCst), 1);
    assert_eq!(
        stream_label_batches.load(Ordering::SeqCst),
        1,
        "streamed ManyDetached must coalesce Stage-2 child loads with pending items into 1 wave (got sizes: {:?})",
        *stream_label_sizes.lock().expect("lock")
    );
    assert_eq!(*stream_label_sizes.lock().expect("lock"), vec![2]);
}

fn build_cancel_stage2_schema(
    serialize_calls: &Arc<AtomicUsize>,
    include_mixed_extra: bool,
) -> Schema {
    let mut builder = SchemaBuilder::new()
        .add_sdl(
            r"
            scalar TrackedTag
            type Query { items: [Item!]! }
            type Item { id: ID! tag: TrackedTag! extra: String }
            ",
        )
        .incremental_delivery(true)
        .scalar_coercer(
            "TrackedTag",
            TrackedScalar {
                serialize_calls: Arc::clone(serialize_calls),
            },
        )
        .async_resolver("Item", "tag", |ctx| {
            let cancel = ctx.cancellation().cloned();
            async move {
                // Stay inside this poll until the request deadline lapses so
                // `ctx.is_cancelled()` is guaranteed `true` right as Stage 1
                // returns `Poll::Ready` before `TimeoutFuture` regains control.
                if let Some(cancel) = cancel {
                    let guard = std::time::Instant::now();
                    while !cancel.is_cancelled() && guard.elapsed() < Duration::from_secs(2) {
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    assert!(
                        cancel.is_cancelled(),
                        "expected request cancellation to latch"
                    );
                }
                Ok(Value::from("tag-value"))
            }
        });
    if include_mixed_extra {
        builder = builder.resolver_impl("Item", "extra", SyncOnIdAsyncOtherwise { sync_id: "0" });
    }
    builder.build().expect("valid schema")
}

/// Bug 2a: `finalize_list_detached` (`complete.rs:1999-2051`) must check
/// `ctx.is_cancelled()` after Stage 1 (`detached_futs`) resolves and abort
/// BEFORE running `complete_detached_field_step` (Stage 2) across items.
#[tokio::test]
async fn finalize_list_detached_checks_cancellation_before_stage2() {
    let serialize_calls = Arc::new(AtomicUsize::new(0));
    let schema = build_cancel_stage2_schema(&serialize_calls, false);

    // Pure detached (2 items)
    let mut req =
        ExecutionRequest::new("{ items { id tag } }").timeout(Some(Duration::from_millis(80)));
    req.root_value =
        Value::from_json(r#"{"items": [{"id": "0"}, {"id": "1"}]}"#).expect("valid json");
    let resp = execute(&schema, req).await;
    assert!(is_timeout_response(&resp), "expected timeout, got {resp:?}");
    assert_eq!(
        serialize_calls.load(Ordering::SeqCst),
        0,
        "finalize_list_detached must not run Stage 2 complete_detached_field_step after cancellation"
    );

    // Single detached (1 item)
    serialize_calls.store(0, Ordering::SeqCst);
    let mut req1 =
        ExecutionRequest::new("{ items { id tag } }").timeout(Some(Duration::from_millis(80)));
    req1.root_value = Value::from_json(r#"{"items": [{"id": "0"}]}"#).expect("valid json");
    let resp1 = execute(&schema, req1).await;
    assert!(
        is_timeout_response(&resp1),
        "expected timeout, got {resp1:?}"
    );
    assert_eq!(
        serialize_calls.load(Ordering::SeqCst),
        0,
        "single-item finalize_list_detached must not run Stage 2 after cancellation"
    );
}

/// Bug 2b: `finalize_list_mixed_detached` (`complete.rs:1941-1948`) must check
/// `ctx.is_cancelled()` after a detached item's Stage 1 resolves before running
/// `complete_detached_field_step`.
#[tokio::test]
async fn finalize_list_mixed_detached_checks_cancellation_before_stage2() {
    let serialize_calls = Arc::new(AtomicUsize::new(0));
    let schema = build_cancel_stage2_schema(&serialize_calls, true);

    let mut req = ExecutionRequest::new("{ items { id tag extra } }")
        .timeout(Some(Duration::from_millis(80)));
    req.root_value =
        Value::from_json(r#"{"items": [{"id": "0"}, {"id": "1"}]}"#).expect("valid json");
    let resp = execute(&schema, req).await;
    assert!(is_timeout_response(&resp), "expected timeout, got {resp:?}");
    assert_eq!(
        serialize_calls.load(Ordering::SeqCst),
        0,
        "finalize_list_mixed_detached must not run Stage 2 after cancellation"
    );
}

/// Bug 2c: `await_stream_items_pending` (`stream_items.rs:719-727` `OneDetached`
/// and `stream_items.rs:805-874` `ManyDetached` pure + mixed) must check
/// `ctx.is_cancelled()` after Stage 1 resolves before running Stage 2
/// `complete_detached_field_step`.
#[tokio::test]
async fn await_stream_items_pending_checks_cancellation_before_stage2() {
    let serialize_calls = Arc::new(AtomicUsize::new(0));
    let schema = build_cancel_stage2_schema(&serialize_calls, false);

    // 1. `OneDetached` (1 item)
    let mut req_one = ExecutionRequest::new("{ items @stream(initialCount: 2) { id tag } }")
        .timeout(Some(Duration::from_millis(80)));
    req_one.root_value = Value::from_json(r#"{"items": [{"id": "0"}]}"#).expect("valid json");
    let outcome_one = execute_incremental(&schema, req_one).await;
    match outcome_one {
        Err(resp) => assert!(is_timeout_response(&resp), "expected timeout, got {resp:?}"),
        Ok(mut stream) => {
            let p = stream.next().await.expect("payload");
            assert!(
                is_timeout_response(&p),
                "expected timeout payload, got {p:?}"
            );
        }
    }
    assert_eq!(
        serialize_calls.load(Ordering::SeqCst),
        0,
        "OneDetached must not run Stage 2 after cancellation"
    );

    // 2. `ManyDetached` pure detached (2 items)
    serialize_calls.store(0, Ordering::SeqCst);
    let mut req_many = ExecutionRequest::new("{ items @stream(initialCount: 2) { id tag } }")
        .timeout(Some(Duration::from_millis(80)));
    req_many.root_value =
        Value::from_json(r#"{"items": [{"id": "0"}, {"id": "1"}]}"#).expect("valid json");
    let outcome_many = execute_incremental(&schema, req_many).await;
    match outcome_many {
        Err(resp) => assert!(is_timeout_response(&resp), "expected timeout, got {resp:?}"),
        Ok(mut stream) => {
            let p = stream.next().await.expect("payload");
            assert!(
                is_timeout_response(&p),
                "expected timeout payload, got {p:?}"
            );
        }
    }
    assert_eq!(
        serialize_calls.load(Ordering::SeqCst),
        0,
        "ManyDetached (pure) must not run Stage 2 after cancellation"
    );

    // 3. `ManyDetached` mixed (item 0 detached, item 1 multi-pending)
    serialize_calls.store(0, Ordering::SeqCst);
    let mixed_schema = build_cancel_stage2_schema(&serialize_calls, true);
    let mut req_mixed =
        ExecutionRequest::new("{ items @stream(initialCount: 2) { id tag extra } }")
            .timeout(Some(Duration::from_millis(80)));
    req_mixed.root_value =
        Value::from_json(r#"{"items": [{"id": "0"}, {"id": "1"}]}"#).expect("valid json");
    let outcome_mixed = execute_incremental(&mixed_schema, req_mixed).await;
    match outcome_mixed {
        Err(resp) => assert!(is_timeout_response(&resp), "expected timeout, got {resp:?}"),
        Ok(mut stream) => {
            let p = stream.next().await.expect("payload");
            assert!(
                is_timeout_response(&p),
                "expected timeout payload, got {p:?}"
            );
        }
    }
    assert_eq!(
        serialize_calls.load(Ordering::SeqCst),
        0,
        "ManyDetached (mixed) must not run Stage 2 after cancellation"
    );
}

/// Verifies non-null bubbling, `first_failed` truncation, and
/// `ResultSlot::Discarded` safety (`ObjectResult::Bubbled`) on mixed detached + pending streamed lists
/// match non-streamed `execute` and `on_general`.
#[tokio::test]
async fn many_detached_mixed_stream_non_null_bubbling_and_discarded_slot() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { items: [Item!] }
            type Item { id: ID nn: String! a: String b: String }
            ",
        )
        .incremental_delivery(true)
        .async_resolver("Item", "a", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("?")
                .to_owned();
            async move { Ok(Value::from(format!("a-{id}"))) }
        })
        .resolver_impl("Item", "b", SyncOnIdAsyncOtherwise { sync_id: "0" })
        .build()
        .expect("valid schema");

    // Item 0 has `nn: null` (pre-bubbled -> `ObjectResult::Bubbled`, `ResultSlot::Discarded`),
    // while `a` is detached and `b` is sync (`OneDetached`). Item 1 is multi-pending (`Pending`).
    let root = r#"{"items": [{"id": "0", "nn": null}, {"id": "1", "nn": "ok"}]}"#;
    let stream_query = "{ items @stream(initialCount: 9) { id nn a b } }";
    let plain_query = stream_query.replace("@stream(initialCount: 9)", "                        ");

    let (fast, probe) = run_stream_payloads(&schema, stream_query, root, false, None).await;
    let (general, _) = run_stream_payloads(&schema, stream_query, root, true, None).await;
    assert!(probe.taken(FastPath::CompiledItems) > 0);

    let mut plain_req = ExecutionRequest::new(plain_query);
    plain_req.root_value = Value::from_json(root).expect("valid json");
    let plain_json = execute(&schema, plain_req).await.to_json_string();

    assert_eq!(fast, vec![plain_json]);
    assert_eq!(fast, general);
}
