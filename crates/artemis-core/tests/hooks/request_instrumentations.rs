//! Regression tests for `ExecutionRequest` dual instrumentation storage,
//! `PhaseMasks` bit-index alignment, and zero-instrumentation vs instrumented parity.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use artemis_core::{
    ExecuteAction, ExecuteContext, ExecutionInfo, ExecutionRequest, ExecutionResponse,
    Instrumentation, InstrumentationPhases, MaxDepthInstrumentation, NextExecute, RequestAction,
    RequestContext, RequestEndContext, Schema, SchemaBuilder, Value, execute, execute_document,
    execute_incremental, subscribe, subscription,
};

fn test_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                a: String
                nested: Nested
            }
            type Nested {
                leaf: String
            }
            type Subscription {
                ticks: String
            }
            ",
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "a", |_| Ok(Value::from("ok")))
        .sync_resolver("Query", "nested", |_| {
            Ok(Value::object([("leaf", Value::from("deep"))]))
        })
        .sync_subscription("Subscription", "ticks", |_| {
            Ok(subscription::event_stream(subscription::iter([Ok(
                Value::from("t1"),
            )])))
        })
        .sync_resolver("Subscription", "ticks", |ctx| Ok(ctx.parent.clone()))
        .build()
        .unwrap()
}

/// Hook declaring ONLY `VALIDATE`, recording every phase invocation to catch
/// both silent bypasses and shifted-bitmask invocations of undeclared phases.
struct SharedValidateOnly {
    validate_starts: AtomicUsize,
    unexpected_request_starts: AtomicUsize,
    unexpected_request_ends: AtomicUsize,
    unexpected_execute_starts: AtomicUsize,
    unexpected_execute_ends: AtomicUsize,
    order_log: Option<Arc<Mutex<Vec<&'static str>>>>,
    label: &'static str,
}

impl SharedValidateOnly {
    fn new(label: &'static str, order_log: Option<Arc<Mutex<Vec<&'static str>>>>) -> Self {
        Self {
            validate_starts: AtomicUsize::new(0),
            unexpected_request_starts: AtomicUsize::new(0),
            unexpected_request_ends: AtomicUsize::new(0),
            unexpected_execute_starts: AtomicUsize::new(0),
            unexpected_execute_ends: AtomicUsize::new(0),
            order_log,
            label,
        }
    }
}

impl Instrumentation for SharedValidateOnly {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::VALIDATE
    }

    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.unexpected_request_starts
            .fetch_add(1, Ordering::SeqCst);
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        _ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        self.unexpected_request_ends.fetch_add(1, Ordering::SeqCst);
    }

    fn on_validate_start(&self, _schema: &Schema, _document: &artemis_parser::Document) {
        self.validate_starts.fetch_add(1, Ordering::SeqCst);
        if let Some(log) = &self.order_log {
            log.lock().unwrap().push(self.label);
        }
    }

    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.unexpected_execute_starts
            .fetch_add(1, Ordering::SeqCst);
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.unexpected_execute_ends.fetch_add(1, Ordering::SeqCst);
    }
}

/// Hook declaring `REQUEST | EXECUTE` (or `EXECUTE` only) that verifies its
/// own `RequestStates` slot and phase callbacks run properly.
struct OwnedReqExecHook {
    phases: InstrumentationPhases,
    request_starts: AtomicUsize,
    request_ends: AtomicUsize,
    execute_starts: AtomicUsize,
    execute_ends: AtomicUsize,
    saw_own_state_in_execute: AtomicUsize,
    saw_own_state_in_request_end: AtomicUsize,
}

impl OwnedReqExecHook {
    fn new(phases: InstrumentationPhases) -> Self {
        Self {
            phases,
            request_starts: AtomicUsize::new(0),
            request_ends: AtomicUsize::new(0),
            execute_starts: AtomicUsize::new(0),
            execute_ends: AtomicUsize::new(0),
            saw_own_state_in_execute: AtomicUsize::new(0),
            saw_own_state_in_request_end: AtomicUsize::new(0),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct OwnedMarker(u32);

impl Instrumentation for OwnedReqExecHook {
    fn phases(&self) -> InstrumentationPhases {
        self.phases
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        self.request_starts.fetch_add(1, Ordering::SeqCst);
        ctx.set_state(OwnedMarker(42));
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        self.request_ends.fetch_add(1, Ordering::SeqCst);
        if ctx.state::<OwnedMarker>() == Some(&OwnedMarker(42)) {
            self.saw_own_state_in_request_end
                .fetch_add(1, Ordering::SeqCst);
        }
    }

    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.execute_starts.fetch_add(1, Ordering::SeqCst);
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        if ctx.state::<OwnedMarker>() == Some(&OwnedMarker(42)) {
            self.saw_own_state_in_execute.fetch_add(1, Ordering::SeqCst);
        }
        ExecuteAction::future(next.run(ctx))
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.execute_ends.fetch_add(1, Ordering::SeqCst);
    }
}

/// Bug 1: pushing directly to `req.instrumentations` after
/// `with_shared_instrumentations` must NEVER drop the shared hooks
/// (e.g. `MaxDepthInstrumentation`) on any entry point.
#[tokio::test]
async fn shared_security_hook_is_not_dropped_after_direct_push_on_all_entries() {
    let schema = test_schema();
    let depth_guard: Arc<dyn Instrumentation> = Arc::new(MaxDepthInstrumentation::new(1));
    let shared: Arc<[Arc<dyn Instrumentation>]> = Arc::from([depth_guard]);
    let noop_owned: Arc<dyn Instrumentation> = Arc::new(SharedValidateOnly::new("O", None));

    let make_req = |query: &str| {
        let mut req = ExecutionRequest::new(query).shared_instrumentations(Arc::clone(&shared));
        req.instrumentations.push(Arc::clone(&noop_owned));
        req
    };

    // 1. execute
    let resp = execute(&schema, make_req("{ nested { leaf } }")).await;
    assert!(
        !resp.errors.is_empty(),
        "execute must not bypass shared MaxDepthInstrumentation when req.instrumentations is pushed"
    );

    // 2. execute_document (borrows &ExecutionRequest)
    let doc = crate::common::parse("{ nested { leaf } }");
    let req_doc = make_req("{ nested { leaf } }");
    let resp_doc = execute_document(&schema, &doc, &req_doc).await;
    assert!(
        !resp_doc.errors.is_empty(),
        "execute_document must not bypass shared MaxDepthInstrumentation when req.instrumentations is pushed"
    );

    // 3. subscribe
    let sub_res = subscribe(&schema, make_req("{ nested { leaf } }")).await;
    assert!(
        sub_res.is_err(),
        "subscribe must not bypass shared MaxDepthInstrumentation when req.instrumentations is pushed"
    );

    // 4. execute_incremental
    let inc_res =
        execute_incremental(&schema, make_req("{ ... @defer { nested { leaf } } }")).await;
    assert!(
        inc_res.is_err(),
        "execute_incremental must not bypass shared MaxDepthInstrumentation when req.instrumentations is pushed"
    );
}

/// Bug 2: pushing a `REQUEST | EXECUTE` hook onto `req.instrumentations`
/// after `with_shared_instrumentations` must NOT shift `PhaseMasks` bit
/// indices onto the shared hook or corrupt `RequestStates`.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn split_storage_does_not_shift_phase_masks_or_corrupt_request_states() {
    let schema = test_schema();

    // Test across execute, execute_document, subscribe, and execute_incremental.
    for mode in ["execute", "execute_document", "subscribe", "incremental"] {
        let shared_hook = Arc::new(SharedValidateOnly::new("S", None));
        let owned_hook = Arc::new(OwnedReqExecHook::new(
            InstrumentationPhases::REQUEST.union(InstrumentationPhases::EXECUTE),
        ));
        let shared: Arc<[Arc<dyn Instrumentation>]> =
            Arc::from([shared_hook.clone() as Arc<dyn Instrumentation>]);

        let query = match mode {
            "subscribe" => "subscription { ticks }",
            "incremental" => "{ a ... @defer { nested { leaf } } }",
            _ => "{ a }",
        };
        let mut req = ExecutionRequest::new(query).shared_instrumentations(shared);
        req.instrumentations.push(owned_hook.clone());

        match mode {
            "execute" => {
                let resp = execute(&schema, req).await;
                assert!(resp.errors.is_empty(), "{mode}: {:?}", resp.errors);
            }
            "execute_document" => {
                let doc = crate::common::parse(query);
                let resp = execute_document(&schema, &doc, &req).await;
                assert!(resp.errors.is_empty(), "{mode}: {:?}", resp.errors);
            }
            "subscribe" => {
                let mut stream = subscribe(&schema, req)
                    .await
                    .expect("subscribe should succeed");
                let first = stream.next().await.expect("one event");
                assert!(first.errors.is_empty(), "{mode}: {:?}", first.errors);
                assert!(stream.next().await.is_none());
            }
            "incremental" => {
                let mut stream = execute_incremental(&schema, req)
                    .await
                    .expect("incremental should succeed");
                let mut count = 0;
                while let Some(payload) = stream.next().await {
                    assert!(payload.errors.is_empty(), "{mode}: {:?}", payload.errors);
                    count += 1;
                }
                assert!(count >= 1);
            }
            _ => unreachable!(),
        }

        assert_eq!(
            shared_hook.validate_starts.load(Ordering::SeqCst),
            1,
            "{mode}: shared VALIDATE hook must run once"
        );
        assert_eq!(
            shared_hook.unexpected_request_starts.load(Ordering::SeqCst),
            0,
            "{mode}: shared VALIDATE-only hook must NOT receive on_request_start (shifted mask)"
        );
        assert_eq!(
            shared_hook.unexpected_request_ends.load(Ordering::SeqCst),
            0,
            "{mode}: shared VALIDATE-only hook must NOT receive on_request_end (shifted mask)"
        );
        assert_eq!(
            shared_hook.unexpected_execute_starts.load(Ordering::SeqCst),
            0,
            "{mode}: shared VALIDATE-only hook must NOT receive on_execute_start (shifted mask)"
        );
        assert_eq!(
            shared_hook.unexpected_execute_ends.load(Ordering::SeqCst),
            0,
            "{mode}: shared VALIDATE-only hook must NOT receive on_execute_end (shifted mask)"
        );
        assert_eq!(
            owned_hook.request_starts.load(Ordering::SeqCst),
            1,
            "{mode}: owned REQUEST hook must run on_request_start once"
        );
        assert_eq!(
            owned_hook.request_ends.load(Ordering::SeqCst),
            1,
            "{mode}: owned REQUEST hook must run on_request_end once"
        );
        assert!(
            owned_hook.execute_starts.load(Ordering::SeqCst) >= 1,
            "{mode}: owned EXECUTE hook must run on_execute_start"
        );
        assert_eq!(
            owned_hook.execute_starts.load(Ordering::SeqCst),
            owned_hook.execute_ends.load(Ordering::SeqCst),
            "{mode}: owned EXECUTE start/end must balance"
        );
        assert_eq!(
            owned_hook.saw_own_state_in_execute.load(Ordering::SeqCst),
            owned_hook.execute_starts.load(Ordering::SeqCst),
            "{mode}: owned hook must see its own RequestStates slot in execute"
        );
        assert_eq!(
            owned_hook
                .saw_own_state_in_request_end
                .load(Ordering::SeqCst),
            1,
            "{mode}: owned hook must see its own RequestStates slot in on_request_end"
        );
    }
}

/// Bug 2 (non-REQUEST variant): even without `REQUEST`, `subscribe` and
/// `execute_incremental` call `take_owned_instrumentations()` when building
/// `SubInstrumentation` / `OwnedRequestHooks`, which shifted `EXECUTE` masks.
#[tokio::test]
async fn split_storage_without_request_phase_does_not_shift_stream_masks() {
    let schema = test_schema();
    for mode in ["subscribe", "incremental"] {
        let shared_hook = Arc::new(SharedValidateOnly::new("S", None));
        let owned_hook = Arc::new(OwnedReqExecHook::new(InstrumentationPhases::EXECUTE));
        let shared: Arc<[Arc<dyn Instrumentation>]> =
            Arc::from([shared_hook.clone() as Arc<dyn Instrumentation>]);

        let query = if mode == "subscribe" {
            "subscription { ticks }"
        } else {
            "{ a ... @defer { nested { leaf } } }"
        };
        let mut req = ExecutionRequest::new(query).shared_instrumentations(shared);
        req.instrumentations.push(owned_hook.clone());

        let mut stream = if mode == "subscribe" {
            subscribe(&schema, req).await.unwrap()
        } else {
            execute_incremental(&schema, req).await.unwrap()
        };
        while let Some(resp) = stream.next().await {
            assert!(resp.errors.is_empty(), "{mode}: {:?}", resp.errors);
        }

        assert_eq!(
            shared_hook.validate_starts.load(Ordering::SeqCst),
            1,
            "{mode}"
        );
        assert_eq!(
            shared_hook.unexpected_execute_starts.load(Ordering::SeqCst),
            0,
            "{mode}: shared VALIDATE-only hook must NOT receive on_execute_start"
        );
        assert!(
            owned_hook.execute_starts.load(Ordering::SeqCst) >= 1,
            "{mode}: owned EXECUTE hook must run"
        );
        assert_eq!(
            owned_hook.execute_starts.load(Ordering::SeqCst),
            owned_hook.execute_ends.load(Ordering::SeqCst),
            "{mode}"
        );
    }
}

/// Bug 2b: calling `with_instrumentation` or `with_shared_instrumentations`
/// after a split (`with_shared_instrumentations` + `req.instrumentations.push`)
/// must preserve canonical `[shared..., owned..., added...]` registration order.
#[tokio::test]
async fn builder_after_split_preserves_canonical_onion_order() {
    let schema = test_schema();
    let log = Arc::new(Mutex::new(Vec::new()));
    let s: Arc<dyn Instrumentation> = Arc::new(SharedValidateOnly::new("S", Some(log.clone())));
    let o: Arc<dyn Instrumentation> = Arc::new(SharedValidateOnly::new("O", Some(log.clone())));
    let x: Arc<dyn Instrumentation> = Arc::new(SharedValidateOnly::new("X", Some(log.clone())));

    let mut req = ExecutionRequest::new("{ a }").shared_instrumentations(Arc::from([s]));
    req.instrumentations.push(o);
    let req = req.instrumentation(x);

    let resp = execute(&schema, req).await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(*log.lock().unwrap(), vec!["S", "O", "X"]);

    // Same check for `with_shared_instrumentations` called after a split.
    let log2 = Arc::new(Mutex::new(Vec::new()));
    let s2: Arc<dyn Instrumentation> = Arc::new(SharedValidateOnly::new("S", Some(log2.clone())));
    let o2: Arc<dyn Instrumentation> = Arc::new(SharedValidateOnly::new("O", Some(log2.clone())));
    let x2: Arc<dyn Instrumentation> = Arc::new(SharedValidateOnly::new("X", Some(log2.clone())));

    let mut req2 = ExecutionRequest::new("{ a }").shared_instrumentations(Arc::from([s2]));
    req2.instrumentations.push(o2);
    let req2 = req2.shared_instrumentations(Arc::from([x2]));

    let resp2 = execute(&schema, req2).await;
    assert!(resp2.errors.is_empty(), "{:?}", resp2.errors);
    assert_eq!(*log2.lock().unwrap(), vec!["S", "O", "X"]);
}

/// Bug 3 (`subscription.rs:1706`): an incremental query routed via
/// `subscribe` whose `REQUEST` hook returns `Skip` (leaving
/// `!has_active_request`) must pass `started = 0` to `response_stream` and
/// never invoke `on_request_end` or `on_request_cancelled` (including with
/// >64 hooks where `slot_has_phase` uses the slice fallback).
#[tokio::test]
async fn subscribe_incremental_skipped_request_hook_does_not_close_hooks() {
    struct SkipRequest {
        starts: AtomicUsize,
        ends: AtomicUsize,
        cancels: AtomicUsize,
    }

    impl Instrumentation for SkipRequest {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::REQUEST
        }

        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            self.starts.fetch_add(1, Ordering::SeqCst);
            RequestAction::Skip
        }

        fn on_request_end(
            &self,
            _ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.ends.fetch_add(1, Ordering::SeqCst);
        }

        fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
            self.cancels.fetch_add(1, Ordering::SeqCst);
        }
    }

    let schema = test_schema();
    for extra_count in [0usize, 65] {
        let skip = Arc::new(SkipRequest {
            starts: AtomicUsize::new(0),
            ends: AtomicUsize::new(0),
            cancels: AtomicUsize::new(0),
        });
        let mut req = ExecutionRequest::new("{ a ... @defer { nested { leaf } } }")
            .instrumentation(skip.clone());
        for _ in 0..extra_count {
            req.instrumentations
                .push(Arc::new(SharedValidateOnly::new("E", None)));
        }
        let mut stream = subscribe(&schema, req)
            .await
            .expect("subscribe incremental should succeed");
        let mut payloads = 0;
        while let Some(resp) = stream.next().await {
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);
            payloads += 1;
        }
        assert!(payloads >= 1);
        assert_eq!(skip.starts.load(Ordering::SeqCst), 1);
        assert_eq!(skip.ends.load(Ordering::SeqCst), 0);
        assert_eq!(skip.cancels.load(Ordering::SeqCst), 0);
    }
}

// ---------------------------------------------------------------------------
// Executor mode split (ef34258): the zero-instrumentation fast path and the
// instrumented path must produce identical responses.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn instrumented_and_uninstrumented_execution_agree() {
    use std::sync::Arc;

    use artemis_core::{ExecutionRequest, FieldError, Instrumentation, OrderedMap, execute};

    struct Noop;
    impl Instrumentation for Noop {}

    let schema = SchemaBuilder::new()
        .add_sdl(
            r#"
            "desc" type Query { a: Int, items: [Item!]!, slow: Item, boom: Int!, list: [[Int]] }
            interface Node { id: ID! }
            type Item implements Node { id: ID!, name: String, bad: String!, child: Item, slowName: String }
            type Mutation { m1: Int, m2: Item! }
            enum E { X Y @deprecated(reason: "r") }
            input In { a: Int = 3, e: E }
            "#,
        )
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                Value::object([("id", Value::from("1")), ("name", Value::from("one"))]),
                Value::object([("id", Value::from("2"))]),
            ]))
        })
        .async_resolver("Query", "slow", |_| async {
            Ok(Value::object([("id", Value::from("s"))]))
        })
        .sync_resolver("Query", "boom", |_| Err(FieldError::new("boom")))
        .async_resolver("Item", "slowName", |_| async { Ok(Value::from("sn")) })
        .sync_resolver("Query", "list", |_| {
            Ok(Value::List(vec![Value::List(vec![Value::Int(1), Value::Null])]))
        })
        .async_resolver("Mutation", "m1", |_| async { Ok(Value::Int(1)) })
        .async_resolver("Mutation", "m2", |_| async { Ok(Value::Null) })
        .build()
        .unwrap();

    let cases: &[(&str, bool)] = &[
        (artemis_bench::corpora::graphql::INTROSPECTION_QUERY, true),
        ("{ __typename a }", true),
        (
            "{ __schema { queryType { name } t: types { name kind } description } }",
            true,
        ),
        (
            r#"{ __type(name: "Item") { name fields { name type { kind ofType { name kind } } } interfaces { name } } }"#,
            true,
        ),
        (
            r#"{ __type(name: "E") { enumValues(includeDeprecated: true) { name isDeprecated deprecationReason } } }"#,
            true,
        ),
        (
            r#"{ __type(name: "In") { inputFields { name defaultValue type { name } } } }"#,
            true,
        ),
        (r#"{ __type(name: "Nope") { name } }"#, true),
        (
            "query($n: String!) { __type(name: $n) { name __typename } }",
            true,
        ),
        ("{ items { id name bad __typename } }", true),
        (
            "{ items { id slowName child { id } } slow { id slowName } }",
            true,
        ),
        ("{ boom a }", true),
        ("{ list }", true),
        (
            "{ a unknownField __schema { unknown queryType { name } } }",
            false,
        ),
        (r#"{ __type(name: "Item", extra: 1) { name } }"#, false),
        ("mutation { m1 m2 { id } }", true),
        (
            "{ x: __typename ...F } fragment F on Query { __typename a }",
            true,
        ),
        ("{ __schema { __typename queryType { __typename } } }", true),
    ];
    for &(query, validate) in cases {
        let mut vars = OrderedMap::new();
        vars.insert("n".to_owned(), Value::from("Item"));
        let request = || {
            ExecutionRequest::new(query)
                .validate(validate)
                .variables(vars.clone())
        };
        let plain = execute(&schema, request()).await;
        let instrumented = execute(&schema, request().instrumentation(Arc::new(Noop))).await;
        assert_eq!(
            plain.to_json_string(),
            instrumented.to_json_string(),
            "modes disagree for {query}"
        );
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn on_request_start_extensions_mut_visible_in_resolve_context() {
    use artemis_core::{
        AsyncFnResolver, OrderedMap, OwnedResolveContext, ResolveContext, ResolveFuture,
        SchemaBuilder, SyncSubscriber, execute_document, execute_incremental, subscribe,
        subscription,
    };

    struct RewriteExtensions {
        skip: bool,
    }

    impl Instrumentation for RewriteExtensions {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::REQUEST
        }

        fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
            let exts = ctx.extensions_mut();
            exts.insert("added".to_owned(), Value::from("from-hook"));
            exts.insert("modified".to_owned(), Value::from("rewritten"));
            exts.shift_remove("removed");
            if self.skip {
                RequestAction::Skip
            } else {
                RequestAction::Continue
            }
        }
    }

    struct OwnedExtResolver;
    impl artemis_core::FieldResolver for OwnedExtResolver {
        fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            let summary = summarize_extensions(ctx.extensions());
            ResolveFuture::ready(Ok(Value::from(summary)))
        }

        fn resolve_owned<'a>(
            &'a self,
            ctx: &mut Option<OwnedResolveContext<'a>>,
        ) -> Option<ResolveFuture<'a>> {
            let owned = ctx.take()?;
            Some(ResolveFuture::pending_value(async move {
                tokio::task::yield_now().await;
                Ok(Value::from(summarize_extensions(owned.extensions())))
            }))
        }
    }

    fn summarize_extensions(exts: &OrderedMap<String, Value>) -> String {
        let get = |k: &str| exts.get(k).and_then(Value::as_str).unwrap_or("none");
        format!(
            "added={};modified={};removed={};kept={}",
            get("added"),
            get("modified"),
            get("removed"),
            get("kept")
        )
    }

    let mut schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                syncExt: String!
                asyncExt: String!
                ownedExt: String!
            }
            type Subscription {
                subExt: String!
            }
            ",
        )
        .incremental_delivery(true)
        .build()
        .expect("valid schema");
    schema
        .resolvers_mut()
        .register_sync_resolver("Query", "syncExt", |ctx| {
            Ok(Value::from(summarize_extensions(ctx.extensions())))
        });
    schema.resolvers_mut().register_resolver_impl(
        "Query",
        "asyncExt",
        AsyncFnResolver(|ctx: ResolveContext<'_>| {
            let summary = summarize_extensions(ctx.extensions());
            async move { Ok(Value::from(summary)) }
        }),
    );
    schema
        .resolvers_mut()
        .register_resolver_impl("Query", "ownedExt", OwnedExtResolver);
    schema.resolvers_mut().register_subscription_impl(
        "Subscription",
        "subExt",
        SyncSubscriber(|ctx: ResolveContext<'_>| {
            let sub_summary = summarize_extensions(ctx.extensions());
            Ok(subscription::event_stream(subscription::iter([Ok(
                Value::from(sub_summary),
            )])))
        }),
    );
    schema
        .resolvers_mut()
        .register_sync_resolver("Subscription", "subExt", |ctx| {
            let parent = ctx.parent.as_str().unwrap_or("missing");
            let event_summary = summarize_extensions(ctx.extensions());
            Ok(Value::from(format!("sub:{parent}|event:{event_summary}")))
        });

    let schema = Arc::new(schema);
    let expected = "added=from-hook;modified=rewritten;removed=none;kept=original";

    let make_exts = || {
        let mut exts = OrderedMap::new();
        exts.insert("modified".to_owned(), Value::from("before"));
        exts.insert("removed".to_owned(), Value::from("gone"));
        exts.insert("kept".to_owned(), Value::from("original"));
        exts
    };

    // 1. `execute` with both `Continue` and `Skip` hooks (sync, async, and `resolve_owned`).
    for skip in [false, true] {
        let req = ExecutionRequest::new("{ syncExt asyncExt ownedExt }")
            .extensions(make_exts())
            .instrumentation(Arc::new(RewriteExtensions { skip }));
        let resp = execute(&schema, req).await;
        assert!(resp.errors.is_empty(), "skip={skip}: {:?}", resp.errors);
        assert_eq!(
            resp.data,
            Some(Value::object([
                ("syncExt", Value::from(expected)),
                ("asyncExt", Value::from(expected)),
                ("ownedExt", Value::from(expected)),
            ])),
            "skip={skip}"
        );
    }

    // 2. `execute_document` (uses `RequestRefOverrides`).
    let doc = artemis_parser::parse("{ syncExt asyncExt ownedExt }")
        .into_result()
        .unwrap();
    let doc_req = ExecutionRequest::new("")
        .extensions(make_exts())
        .instrumentation(Arc::new(RewriteExtensions { skip: false }));
    let doc_resp = execute_document(&schema, &doc, &doc_req).await;
    assert!(doc_resp.errors.is_empty(), "{:?}", doc_resp.errors);
    assert_eq!(
        doc_resp.data,
        Some(Value::object([
            ("syncExt", Value::from(expected)),
            ("asyncExt", Value::from(expected)),
            ("ownedExt", Value::from(expected)),
        ]))
    );

    // 3. `execute_incremental` (`@defer`).
    let inc_req = ExecutionRequest::new("{ syncExt ... @defer { ownedExt } }")
        .extensions(make_exts())
        .instrumentation(Arc::new(RewriteExtensions { skip: false }));
    let mut inc_stream = execute_incremental(Arc::clone(&schema), inc_req)
        .await
        .expect("incremental");
    let first = inc_stream.next().await.unwrap();
    assert_eq!(
        first.data,
        Some(Value::object([("syncExt", Value::from(expected))]))
    );
    let second = inc_stream.next().await.unwrap();
    let inc_json = second.to_json_string();
    assert!(
        inc_json.contains(expected),
        "deferred payload should see rewritten extensions: {inc_json}"
    );

    // 4. `subscribe` (both subscribe resolver and event resolver).
    let sub_req = ExecutionRequest::new("subscription { subExt }")
        .extensions(make_exts())
        .instrumentation(Arc::new(RewriteExtensions { skip: false }));
    let mut sub_stream = subscribe(Arc::clone(&schema), sub_req)
        .await
        .expect("subscribed");
    let event = sub_stream.next().await.unwrap();
    assert_eq!(
        event.data,
        Some(Value::object([(
            "subExt",
            Value::from(format!("sub:{expected}|event:{expected}"))
        )]))
    );
}
