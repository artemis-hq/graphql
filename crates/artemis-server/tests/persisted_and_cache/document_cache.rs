//! Comprehensive tests for `DocumentCache`:
//! - hit skips parse & validate (observable through hook counts)
//! - miss stores and serves subsequent hits (including varied variables/operationName)
//! - invalid documents (parse error, validation error, depth/complexity error, unvalidated) are not cached
//! - memory bounds (`max_entries`, `max_bytes`, `max_document_bytes`) and `TinyLFU` flood resistance
//! - working-set shift adapts and replaces idle entries
//! - request-dependent validation hooks (`PerRequest`, the default) still reject on a cache hit
//! - outer validators (`index < validated_by`) and built-in `max_depth` still reject on a hit
//! - multi-threaded concurrent access under load
//! - cache disabled via `ServerBuilder::document_cache(None)`
//! - subscriptions and `@defer`/`@stream` incremental delivery use the cache
//! - SHA-256 key API (`get_by_sha256` / `insert_by_sha256`) for persisted operations / APQ

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use artemis_core::sha256::decode_hex;
use artemis_core::{
    DocumentCache, DocumentCacheConfig, DocumentKey, ExecutionRequest, GraphQLError,
    Instrumentation, MaxComplexityInstrumentation, MaxDepthInstrumentation, NextParse,
    NextValidate, ParseContext, ParseResult, Schema, SchemaBuilder, ValidateContext,
    ValidateResult, ValidationCacheability, Value, execute,
};
use artemis_parser as ast;
use artemis_server::{Request, Server, stream};

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

#[derive(Default)]
struct PhaseCounter {
    parse: AtomicUsize,
    validate: AtomicUsize,
    execute: AtomicUsize,
}

impl Instrumentation for PhaseCounter {
    fn validation_cacheability(&self) -> ValidationCacheability {
        ValidationCacheability::DocumentOnly
    }

    fn on_parse_start(&self, _source: &str) {
        self.parse.fetch_add(1, Ordering::SeqCst);
    }

    fn on_validate_start(&self, _schema: &Schema, _document: &ast::Document) {
        self.validate.fetch_add(1, Ordering::SeqCst);
    }

    fn on_execute_start(&self, _info: &artemis_core::ExecutionInfo<'_>) {
        self.execute.fetch_add(1, Ordering::SeqCst);
    }
}

struct Admin;

fn document_selects_introspection(document: &ast::Document) -> bool {
    fn ss_has_introspection(ss: &ast::SelectionSet) -> bool {
        ss.selections.iter().any(|sel| match sel {
            ast::Selection::Field(f) => {
                matches!(f.name.as_str(), "__schema" | "__type")
                    || f.selection_set.as_ref().is_some_and(ss_has_introspection)
            }
            ast::Selection::InlineFragment(i) => ss_has_introspection(&i.selection_set),
            ast::Selection::FragmentSpread(_) => false,
        })
    }
    document.definitions.iter().any(|def| match def {
        ast::Definition::Operation(op) => ss_has_introspection(&op.selection_set),
        ast::Definition::Fragment(f) => ss_has_introspection(&f.selection_set),
        _ => false,
    })
}

/// Request-dependent validation guard: uses the default
/// `ValidationCacheability::PerRequest` (no opt-in required!).
#[derive(Default)]
struct AuthIntrospectionGuard {
    checks: AtomicUsize,
    saw_already_validated: AtomicUsize,
}

impl Instrumentation for AuthIntrospectionGuard {
    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        self.checks.fetch_add(1, Ordering::SeqCst);
        if ctx.already_validated() {
            self.saw_already_validated.fetch_add(1, Ordering::SeqCst);
        }
        let mut res = next.run(ctx);
        if ctx.data.get::<Admin>().is_none() && document_selects_introspection(ctx.document) {
            res.errors
                .push(GraphQLError::new("introspection requires admin"));
        }
        res
    }
}

/// Dynamic policy in `on_validate_end` (defaults to `PerRequest`).
struct DynamicToggleGuard {
    allowed: AtomicBool,
}

impl Instrumentation for DynamicToggleGuard {
    fn on_validate_end(
        &self,
        _schema: &Schema,
        _document: &ast::Document,
        errors: &mut Vec<GraphQLError>,
    ) {
        if !self.allowed.load(Ordering::SeqCst) {
            errors.push(GraphQLError::new("temporarily blocked"));
        }
    }
}

fn base_server_builder() -> artemis_server::ServerBuilder {
    Server::builder()
        .sdl(
            r#"
            type Query {
                hello(name: String = "world"): String!
                slow: String!
                node: Node!
                items(first: Int): [Node!]!
            }
            type Mutation {
                bump(n: Int!): Int!
            }
            type Node {
                value: String!
                child: Node
                items(first: Int): [Node!]!
            }
            type Subscription {
                ticks(count: Int = 2): Int!
            }
            "#,
        )
        .incremental_delivery(true)
        .query("hello", |ctx| {
            let name: String = ctx.arg("name")?;
            Ok(format!("Hello, {name}!"))
        })
        .query("slow", |_| Ok("later".to_owned()))
        .query("node", |_| {
            Ok(Value::object([
                ("value", Value::from("root")),
                (
                    "child",
                    Value::object([
                        ("value", Value::from("mid")),
                        ("child", Value::object([("value", Value::from("leaf"))])),
                    ]),
                ),
            ]))
        })
        .query("items", |_| {
            Ok(Value::List(vec![
                Value::object([("value", Value::from("a"))]),
                Value::object([("value", Value::from("b"))]),
            ]))
        })
        .resolver("Node", "items", |_| Ok(Vec::<Value>::new()))
        .mutation("bump", |ctx| {
            let n: i64 = ctx.arg("n")?;
            Ok(n + 1)
        })
        .subscription("ticks", |ctx| {
            let count: i64 = ctx.arg("count")?;
            Ok(stream::iter(1..=count))
        })
}

// ---------------------------------------------------------------------------
// 1. Hit skips parse & validate; miss stores; variables & operationName vary
// ---------------------------------------------------------------------------

#[tokio::test]
async fn default_server_cache_skips_parse_and_validate_on_hit() {
    let counter = Arc::new(PhaseCounter::default());
    let server = base_server_builder()
        .instrumentation(counter.clone())
        .build()
        .expect("valid server");

    let cache = server.document_cache().expect("cache enabled by default");
    assert!(cache.is_empty());

    let query = "query Greet($n: String) { hello(name: $n) } query Other { slow }";

    // Miss -> parses, validates, stores.
    let r1 = server
        .execute(
            Request::new(query)
                .operation_name("Greet")
                .variable("n", "Ada"),
        )
        .await;
    assert_eq!(r1.to_json_string(), r#"{"data":{"hello":"Hello, Ada!"}}"#);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(counter.execute.load(Ordering::SeqCst), 1);

    let s1 = cache.stats();
    assert_eq!(s1.entries, 1);
    assert_eq!(s1.bytes, query.len());
    assert_eq!(s1.misses, 1);
    assert_eq!(s1.hits, 0);
    assert_eq!(s1.insertions, 1);

    // Hit with different variables -> skips parse & validate.
    let r2 = server
        .execute(
            Request::new(query)
                .operation_name("Greet")
                .variable("n", "Grace"),
        )
        .await;
    assert_eq!(r2.to_json_string(), r#"{"data":{"hello":"Hello, Grace!"}}"#);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(counter.execute.load(Ordering::SeqCst), 2);

    // Hit selecting a different operation in the same cached document.
    let r3 = server
        .execute(Request::new(query).operation_name("Other"))
        .await;
    assert_eq!(r3.to_json_string(), r#"{"data":{"slow":"later"}}"#);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(counter.execute.load(Ordering::SeqCst), 3);

    let s3 = cache.stats();
    assert_eq!(s3.entries, 1);
    assert_eq!(s3.hits, 2);
    assert_eq!(s3.misses, 1);
}

// ---------------------------------------------------------------------------
// 2. Invalid documents are never cached
// ---------------------------------------------------------------------------

#[tokio::test]
async fn invalid_documents_are_not_cached() {
    let counter = Arc::new(PhaseCounter::default());
    let server = base_server_builder()
        .instrumentation(counter.clone())
        .instrumentation(MaxDepthInstrumentation::new(2))
        .instrumentation(MaxComplexityInstrumentation::new(5).list_multiplier(10))
        .build()
        .expect("valid server");
    let cache = server.document_cache().unwrap();

    // 1. Parse error.
    let r = server.execute(Request::new("{ ???")).await;
    assert!(r.data.is_none());
    assert!(cache.is_empty());

    // 2. Schema validation error.
    let r = server.execute(Request::new("{ doesNotExist }")).await;
    assert!(r.data.is_none());
    assert!(cache.is_empty());

    // 3. MaxDepthInstrumentation rejection.
    let deep = "{ node { child { value } } }";
    let r1 = server.execute(Request::new(deep)).await;
    assert!(r1.data.is_none());
    assert!(
        r1.errors[0]
            .message
            .contains("exceeds maximum allowed depth")
    );
    let r2 = server.execute(Request::new(deep)).await;
    assert!(r2.data.is_none());
    assert!(cache.is_empty());

    // 4. MaxComplexityInstrumentation rejection.
    let complex = "{ items { value } }";
    let r = server.execute(Request::new(complex)).await;
    assert!(r.data.is_none());
    assert!(
        r.errors[0]
            .message
            .contains("exceeds maximum allowed complexity")
    );
    assert!(cache.is_empty());

    // 5. Valid query IS cached and skips MaxDepth/MaxComplexity on hit.
    let ok = "{ hello }";
    server.execute(Request::new(ok)).await;
    let parses_before = counter.parse.load(Ordering::SeqCst);
    let validates_before = counter.validate.load(Ordering::SeqCst);
    let r_hit = server.execute(Request::new(ok)).await;
    assert!(r_hit.is_ok());
    assert_eq!(counter.parse.load(Ordering::SeqCst), parses_before);
    assert_eq!(counter.validate.load(Ordering::SeqCst), validates_before);
    assert_eq!(cache.len(), 1);
}

#[tokio::test]
async fn unvalidated_execution_request_does_not_poison_cache() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { hello: String! }")
        .sync_resolver("Query", "hello", |_| Ok(Value::from("hi")))
        .build()
        .unwrap();
    let cache = Arc::new(DocumentCache::new());

    // Send an invalid document with `validate(false)`: must NOT be stored.
    let bad = "{ nope }";
    let _ = execute(
        &schema,
        ExecutionRequest::new(bad)
            .validate(false)
            .instrumentation(cache.clone()),
    )
    .await;
    assert!(cache.is_empty());

    // Subsequent validated request must still reject it.
    let resp = execute(&schema, ExecutionRequest::new(bad).instrumentation(cache)).await;
    assert!(resp.data.is_none());
    assert!(
        !resp.errors.is_empty(),
        "expected a request error: {resp:?}"
    );
}

// ---------------------------------------------------------------------------
// 3. Memory bounds, eviction, flood resistance, and working-set shift
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bounds_enforced_for_entries_bytes_and_max_document_size() {
    let cfg = DocumentCacheConfig::new()
        .max_entries(4)
        .max_bytes(120)
        .max_document_bytes(40);
    let server = base_server_builder()
        .document_cache(Some(cfg))
        .build()
        .unwrap();
    let cache = server.document_cache().unwrap();

    // Document over `max_document_bytes` (40 B) is never cached, still executes.
    let oversized = format!("{{ {}: hello }}", "a".repeat(45));
    assert!(oversized.len() > 40);
    let r = server.execute(Request::new(&oversized)).await;
    assert!(r.is_ok());
    assert!(cache.is_empty());
    assert_eq!(cache.stats().rejected_too_large, 1);

    // Insert 4 small documents within all bounds (each ~13 bytes -> 52 <= 120).
    for i in 0..4 {
        let q = format!("{{ a{i}: hello }}");
        let r = server.execute(Request::new(&q)).await;
        assert!(r.is_ok());
    }
    assert_eq!(cache.len(), 4);
    assert!(cache.bytes() <= cfg.max_bytes);

    // Spray 200 distinct documents (mix of sizes <= 40 bytes) — bounds must
    // never be exceeded.
    for i in 0..200 {
        let pad = " ".repeat(i % 15);
        let q = format!("{{ q{i}:{pad} hello }}");
        assert!(q.len() <= 40);
        let r = server.execute(Request::new(&q)).await;
        assert!(r.is_ok());
        assert!(cache.len() <= cfg.max_entries);
        assert!(cache.bytes() <= cfg.max_bytes);
    }

    // Tight byte bound: 2 documents of 35 bytes = 70 > 60 max_bytes -> at most 1 fits.
    let byte_server = base_server_builder()
        .document_cache(Some(
            DocumentCacheConfig::new()
                .max_entries(10)
                .max_bytes(60)
                .max_document_bytes(40),
        ))
        .build()
        .unwrap();
    let byte_cache = byte_server.document_cache().unwrap();
    let d1 = format!("{{ {}: hello }}", "x".repeat(25)); // 36 bytes
    let d2 = format!("{{ {}: hello }}", "y".repeat(25)); // 36 bytes
    assert!(d1.len() <= 40 && d1.len() * 2 > 60);

    byte_server.execute(Request::new(&d1)).await;
    assert_eq!(byte_cache.len(), 1);
    assert_eq!(byte_cache.bytes(), d1.len());

    // Repeatedly request d2 so it beats d1's frequency and evicts d1 under the byte cap.
    for _ in 0..3 {
        byte_server.execute(Request::new(&d2)).await;
    }
    assert_eq!(byte_cache.len(), 1);
    assert_eq!(byte_cache.bytes(), d2.len());
    assert!(byte_cache.peek(&d2).is_some());
    assert!(byte_cache.peek(&d1).is_none());
}

#[tokio::test]
async fn one_shot_flood_cannot_evict_hot_entries_and_working_set_shifts_adapt() {
    let cfg = DocumentCacheConfig::new()
        .max_entries(32)
        .max_bytes(64 * 1024)
        .max_document_bytes(4 * 1024);
    let server = base_server_builder()
        .document_cache(Some(cfg))
        .build()
        .unwrap();
    let cache = server.document_cache().unwrap();

    // 1. Warm up 16 hot queries (each hit 10 times -> high frequency).
    let hot: Vec<String> = (0..16).map(|i| format!("{{ hot_{i}: hello }}")).collect();
    for q in &hot {
        for _ in 0..10 {
            let r = server.execute(Request::new(q)).await;
            assert!(r.is_ok());
        }
    }
    assert_eq!(cache.len(), 16);

    // 2. Flood with 5,000 distinct one-shot valid junk queries while hot queries
    // are completely idle.
    for i in 0..5_000 {
        let junk = format!("{{ junk_{i}: hello }}");
        let r = server.execute(Request::new(&junk)).await;
        assert!(r.is_ok());
    }
    let stats_after_flood = cache.stats();
    assert!(stats_after_flood.entries <= cfg.max_entries);
    assert!(stats_after_flood.bytes <= cfg.max_bytes);
    assert!(
        stats_after_flood.rejected_by_admission > 4_000,
        "most one-shot junk should be rejected by admission: {stats_after_flood:?}"
    );

    // All 16 hot queries MUST still be resident in the cache!
    let surviving_hot = hot.iter().filter(|q| cache.peek(q).is_some()).count();
    assert_eq!(
        surviving_hot,
        hot.len(),
        "hot queries were evicted by a one-shot junk flood"
    );

    // 3. Working-set shift (single-shard exact capacity so hash distribution
    // across shards cannot hide replacements): stop querying `old_set` and
    // repeatedly query `new_set` so the new working set ages out idle entries
    // and completely replaces them.
    let shift_cfg = DocumentCacheConfig::new()
        .max_entries(12)
        .max_bytes(64 * 1024)
        .max_document_bytes(4 * 1024);
    let shift_server = base_server_builder()
        .document_cache(Some(shift_cfg))
        .build()
        .unwrap();
    let shift_cache = shift_server.document_cache().unwrap();

    let old_set: Vec<String> = (0..12).map(|i| format!("{{ old_{i}: hello }}")).collect();
    for q in &old_set {
        for _ in 0..8 {
            assert!(shift_server.execute(Request::new(q)).await.is_ok());
        }
    }
    assert_eq!(shift_cache.len(), 12);

    let new_set: Vec<String> = (0..12).map(|i| format!("{{ next_{i}: hello }}")).collect();
    for _round in 0..25 {
        for q in &new_set {
            assert!(shift_server.execute(Request::new(q)).await.is_ok());
        }
    }
    let admitted_new = new_set
        .iter()
        .filter(|q| shift_cache.peek(q).is_some())
        .count();
    assert_eq!(
        admitted_new,
        new_set.len(),
        "expected new hot working set to replace all idle entries, got {admitted_new}/12"
    );
    assert!(shift_cache.stats().evictions >= 12);
}

// ---------------------------------------------------------------------------
// 4. Request-dependent validation hooks & built-in depth guard on cache hits
// ---------------------------------------------------------------------------

#[tokio::test]
async fn request_dependent_validation_hook_still_rejects_on_cache_hit() {
    let counter = Arc::new(PhaseCounter::default());
    let auth_guard = Arc::new(AuthIntrospectionGuard::default());
    let server = base_server_builder()
        .instrumentation(counter.clone())
        .instrumentation(MaxDepthInstrumentation::new(10))
        .instrumentation(auth_guard.clone())
        .build()
        .unwrap();
    let cache = server.document_cache().unwrap();

    let introspection = "{ __schema { queryType { name } } }";

    // 1. Unauthenticated miss -> rejected, NOT cached.
    let r1 = server.execute(Request::new(introspection)).await;
    assert!(r1.data.is_none());
    assert_eq!(r1.errors[0].message, "introspection requires admin");
    assert!(cache.is_empty());
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);

    // 2. Authenticated miss -> succeeds and caches the validated AST.
    let r2 = server
        .execute(Request::new(introspection).data(Admin))
        .await;
    assert!(r2.is_ok(), "{:?}", r2.errors);
    assert_eq!(cache.len(), 1);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 2);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 2);

    // 3. Unauthenticated request on the SAME cached document -> CACHE HIT
    // (skips parse, skips core validator & DocumentOnly hooks), YET
    // `AuthIntrospectionGuard` STILL RUNS and REJECTS it!
    let r3 = server.execute(Request::new(introspection)).await;
    assert!(r3.data.is_none());
    assert_eq!(r3.errors[0].message, "introspection requires admin");
    assert_eq!(
        counter.parse.load(Ordering::SeqCst),
        2,
        "parse must be skipped on hit"
    );
    assert_eq!(
        counter.validate.load(Ordering::SeqCst),
        2,
        "DocumentOnly validators must be skipped on hit"
    );
    assert_eq!(cache.stats().hits, 1);
    assert_eq!(auth_guard.checks.load(Ordering::SeqCst), 3);
    assert_eq!(auth_guard.saw_already_validated.load(Ordering::SeqCst), 1);

    // 4. Authenticated request again -> CACHE HIT and allowed!
    let r4 = server
        .execute(Request::new(introspection).data(Admin))
        .await;
    assert!(r4.is_ok(), "{:?}", r4.errors);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 2);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 2);
    assert_eq!(cache.stats().hits, 2);
    assert_eq!(auth_guard.saw_already_validated.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn dynamic_on_validate_end_hook_still_rejects_on_cache_hit() {
    let toggle = Arc::new(DynamicToggleGuard {
        allowed: AtomicBool::new(true),
    });
    let server = base_server_builder()
        .instrumentation(toggle.clone())
        .build()
        .unwrap();

    // Allowed -> cached.
    let r1 = server.execute(Request::new("{ hello }")).await;
    assert!(r1.is_ok());
    assert_eq!(server.document_cache().unwrap().len(), 1);

    // Policy flips -> cache hit still runs `on_validate_end` and rejects!
    toggle.allowed.store(false, Ordering::SeqCst);
    let r2 = server.execute(Request::new("{ hello }")).await;
    assert!(r2.data.is_none());
    assert_eq!(r2.errors[0].message, "temporarily blocked");
    assert_eq!(server.document_cache().unwrap().stats().hits, 1);
}

#[tokio::test]
async fn outer_document_only_validator_still_runs_when_cache_is_inner() {
    // Even if a caller manually registers `[MaxDepthInstrumentation, DocumentCache]`
    // in `artemis-core` (cache inside depth guard), a hit must NEVER bypass the
    // outer guard.
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { node: Node } type Node { child: Node value: String }")
        .sync_resolver("Query", "node", |_| Ok(Value::Null))
        .build()
        .unwrap();
    let depth = Arc::new(MaxDepthInstrumentation::new(2));
    let cache = Arc::new(DocumentCache::new());

    let deep = "{ node { child { value } } }";
    let make_req = || {
        ExecutionRequest::new(deep)
            .instrumentation(depth.clone())
            .instrumentation(cache.clone())
    };

    let r1 = execute(&schema, make_req()).await;
    assert!(r1.data.is_none());
    assert!(
        r1.errors[0]
            .message
            .contains("exceeds maximum allowed depth")
    );

    // Even if the inner cache stored the core-valid doc before outer `depth`
    // rejected it, the second request must STILL be rejected!
    let r2 = execute(&schema, make_req()).await;
    assert!(r2.data.is_none());
    assert!(
        r2.errors[0]
            .message
            .contains("exceeds maximum allowed depth")
    );
}

#[tokio::test]
async fn builtin_max_depth_guard_still_enforced_on_cache_hit() {
    let cache = Arc::new(DocumentCache::new());
    let server = base_server_builder()
        .max_depth(Some(2))
        .shared_document_cache(cache.clone())
        .build()
        .unwrap();

    // Manually pre-insert a depth-3 document directly into the cache (simulating
    // a shared/pre-populated persisted query or lowered limit).
    let deep = "{ node { child { value } } }";
    let parsed = Arc::new(ast::parse(deep).into_result().unwrap());
    assert!(cache.insert(deep, parsed));

    // Built-in `max_depth` runs after validation regardless of cache hit!
    let resp = server.execute(Request::new(deep)).await;
    assert!(resp.data.is_none());
    assert_eq!(
        resp.errors[0].message,
        "Query depth 3 exceeds maximum allowed depth of 2."
    );
    assert_eq!(cache.stats().hits, 1);
}

// ---------------------------------------------------------------------------
// 5. Cache disabled via ServerBuilder::document_cache(None)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cache_off_runs_parse_and_validate_every_request() {
    let counter = Arc::new(PhaseCounter::default());
    let server = base_server_builder()
        .document_cache(None)
        .instrumentation(counter.clone())
        .build()
        .unwrap();
    assert!(server.document_cache().is_none());

    for i in 1..=3 {
        let r = server.execute(Request::new("{ hello }")).await;
        assert!(r.is_ok());
        assert_eq!(counter.parse.load(Ordering::SeqCst), i);
        assert_eq!(counter.validate.load(Ordering::SeqCst), i);
        assert_eq!(counter.execute.load(Ordering::SeqCst), i);
    }
}

// ---------------------------------------------------------------------------
// 6. Subscriptions and incremental delivery (@defer / @stream)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn subscriptions_use_document_cache_and_still_run_per_request_guards() {
    let counter = Arc::new(PhaseCounter::default());
    let guard = Arc::new(DynamicToggleGuard {
        allowed: AtomicBool::new(true),
    });
    let server = base_server_builder()
        .instrumentation(counter.clone())
        .instrumentation(guard.clone())
        .build()
        .unwrap();
    let cache = server.document_cache().unwrap();

    let sub_query = "subscription { ticks(count: 2) }";

    // First subscription: miss -> parses, validates, caches.
    let mut s1 = server
        .subscribe(Request::new(sub_query))
        .await
        .expect("subscribed");
    assert_eq!(
        s1.next().await.unwrap().to_json_string(),
        r#"{"data":{"ticks":1}}"#
    );
    assert_eq!(
        s1.next().await.unwrap().to_json_string(),
        r#"{"data":{"ticks":2}}"#
    );
    assert!(s1.next().await.is_none());
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(cache.len(), 1);

    // Second subscription: hit -> skips parse and document validation.
    let mut s2 = server
        .subscribe(Request::new(sub_query))
        .await
        .expect("subscribed");
    assert_eq!(
        s2.next().await.unwrap().to_json_string(),
        r#"{"data":{"ticks":1}}"#
    );
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(cache.stats().hits, 1);

    // Dynamic per-request guard still rejects on a cached subscription hit!
    guard.allowed.store(false, Ordering::SeqCst);
    let Err(err) = server.subscribe(Request::new(sub_query)).await else {
        panic!("expected guard to reject cached subscription");
    };
    assert_eq!(err.errors[0].message, "temporarily blocked");
    assert_eq!(cache.stats().hits, 2);
}

#[tokio::test]
async fn incremental_delivery_uses_document_cache_including_variable_defer_if() {
    let counter = Arc::new(PhaseCounter::default());
    let server = base_server_builder()
        .instrumentation(counter.clone())
        .build()
        .unwrap();
    let cache = server.document_cache().unwrap();

    let query = "query Inc($d: Boolean!) { hello ... @defer(if: $d) { slow } items @stream(initialCount: 1) { value } }";

    // 1. Miss with `$d = true`: streams initial + deferred + streamed payloads.
    let mut s1 = server
        .execute_incremental(Request::new(query).variable("d", true))
        .await
        .expect("incremental stream");
    let mut payloads1 = Vec::new();
    while let Some(p) = s1.next().await {
        payloads1.push(p.to_json_string());
    }
    assert!(
        payloads1.len() >= 2,
        "expected incremental payloads: {payloads1:?}"
    );
    assert!(payloads1[0].contains(r#""hasNext":true"#));
    assert!(payloads1.last().unwrap().contains(r#""hasNext":false"#));
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(cache.len(), 1);

    // 2. Hit with `$d = true`: skips parse & validate, still streams properly.
    let mut s2 = server
        .execute_incremental(Request::new(query).variable("d", true))
        .await
        .expect("incremental stream");
    let mut payloads2 = Vec::new();
    while let Some(p) = s2.next().await {
        payloads2.push(p.to_json_string());
    }
    assert_eq!(payloads1, payloads2);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(cache.stats().hits, 1);

    // 3. Hit with `$d = false` on a defer-only query -> single merged response.
    let defer_only = "query DeferOnly($d: Boolean!) { hello ... @defer(if: $d) { slow } }";
    let mut d_on = server
        .execute_incremental(Request::new(defer_only).variable("d", true))
        .await
        .unwrap();
    let mut count_on = 0;
    while d_on.next().await.is_some() {
        count_on += 1;
    }
    assert_eq!(count_on, 2);

    let mut d_off = server
        .execute_incremental(Request::new(defer_only).variable("d", false))
        .await
        .unwrap();
    let single = d_off.next().await.unwrap();
    assert!(single.incremental.is_none());
    assert_eq!(
        single.to_json_string(),
        r#"{"data":{"hello":"Hello, world!","slow":"later"}}"#
    );
    assert!(d_off.next().await.is_none());
}

// ---------------------------------------------------------------------------
// 7. Multi-threaded concurrent access
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_requests_share_cache_safely_within_bounds() {
    let cfg = DocumentCacheConfig::new()
        .max_entries(64)
        .max_bytes(16 * 1024)
        .max_document_bytes(1024);
    let server = base_server_builder()
        .document_cache(Some(cfg))
        .build()
        .unwrap();
    let cache = Arc::clone(server.document_cache().unwrap());

    // Pre-warm a small hot set.
    let hot: Vec<String> = (0..8)
        .map(|i| format!("query H{i}($n: String) {{ hello(name: $n) }}"))
        .collect();
    for q in &hot {
        for _ in 0..5 {
            assert!(
                server
                    .execute(Request::new(q).variable("n", "init"))
                    .await
                    .is_ok()
            );
        }
    }

    let mut handles = Vec::new();
    // 8 reader tasks hammering the hot set concurrently.
    for t in 0..8 {
        let srv = server.clone();
        let hot = hot.clone();
        handles.push(tokio::spawn(async move {
            for iter in 0..100 {
                let q = &hot[(t + iter) % hot.len()];
                let name = format!("t{t}-{iter}");
                let resp = srv
                    .execute(Request::new(q).variable("n", name.as_str()))
                    .await;
                assert_eq!(
                    resp.to_json_string(),
                    format!(r#"{{"data":{{"hello":"Hello, {name}!"}}}}"#)
                );
            }
        }));
    }
    // 4 writer/flood tasks sending distinct queries concurrently.
    for t in 0..4 {
        let srv = server.clone();
        handles.push(tokio::spawn(async move {
            for iter in 0..150 {
                let q = format!("{{ unique_{t}_{iter}: hello }}");
                let resp = srv.execute(Request::new(&q)).await;
                assert!(resp.is_ok());
            }
        }));
    }

    for h in handles {
        h.await.expect("task succeeded");
    }

    let stats = cache.stats();
    assert!(stats.entries <= cfg.max_entries);
    assert!(stats.bytes <= cfg.max_bytes);
    assert!(stats.hits >= 600, "expected high hit count: {stats:?}");
}

// ---------------------------------------------------------------------------
// 8. SHA-256 key API for persisted operations / APQ follow-up
// ---------------------------------------------------------------------------

struct PersistedByHash {
    cache: Arc<DocumentCache>,
}

impl Instrumentation for PersistedByHash {
    fn validation_cacheability(&self) -> ValidationCacheability {
        ValidationCacheability::DocumentOnly
    }

    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        if ctx.source.is_empty()
            && let Some(hex) = ctx
                .extensions
                .get("persistedQuery")
                .and_then(Value::as_object)
                .and_then(|o| o.get("sha256Hash"))
                .and_then(Value::as_str)
            && let Some(digest) = decode_hex(hex)
            && let Some(doc) = self.cache.get_by_sha256(&digest)
        {
            return ParseResult::Validated(doc);
        }
        next.run(ctx)
    }
}

#[tokio::test]
async fn sha256_key_api_supports_persisted_operations_with_guards_and_bounds() {
    let cache = Arc::new(DocumentCache::with_config(
        DocumentCacheConfig::new()
            .max_entries(4)
            .max_bytes(200)
            .max_document_bytes(100),
    ));
    let auth_guard = Arc::new(AuthIntrospectionGuard::default());
    let counter = Arc::new(PhaseCounter::default());

    let server = base_server_builder()
        .shared_document_cache(cache.clone())
        .instrumentation(PersistedByHash {
            cache: cache.clone(),
        })
        .instrumentation(counter.clone())
        .instrumentation(auth_guard.clone())
        .build()
        .unwrap();

    let hex_intro = "a".repeat(64);
    let digest_intro = decode_hex(&hex_intro).unwrap();
    let intro_src = "{ __schema { queryType { name } } }";
    let intro_doc = Arc::new(ast::parse(intro_src).into_result().unwrap());
    assert!(cache.insert_by_sha256(digest_intro, intro_src.len(), Arc::clone(&intro_doc)));
    assert!(cache.peek_by_sha256(&digest_intro).is_some());
    assert_eq!(cache.bytes(), intro_src.len());

    // Keyed lookup via `DocumentKey::from_sha256_hex` works too.
    let key = DocumentKey::from_sha256_hex(&hex_intro).unwrap();
    assert!(cache.get_by_key(&key).is_some());

    let mut exts = artemis_server::OrderedMap::new();
    exts.insert(
        "persistedQuery".to_owned(),
        Value::object([("sha256Hash", Value::from(hex_intro.as_str()))]),
    );

    // Unauthenticated persisted hit -> skips parse/core validation, STILL
    // rejected by `AuthIntrospectionGuard`!
    let r_unauth = server
        .execute(Request::new("").extensions(exts.clone()))
        .await;
    assert!(r_unauth.data.is_none());
    assert_eq!(r_unauth.errors[0].message, "introspection requires admin");
    assert_eq!(counter.parse.load(Ordering::SeqCst), 0);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 0);

    // Authenticated persisted hit -> succeeds with zero parse & zero core validate!
    let r_auth = server
        .execute(Request::new("").extensions(exts).data(Admin))
        .await;
    assert!(r_auth.is_ok(), "{:?}", r_auth.errors);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 0);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 0);

    // Oversized SHA-256 insert respects `max_document_bytes`.
    let big_hash = [0x42u8; 32];
    assert!(!cache.insert_by_sha256(big_hash, 101, intro_doc));
    assert!(cache.peek_by_sha256(&big_hash).is_none());

    // Remove and clear work cleanly.
    assert!(cache.remove_by_sha256(&digest_intro).is_some());
    assert!(cache.is_empty());
    assert_eq!(cache.bytes(), 0);
}

#[tokio::test]
async fn server_reexports_document_cache_observer_and_fires_during_execution() {
    use artemis_server::DocumentCacheObserver;

    #[derive(Default)]
    struct Counts {
        hits: AtomicUsize,
        misses: AtomicUsize,
        inserts: AtomicUsize,
    }

    impl DocumentCacheObserver for Counts {
        fn on_hit(&self) {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        fn on_miss(&self) {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        fn on_insert(&self, _doc_bytes: usize) {
            self.inserts.fetch_add(1, Ordering::Relaxed);
        }
    }

    let obs = Arc::new(Counts::default());
    let cache = Arc::new(DocumentCache::with_config_and_observer(
        DocumentCacheConfig::new(),
        Arc::clone(&obs),
    ));
    let server = base_server_builder()
        .shared_document_cache(Arc::clone(&cache))
        .build()
        .unwrap();

    let query = "{ hello(name: \"Artemis\") }";
    let r1 = server.execute(Request::new(query)).await;
    assert!(r1.is_ok(), "{:?}", r1.errors);
    let r2 = server.execute(Request::new(query)).await;
    assert!(r2.is_ok(), "{:?}", r2.errors);

    assert_eq!(obs.misses.load(Ordering::Relaxed), 1);
    assert_eq!(obs.inserts.load(Ordering::Relaxed), 1);
    assert_eq!(obs.hits.load(Ordering::Relaxed), 1);
    assert_eq!(cache.stats().entries, 1);
    assert_eq!(cache.stats().bytes, query.len());
}

// ---------------------------------------------------------------------------
// 9. `ServerBuilder::outer_instrumentation` & `ParseResult::is_validated`
// ---------------------------------------------------------------------------

#[derive(Default)]
struct OuterCacheObserver {
    parse_observations: std::sync::Mutex<Vec<(bool, bool)>>,
    validate_observations: std::sync::Mutex<Vec<bool>>,
}

impl Instrumentation for OuterCacheObserver {
    fn phases(&self) -> artemis_core::InstrumentationPhases {
        artemis_core::InstrumentationPhases::PARSE | artemis_core::InstrumentationPhases::VALIDATE
    }

    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        let res = next.run(ctx);
        self.parse_observations
            .lock()
            .unwrap()
            .push((res.is_ok(), res.is_validated()));
        res
    }

    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        self.validate_observations
            .lock()
            .unwrap()
            .push(ctx.already_validated());
        next.run(ctx)
    }
}

#[tokio::test]
async fn outer_instrumentation_observes_cache_miss_and_hit_while_skipping_inner_validation() {
    let cache = Arc::new(DocumentCache::new());
    let outer = Arc::new(OuterCacheObserver::default());
    let inner = Arc::new(PhaseCounter::default());

    let server = base_server_builder()
        .shared_document_cache(Arc::clone(&cache))
        .outer_instrumentation(Arc::clone(&outer))
        .instrumentation(Arc::clone(&inner))
        .build()
        .unwrap();

    assert!(server.has_instrumentations());

    let query = "{ hello(name: \"Outer\") }";

    // 1st request: cache miss -> outer sees freshly parsed & unvalidated;
    // inner DocumentOnly hooks run once.
    let r1 = server.execute(Request::new(query)).await;
    assert!(r1.is_ok(), "{:?}", r1.errors);
    assert_eq!(
        *outer.parse_observations.lock().unwrap(),
        vec![(true, false)]
    );
    assert_eq!(*outer.validate_observations.lock().unwrap(), vec![false]);
    assert_eq!(inner.parse.load(Ordering::SeqCst), 1);
    assert_eq!(inner.validate.load(Ordering::SeqCst), 1);
    assert_eq!(inner.execute.load(Ordering::SeqCst), 1);
    assert_eq!(cache.stats().misses, 1);
    assert_eq!(cache.stats().hits, 0);
    assert_eq!(cache.stats().entries, 1);

    // 2nd identical request: cache hit -> outer wrap_parse STILL runs and sees
    // `res.is_validated() == true`; outer wrap_validate sees
    // `ctx.already_validated() == true`; inner DocumentOnly parse & validate
    // hooks are NOT re-run (counters stay at 1).
    let r2 = server.execute(Request::new(query)).await;
    assert!(r2.is_ok(), "{:?}", r2.errors);
    assert_eq!(
        *outer.parse_observations.lock().unwrap(),
        vec![(true, false), (true, true)]
    );
    assert_eq!(
        *outer.validate_observations.lock().unwrap(),
        vec![false, true]
    );
    assert_eq!(inner.parse.load(Ordering::SeqCst), 1);
    assert_eq!(inner.validate.load(Ordering::SeqCst), 1);
    assert_eq!(inner.execute.load(Ordering::SeqCst), 2);
    assert_eq!(cache.stats().misses, 1);
    assert_eq!(cache.stats().hits, 1);

    // Syntax error: outer wrap_parse observes `(is_ok: false, is_validated: false)`
    // and wrap_validate does not run.
    let r_bad = server.execute(Request::new("{ hello(")).await;
    assert!(!r_bad.is_ok());
    assert_eq!(
        *outer.parse_observations.lock().unwrap(),
        vec![(true, false), (true, true), (false, false)]
    );
    assert_eq!(
        *outer.validate_observations.lock().unwrap(),
        vec![false, true]
    );
    assert_eq!(cache.stats().entries, 1);
}

#[tokio::test]
async fn outer_parse_only_observer_skips_validate_phase_on_cache_hits() {
    #[derive(Default)]
    struct ParseOnlyObserver {
        seen_validated: std::sync::Mutex<Vec<bool>>,
        validate_calls: AtomicUsize,
    }

    impl Instrumentation for ParseOnlyObserver {
        fn phases(&self) -> artemis_core::InstrumentationPhases {
            artemis_core::InstrumentationPhases::PARSE
        }

        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            let res = next.run(ctx);
            self.seen_validated.lock().unwrap().push(res.is_validated());
            res
        }

        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            self.validate_calls.fetch_add(1, Ordering::SeqCst);
            next.run(ctx)
        }
    }

    let outer = Arc::new(ParseOnlyObserver::default());
    let inner = Arc::new(PhaseCounter::default());
    let server = base_server_builder()
        .outer_instrumentation(Arc::clone(&outer))
        .instrumentation(Arc::clone(&inner))
        .build()
        .unwrap();

    let q = "{ hello(name: \"Fast\") }";
    assert!(server.execute(Request::new(q)).await.is_ok());
    assert!(server.execute(Request::new(q)).await.is_ok());

    assert_eq!(*outer.seen_validated.lock().unwrap(), vec![false, true]);
    assert_eq!(outer.validate_calls.load(Ordering::SeqCst), 0);
    assert_eq!(inner.parse.load(Ordering::SeqCst), 1);
    assert_eq!(inner.validate.load(Ordering::SeqCst), 1);
    assert_eq!(inner.execute.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn outer_instrumentation_validate_rejection_aborts_even_on_cache_hit() {
    struct OuterToggleValidator {
        allow: AtomicBool,
        saw_already_validated: AtomicUsize,
    }

    impl Instrumentation for OuterToggleValidator {
        fn phases(&self) -> artemis_core::InstrumentationPhases {
            artemis_core::InstrumentationPhases::VALIDATE
        }

        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            if ctx.already_validated() {
                self.saw_already_validated.fetch_add(1, Ordering::SeqCst);
            }
            let mut res = next.run(ctx);
            if !self.allow.load(Ordering::SeqCst) {
                res.errors
                    .push(GraphQLError::new("blocked by outer validator"));
            }
            res
        }
    }

    let outer = Arc::new(OuterToggleValidator {
        allow: AtomicBool::new(true),
        saw_already_validated: AtomicUsize::new(0),
    });
    let inner = Arc::new(PhaseCounter::default());
    let server = base_server_builder()
        .outer_instrumentation(Arc::clone(&outer))
        .instrumentation(Arc::clone(&inner))
        .build()
        .unwrap();

    let q = "{ hello(name: \"Guard\") }";
    let r1 = server.execute(Request::new(q)).await;
    assert!(r1.is_ok(), "{:?}", r1.errors);
    assert_eq!(inner.validate.load(Ordering::SeqCst), 1);
    assert_eq!(inner.execute.load(Ordering::SeqCst), 1);

    outer.allow.store(false, Ordering::SeqCst);
    let r2 = server.execute(Request::new(q)).await;
    assert!(r2.data.is_none());
    assert_eq!(r2.errors[0].message, "blocked by outer validator");
    assert_eq!(outer.saw_already_validated.load(Ordering::SeqCst), 1);
    // Built-in / inner DocumentOnly validator still skipped, and execution aborted.
    assert_eq!(inner.validate.load(Ordering::SeqCst), 1);
    assert_eq!(inner.execute.load(Ordering::SeqCst), 1);
}

struct OrderRecorder {
    label: &'static str,
    events: Arc<std::sync::Mutex<Vec<String>>>,
    saw_ftv1_on_end: Arc<AtomicBool>,
    parse_validated: Arc<std::sync::Mutex<Vec<bool>>>,
}

impl Instrumentation for OrderRecorder {
    fn on_request_start(
        &self,
        _ctx: &mut artemis_core::RequestContext<'_>,
    ) -> artemis_core::RequestAction {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:req_start", self.label));
        artemis_core::RequestAction::Continue
    }

    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:parse_enter", self.label));
        let res = next.run(ctx);
        self.parse_validated
            .lock()
            .unwrap()
            .push(res.is_validated());
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:parse_exit", self.label));
        res
    }

    fn on_request_end(
        &self,
        _ctx: &artemis_core::RequestEndContext<'_>,
        response: Option<&mut artemis_core::ExecutionResponse>,
    ) {
        if let Some(resp) = response
            && resp
                .extensions
                .contains_key(artemis_server::FEDERATED_TRACING_EXTENSION_KEY)
        {
            self.saw_ftv1_on_end.store(true, Ordering::SeqCst);
        }
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:req_end", self.label));
    }
}

#[tokio::test]
async fn outer_instrumentation_onion_order_wraps_ftv1_apq_cache_and_inner() {
    use artemis_server::{
        ApqConfig, FEDERATED_TRACING_EXTENSION_KEY, FederatedTracingOptions,
        FederatedTracingRequest, sha256_hex,
    };

    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let outer1_ftv1 = Arc::new(AtomicBool::new(false));
    let outer1_parse = Arc::new(std::sync::Mutex::new(Vec::new()));
    let inner_ftv1 = Arc::new(AtomicBool::new(false));
    let inner_parse = Arc::new(std::sync::Mutex::new(Vec::new()));

    let server = base_server_builder()
        .federated_tracing(FederatedTracingOptions::new())
        .apq(ApqConfig::default())
        .outer_instrumentation(OrderRecorder {
            label: "outer1",
            events: Arc::clone(&events),
            saw_ftv1_on_end: Arc::clone(&outer1_ftv1),
            parse_validated: Arc::clone(&outer1_parse),
        })
        .outer_instrumentation(OrderRecorder {
            label: "outer2",
            events: Arc::clone(&events),
            saw_ftv1_on_end: Arc::new(AtomicBool::new(false)),
            parse_validated: Arc::new(std::sync::Mutex::new(Vec::new())),
        })
        .instrumentation(OrderRecorder {
            label: "inner",
            events: Arc::clone(&events),
            saw_ftv1_on_end: Arc::clone(&inner_ftv1),
            parse_validated: Arc::clone(&inner_parse),
        })
        .build()
        .unwrap();

    let query = "{ hello(name: \"Onion\") }";
    let hash = sha256_hex(query.as_bytes());
    let apq_exts = || {
        let mut exts = artemis_server::OrderedMap::new();
        exts.insert(
            "persistedQuery".to_owned(),
            Value::object([
                ("version", Value::Int(1)),
                ("sha256Hash", Value::from(hash.as_str())),
            ]),
        );
        exts
    };

    // 1st request: APQ registration + ftv1 enabled.
    let r1 = server
        .execute(
            Request::new(query)
                .extensions(apq_exts())
                .data(FederatedTracingRequest::Ftv1),
        )
        .await;
    assert!(r1.is_ok(), "{:?}", r1.errors);
    assert!(r1.extensions.contains_key(FEDERATED_TRACING_EXTENSION_KEY));
    // outer1 sits outside federated_tracing so it observes `extensions.ftv1`;
    // inner sits inside federated_tracing so it runs before ftv1 attaches it.
    assert!(outer1_ftv1.load(Ordering::SeqCst));
    assert!(!inner_ftv1.load(Ordering::SeqCst));
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "outer1:req_start",
            "outer2:req_start",
            "inner:req_start",
            "outer1:parse_enter",
            "outer2:parse_enter",
            "inner:parse_enter",
            "inner:parse_exit",
            "outer2:parse_exit",
            "outer1:parse_exit",
            "inner:req_end",
            "outer2:req_end",
            "outer1:req_end",
        ]
    );
    assert_eq!(*outer1_parse.lock().unwrap(), vec![false]);
    assert_eq!(*inner_parse.lock().unwrap(), vec![false]);

    // 2nd request: hash-only APQ hit -> outer instrumentations STILL run (full
    // pipeline, not bypassed by Route::Resolve) and observe `is_validated() == true`,
    // while inner wrap_parse is skipped by PersistedOperations.
    events.lock().unwrap().clear();
    let r2 = server
        .execute(Request::new("").extensions(apq_exts()))
        .await;
    assert!(r2.is_ok(), "{:?}", r2.errors);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "outer1:req_start",
            "outer2:req_start",
            "inner:req_start",
            "outer1:parse_enter",
            "outer2:parse_enter",
            "outer2:parse_exit",
            "outer1:parse_exit",
            "inner:req_end",
            "outer2:req_end",
            "outer1:req_end",
        ]
    );
    assert_eq!(*outer1_parse.lock().unwrap(), vec![false, true]);
    assert_eq!(*inner_parse.lock().unwrap(), vec![false]);
}

#[tokio::test]
async fn outer_instrumentation_runs_when_document_cache_is_disabled() {
    let outer = Arc::new(OuterCacheObserver::default());
    let server = base_server_builder()
        .document_cache(None)
        .outer_instrumentation(Arc::clone(&outer))
        .build()
        .unwrap();

    assert!(server.has_instrumentations());
    assert!(server.document_cache().is_none());

    let q = "{ hello(name: \"NoCache\") }";
    assert!(server.execute(Request::new(q)).await.is_ok());
    assert!(server.execute(Request::new(q)).await.is_ok());

    assert_eq!(
        *outer.parse_observations.lock().unwrap(),
        vec![(true, false), (true, false)]
    );
    assert_eq!(
        *outer.validate_observations.lock().unwrap(),
        vec![false, false]
    );
}
