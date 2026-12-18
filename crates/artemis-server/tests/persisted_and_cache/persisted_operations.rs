//! Integration tests for Automatic Persisted Queries (APQ) and trusted
//! operation stores (allow-list and permissive modes) in `artemis-server`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::persisted::{
    PERSISTED_QUERY_HASH_MISMATCH_MESSAGE, PERSISTED_QUERY_NOT_FOUND_MESSAGE,
    PERSISTED_QUERY_NOT_SUPPORTED_MESSAGE, PERSISTED_QUERY_ONLY_MESSAGE,
    PERSISTED_QUERY_UNSUPPORTED_VERSION_MESSAGE,
};
use artemis_core::{
    ExecutionRequest, GraphQLError, Instrumentation, MaxComplexityInstrumentation,
    MaxDepthInstrumentation, NextValidate, Schema, SchemaBuilder, ValidateContext, ValidateResult,
    ValidationCacheability, execute,
};
use artemis_parser as ast;
use artemis_server::{
    APOLLO_MANIFEST_FORMAT, APOLLO_MANIFEST_VERSION, ApqConfig, DiagnosticCode, DocumentCache,
    DocumentCacheConfig, OperationManifest, OperationStore, OrderedMap, PersistedOperations,
    Request, Server, StoredOperation, TrustedOperationsConfig, Value, codes, sha256_hex, stream,
};

// ---------------------------------------------------------------------------
// Helpers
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

#[derive(Default)]
struct RequireAdminForIntrospection {
    checks: AtomicUsize,
    saw_already_validated: AtomicUsize,
}

impl Instrumentation for RequireAdminForIntrospection {
    // Defaults to `ValidationCacheability::PerRequest`.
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
        let asks_introspection = ctx.document.definitions.iter().any(|def| {
            matches!(def, ast::Definition::Operation(op) if op.selection_set.selections.iter().any(|s| {
                matches!(s, ast::Selection::Field(f) if matches!(f.name.as_str(), "__schema" | "__type"))
            }))
        });
        if asks_introspection && ctx.data.get::<Admin>().is_none() {
            res.errors
                .push(GraphQLError::new("introspection requires admin"));
        }
        res
    }
}

use crate::apq_exts;

fn base_builder() -> artemis_server::ServerBuilder {
    Server::builder()
        .sdl(
            r#"
            type Query {
                hello(name: String = "world"): String!
                secret: String!
                node: Node!
                items(first: Int): [Node!]!
            }
            type Mutation {
                bump(n: Int!): Int!
            }
            type Node {
                label: String!
                child: Node
            }
            type Subscription {
                ticks(count: Int = 2): Int!
            }
            "#,
        )
        .query("hello", |ctx| {
            let name: String = ctx.arg("name")?;
            Ok(format!("Hello, {name}!"))
        })
        .query("secret", |_| Ok("top-secret"))
        .query("node", |_| {
            Ok(Value::object([
                ("label", Value::from("root")),
                (
                    "child",
                    Value::object([
                        ("label", Value::from("mid")),
                        ("child", Value::object([("label", Value::from("leaf"))])),
                    ]),
                ),
            ]))
        })
        .query("items", |_| Ok(Vec::<Value>::new()))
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
// 1. APQ exchange, hash mismatch, version checks, subscriptions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn apq_full_exchange_skips_parse_and_validate_on_hit() {
    let counter = Arc::new(PhaseCounter::default());
    let server = base_builder()
        .apq(ApqConfig::default())
        .instrumentation(counter.clone())
        .build()
        .expect("valid server");

    let query = "query Greet($name: String) { hello(name: $name) }";
    let hash = sha256_hex(query.as_bytes());

    // 1. Hash-only miss -> PersistedQueryNotFound before parse/validate/execute.
    let miss = server
        .execute(Request::new("").extensions(apq_exts(1, &hash)))
        .await;
    assert!(miss.data.is_none());
    assert_eq!(miss.errors.len(), 1);
    assert_eq!(miss.errors[0].message, PERSISTED_QUERY_NOT_FOUND_MESSAGE);
    assert_eq!(
        miss.errors[0].extensions.get("code"),
        Some(&Value::from(codes::PERSISTED_QUERY_NOT_FOUND))
    );
    assert_eq!(counter.parse.load(Ordering::SeqCst), 0);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 0);
    assert_eq!(counter.execute.load(Ordering::SeqCst), 0);

    // 2. Register with query + hash -> parses, validates, registers, executes.
    let reg = server
        .execute(
            Request::new(query)
                .variable("name", "Ada")
                .extensions(apq_exts(1, &hash)),
        )
        .await;
    assert_eq!(reg.to_json_string(), r#"{"data":{"hello":"Hello, Ada!"}}"#);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(counter.execute.load(Ordering::SeqCst), 1);

    // 3. Hash-only hit with different variables (and uppercase hex) -> skips parse & validate.
    let hit = server
        .execute(
            Request::new("")
                .variable("name", "Grace")
                .extensions(apq_exts(1, &hash.to_uppercase())),
        )
        .await;
    assert_eq!(
        hit.to_json_string(),
        r#"{"data":{"hello":"Hello, Grace!"}}"#
    );
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(counter.execute.load(Ordering::SeqCst), 2);

    // 4. Sending query + hash again when already registered reuses cached AST.
    let repeat_reg = server
        .execute(
            Request::new(query)
                .variable("name", "Linus")
                .extensions(apq_exts(1, &hash)),
        )
        .await;
    assert_eq!(
        repeat_reg.to_json_string(),
        r#"{"data":{"hello":"Hello, Linus!"}}"#
    );
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(counter.execute.load(Ordering::SeqCst), 3);

    // 5. Regular non-APQ queries still work.
    let plain = server.execute(Request::new("{ hello }")).await;
    assert_eq!(
        plain.to_json_string(),
        r#"{"data":{"hello":"Hello, world!"}}"#
    );

    let apq_stats = server
        .persisted_operations()
        .unwrap()
        .apq_cache()
        .unwrap()
        .stats();
    assert_eq!(apq_stats.entries, 1);
    assert_eq!(apq_stats.hits, 2);
    assert_eq!(apq_stats.insertions, 1);
}

#[tokio::test]
async fn apq_hash_mismatch_and_bad_version_are_rejected_and_not_registered() {
    let counter = Arc::new(PhaseCounter::default());
    let server = base_builder()
        .apq(ApqConfig::default())
        .instrumentation(counter.clone())
        .build()
        .unwrap();

    let query = "{ hello }";
    let wrong_hash = sha256_hex(b"{ secret }");

    // Wrong SHA-256 hash.
    let mismatch = server
        .execute(Request::new(query).extensions(apq_exts(1, &wrong_hash)))
        .await;
    assert!(mismatch.data.is_none());
    assert_eq!(
        mismatch.errors[0].message,
        PERSISTED_QUERY_HASH_MISMATCH_MESSAGE
    );
    assert_eq!(
        mismatch.errors[0].extensions.get("code"),
        Some(&Value::from(codes::PERSISTED_QUERY_HASH_MISMATCH))
    );
    assert_eq!(counter.parse.load(Ordering::SeqCst), 0);

    // Non-hex / truncated hash with query.
    let bad_hex = server
        .execute(Request::new(query).extensions(apq_exts(1, "not-a-sha256")))
        .await;
    assert!(bad_hex.data.is_none());
    assert_eq!(
        bad_hex.errors[0].message,
        PERSISTED_QUERY_HASH_MISMATCH_MESSAGE
    );

    // Unsupported version (version: 2).
    let bad_ver = server
        .execute(Request::new(query).extensions(apq_exts(2, &sha256_hex(query.as_bytes()))))
        .await;
    assert!(bad_ver.data.is_none());
    assert_eq!(
        bad_ver.errors[0].message,
        PERSISTED_QUERY_UNSUPPORTED_VERSION_MESSAGE
    );

    // Nothing was registered.
    assert_eq!(
        server
            .persisted_operations()
            .unwrap()
            .apq_cache()
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test]
async fn apq_registers_only_after_validation_and_depth_guards_succeed() {
    let auth_guard = Arc::new(RequireAdminForIntrospection::default());
    let server = base_builder()
        .max_depth(Some(3))
        .apq(ApqConfig::default())
        .instrumentation(MaxDepthInstrumentation::new(4))
        .instrumentation(MaxComplexityInstrumentation::new(20))
        .instrumentation(auth_guard)
        .build()
        .unwrap();

    let apq_cache = server.persisted_operations().unwrap().apq_cache().unwrap();

    // 1. Parse error -> not registered.
    let bad_syntax = "{ hello(";
    let r = server
        .execute(
            Request::new(bad_syntax).extensions(apq_exts(1, &sha256_hex(bad_syntax.as_bytes()))),
        )
        .await;
    assert!(r.data.is_none());
    assert_eq!(apq_cache.len(), 0);

    // 2. Built-in GraphQL validation error -> not registered.
    let bad_field = "{ doesNotExist }";
    let r = server
        .execute(Request::new(bad_field).extensions(apq_exts(1, &sha256_hex(bad_field.as_bytes()))))
        .await;
    assert!(r.data.is_none());
    assert_eq!(apq_cache.len(), 0);

    // 3. Built-in max_depth (3) exceeded -> rejected and NOT registered.
    let too_deep = "{ node { child { child { label } } } }";
    let too_deep_hash = sha256_hex(too_deep.as_bytes());
    let r = server
        .execute(Request::new(too_deep).extensions(apq_exts(1, &too_deep_hash)))
        .await;
    assert!(r.data.is_none());
    assert!(
        r.errors[0]
            .message
            .contains("exceeds maximum allowed depth")
    );
    assert_eq!(apq_cache.len(), 0);

    // 4. MaxComplexityInstrumentation exceeded -> rejected and NOT registered.
    let too_complex = "{ items(first: 100) { label } }";
    let r = server
        .execute(
            Request::new(too_complex).extensions(apq_exts(1, &sha256_hex(too_complex.as_bytes()))),
        )
        .await;
    assert!(r.data.is_none());
    assert!(
        r.errors[0]
            .message
            .contains("exceeds maximum allowed complexity")
    );
    assert_eq!(apq_cache.len(), 0);

    // 5. PerRequest validation hook rejection (unauthenticated introspection) -> NOT registered.
    let introspect = "{ __schema { queryType { name } } }";
    let introspect_hash = sha256_hex(introspect.as_bytes());
    let r = server
        .execute(Request::new(introspect).extensions(apq_exts(1, &introspect_hash)))
        .await;
    assert!(r.data.is_none());
    assert_eq!(r.errors[0].message, "introspection requires admin");
    assert_eq!(apq_cache.len(), 0);

    // 6. Unvalidated ExecutionRequest (`validate(false)`) in artemis-core -> NOT registered.
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { ok: Boolean! }")
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .build()
        .unwrap();
    let apq = Arc::new(PersistedOperations::apq(ApqConfig::default()));
    let ok_query = "{ ok }";
    let ok_hash = sha256_hex(ok_query.as_bytes());
    let resp = execute(
        &schema,
        ExecutionRequest::new(ok_query)
            .validate(false)
            .extension(
                "persistedQuery",
                Value::object([
                    ("version", Value::Int(1)),
                    ("sha256Hash", Value::from(ok_hash.as_str())),
                ]),
            )
            .instrumentation(apq.clone()),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(apq.apq_cache().unwrap().len(), 0);
}

#[tokio::test]
async fn apq_works_with_document_cache_disabled_and_with_subscriptions() {
    let server = base_builder()
        .document_cache(None)
        .apq(ApqConfig::default())
        .build()
        .unwrap();
    assert!(server.document_cache().is_none());

    let sub_query = "subscription { ticks(count: 2) }";
    let sub_hash = sha256_hex(sub_query.as_bytes());

    // Hash-only miss on subscribe -> Err(PersistedQueryNotFound).
    let Err(err) = server
        .subscribe(Request::new("").extensions(apq_exts(1, &sub_hash)))
        .await
    else {
        panic!("expected APQ miss");
    };
    assert_eq!(err.errors[0].message, PERSISTED_QUERY_NOT_FOUND_MESSAGE);

    // Register via subscribe with query + hash.
    let mut s1 = server
        .subscribe(Request::new(sub_query).extensions(apq_exts(1, &sub_hash)))
        .await
        .expect("registered subscription");
    assert_eq!(
        s1.next().await.unwrap().to_json_string(),
        r#"{"data":{"ticks":1}}"#
    );
    assert_eq!(
        s1.next().await.unwrap().to_json_string(),
        r#"{"data":{"ticks":2}}"#
    );
    assert!(s1.next().await.is_none());

    // Hash-only hit on subscribe.
    let mut s2 = server
        .subscribe(Request::new("").extensions(apq_exts(1, &sub_hash)))
        .await
        .expect("APQ hit subscription");
    assert_eq!(
        s2.next().await.unwrap().to_json_string(),
        r#"{"data":{"ticks":1}}"#
    );
    assert_eq!(
        s2.next().await.unwrap().to_json_string(),
        r#"{"data":{"ticks":2}}"#
    );
    assert!(s2.next().await.is_none());
}

#[tokio::test]
async fn apq_bounds_and_flood_resistance_protect_hot_entries() {
    let server = base_builder()
        .apq(
            ApqConfig::new()
                .max_entries(8)
                .max_bytes(8 * 1024)
                .max_document_bytes(1024),
        )
        .build()
        .unwrap();

    // Register 4 hot legitimate queries and hit them repeatedly.
    let mut hot = Vec::new();
    for i in 0..4 {
        let q = format!("query Hot{i} {{ hello(name: \"hot{i}\") }}");
        let h = sha256_hex(q.as_bytes());
        server
            .execute(Request::new(&q).extensions(apq_exts(1, &h)))
            .await;
        for _ in 0..10 {
            let resp = server
                .execute(Request::new("").extensions(apq_exts(1, &h)))
                .await;
            assert!(resp.is_ok());
        }
        hot.push((q, h));
    }

    // Flood with 200 unique valid APQ registrations (one-shot junk).
    for i in 0..200 {
        let q = format!("query Junk{i} {{ hello(name: \"junk{i}\") }}");
        let h = sha256_hex(q.as_bytes());
        let resp = server
            .execute(Request::new(&q).extensions(apq_exts(1, &h)))
            .await;
        assert!(resp.is_ok());
    }

    let apq_cache = server.persisted_operations().unwrap().apq_cache().unwrap();
    assert!(
        apq_cache.len() <= 8,
        "APQ cache exceeded max_entries: {}",
        apq_cache.len()
    );
    assert!(apq_cache.bytes() <= 8 * 1024);

    // Every hot legitimate APQ entry must survive the one-shot flood!
    for (i, (_q, h)) in hot.iter().enumerate() {
        let resp = server
            .execute(Request::new("").extensions(apq_exts(1, h)))
            .await;
        assert_eq!(
            resp.to_json_string(),
            format!(r#"{{"data":{{"hello":"Hello, hot{i}!"}}}}"#),
            "hot APQ entry {i} was evicted by one-shot flood"
        );
    }

    // Normal (non-APQ) query flood must not touch APQ entries either.
    for i in 0..200 {
        let q = format!("query Plain{i} {{ hello(name: \"plain{i}\") }}");
        let resp = server.execute(Request::new(&q)).await;
        assert!(resp.is_ok());
    }
    for (i, (_q, h)) in hot.iter().enumerate() {
        let resp = server
            .execute(Request::new("").extensions(apq_exts(1, h)))
            .await;
        assert!(resp.is_ok(), "hot APQ entry {i} affected by plain flood");
    }

    // Oversized query (> max_document_bytes) executes normally but is not registered in APQ.
    let padding = " ".repeat(1100);
    let huge = format!("{{ {padding} hello }}");
    let huge_hash = sha256_hex(huge.as_bytes());
    let resp = server
        .execute(Request::new(&huge).extensions(apq_exts(1, &huge_hash)))
        .await;
    assert!(resp.is_ok());
    let miss = server
        .execute(Request::new("").extensions(apq_exts(1, &huge_hash)))
        .await;
    assert_eq!(miss.errors[0].message, PERSISTED_QUERY_NOT_FOUND_MESSAGE);
}

#[tokio::test]
async fn apq_shared_cache_shares_bounds_with_document_cache() {
    let shared = Arc::new(DocumentCache::with_config(
        DocumentCacheConfig::new().max_entries(16),
    ));
    let server = base_builder()
        .shared_document_cache(Arc::clone(&shared))
        .apq(ApqConfig::new().shared_cache(Arc::clone(&shared)))
        .build()
        .unwrap();

    let query = "{ hello }";
    let hash = sha256_hex(query.as_bytes());
    let reg = server
        .execute(Request::new(query).extensions(apq_exts(1, &hash)))
        .await;
    assert!(reg.is_ok());

    let hit = server
        .execute(Request::new("").extensions(apq_exts(1, &hash)))
        .await;
    assert!(hit.is_ok());
    assert!(shared.stats().hits >= 1);
    assert!(shared.len() <= 16);
}

// ---------------------------------------------------------------------------
// 2. Trusted store: manifest formats, allow-list on/off, custom OperationStore
// ---------------------------------------------------------------------------

#[test]
fn manifest_apollo_and_id_map_parsing_and_errors() {
    let mut built = OperationManifest::new();
    let h1 = built.insert_hashed("{ hello }");
    built.insert("custom-id", "{ secret }");
    let serialized = built.to_apollo_json();

    let parsed = OperationManifest::from_apollo_json(&serialized).expect("valid Apollo manifest");
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed.get(&h1), Some("{ hello }"));
    assert_eq!(parsed.get("custom-id"), Some("{ secret }"));

    // Apollo manifest with explicit name and type.
    let apollo_json = format!(
        r#"{{
            "format": "{APOLLO_MANIFEST_FORMAT}",
            "version": {APOLLO_MANIFEST_VERSION},
            "operations": [
                {{"id": "op1", "body": "query GetHello {{ hello }}", "name": "GetHello", "type": "query"}}
            ]
        }}"#
    );
    let m = OperationManifest::from_apollo_json(&apollo_json).unwrap();
    assert_eq!(m.operations()[0].name.as_deref(), Some("GetHello"));
    assert_eq!(m.operations()[0].operation_type.as_deref(), Some("query"));

    // Flat id -> body JSON map.
    let flat = OperationManifest::from_id_map_json(r#"{"a": "{ hello }", "b": "{ secret }"}"#)
        .expect("valid id map");
    assert_eq!(flat.len(), 2);
    assert_eq!(flat.get("a"), Some("{ hello }"));

    // Reject malformed manifests.
    assert!(OperationManifest::from_apollo_json("[]").is_err());
    assert!(
        OperationManifest::from_apollo_json(r#"{"format":"wrong","version":1,"operations":[]}"#)
            .is_err()
    );
    assert!(
        OperationManifest::from_apollo_json(
            r#"{"format":"apollo-persisted-query-manifest","version":2,"operations":[]}"#
        )
        .is_err()
    );
    assert!(
        OperationManifest::from_apollo_json(
            r#"{"format":"apollo-persisted-query-manifest","version":1,"operations":[{"id":"x","body":"{ a }"},{"id":"x","body":"{ b }"}]}"#
        )
        .is_err()
    );
    assert!(OperationManifest::from_id_map_json(r#"{"a": 123}"#).is_err());
}

#[tokio::test]
async fn trusted_store_allow_list_mode_security_and_anti_probing() {
    let mut manifest = OperationManifest::new();
    let allowed_query = "query SayHi($name: String) { hello(name: $name) }";
    let allowed_hash = manifest.insert_hashed(allowed_query);
    manifest.insert("short-id", "{ hello }");

    let counter = Arc::new(PhaseCounter::default());
    let server = base_builder()
        .trusted_operations(TrustedOperationsConfig::allow_list(manifest))
        .instrumentation(counter.clone())
        .build()
        .unwrap();

    // 1. Arbitrary document rejected BEFORE parsing.
    let arbitrary = server.execute(Request::new("{ secret }")).await;
    assert!(arbitrary.data.is_none());
    assert_eq!(arbitrary.errors[0].message, PERSISTED_QUERY_ONLY_MESSAGE);
    assert_eq!(
        arbitrary.errors[0].extensions.get("code"),
        Some(&Value::from(codes::PERSISTED_QUERY_ONLY))
    );
    assert_eq!(counter.parse.load(Ordering::SeqCst), 0);

    // 2. Document whose text EXACTLY matches a stored operation is STILL rejected before parsing!
    let matching_body = server.execute(Request::new(allowed_query)).await;
    assert_eq!(matching_body.errors, arbitrary.errors);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 0);

    // 3. Query + valid ID and query + unknown ID produce the exact same PersistedQueryOnly error.
    let query_plus_valid = server
        .execute(Request::new(allowed_query).extensions(apq_exts(1, &allowed_hash)))
        .await;
    let query_plus_unknown = server
        .execute(Request::new(allowed_query).extensions(apq_exts(1, "unknown-id")))
        .await;
    assert_eq!(query_plus_valid.errors, arbitrary.errors);
    assert_eq!(query_plus_unknown.errors, arbitrary.errors);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 0);

    // 4. Unknown ID vs malformed ID produce the exact same static error (no ID echoed!).
    let unknown_ext = server
        .execute(Request::new("").extensions(apq_exts(1, "does-not-exist-secret-probe")))
        .await;
    let unknown_doc_id =
        server
            .execute(Request::new("").document_id(
                "sha256:0000000000000000000000000000000000000000000000000000000000000000",
            ))
            .await;
    let malformed_ext = server
        .execute(Request::new("").extensions({
            let mut m = OrderedMap::new();
            m.insert("persistedQuery".to_owned(), Value::from("bogus"));
            m
        }))
        .await;
    assert_eq!(
        unknown_ext.errors[0].message,
        PERSISTED_QUERY_NOT_FOUND_MESSAGE
    );
    assert_eq!(
        unknown_ext.errors[0].extensions.get("code"),
        Some(&Value::from(codes::PERSISTED_QUERY_NOT_IN_LIST))
    );
    assert!(!unknown_ext.errors[0].message.contains("does-not-exist"));
    assert_eq!(unknown_doc_id.errors, unknown_ext.errors);
    assert_eq!(malformed_ext.errors, unknown_ext.errors);

    // 5. Cold hit on allowed hash via extensions.persistedQuery -> parses & validates once.
    let first = server
        .execute(
            Request::new("")
                .variable("name", "Ada")
                .extensions(apq_exts(1, &allowed_hash)),
        )
        .await;
    assert_eq!(
        first.to_json_string(),
        r#"{"data":{"hello":"Hello, Ada!"}}"#
    );
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);

    // 6. Warm hit via GraphQL-over-HTTP Appendix A `documentId: "sha256:<hex>"` -> skips parse & validate!
    let prefixed = format!("sha256:{allowed_hash}");
    let second = server
        .execute(
            Request::new("")
                .variable("name", "Grace")
                .document_id(prefixed),
        )
        .await;
    assert_eq!(
        second.to_json_string(),
        r#"{"data":{"hello":"Hello, Grace!"}}"#
    );
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);

    // 7. Custom non-hash ID via `documentId`.
    let custom = server
        .execute(Request::new("").document_id("short-id"))
        .await;
    assert_eq!(
        custom.to_json_string(),
        r#"{"data":{"hello":"Hello, world!"}}"#
    );
}

#[tokio::test]
async fn allow_list_cannot_be_combined_with_apq() {
    let manifest = OperationManifest::new().hashed_operation("{ hello }");
    let err = base_builder()
        .trusted_operations(TrustedOperationsConfig::allow_list(manifest))
        .apq(ApqConfig::default())
        .build()
        .expect_err("allow-list + APQ must be rejected at build time");
    assert!(
        err.diagnostics
            .iter()
            .any(|d| d.code == DiagnosticCode::InvalidPersistedOperations)
    );
}

#[tokio::test]
async fn permissive_trusted_store_never_evicted_by_apq_or_freeform_floods() {
    let mut manifest = OperationManifest::new();
    let trusted_query = "{ hello(name: \"trusted\") }";
    let trusted_id = manifest.insert_hashed(trusted_query);

    let counter = Arc::new(PhaseCounter::default());
    let server = base_builder()
        .document_cache(Some(DocumentCacheConfig::new().max_entries(4)))
        .trusted_operations(TrustedOperationsConfig::permissive(manifest))
        .apq(ApqConfig::new().max_entries(4))
        .instrumentation(counter.clone())
        .build()
        .unwrap();

    // Warm the trusted operation once.
    let r1 = server
        .execute(Request::new("").document_id(&trusted_id))
        .await;
    assert_eq!(
        r1.to_json_string(),
        r#"{"data":{"hello":"Hello, trusted!"}}"#
    );
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);

    // Flood both freeform queries and APQ registrations (100 each) + clear DocumentCache!
    for i in 0..100 {
        let q = format!("query Flood{i} {{ hello(name: \"f{i}\") }}");
        let h = sha256_hex(q.as_bytes());
        assert!(server.execute(Request::new(&q)).await.is_ok());
        assert!(
            server
                .execute(Request::new(&q).extensions(apq_exts(1, &h)))
                .await
                .is_ok()
        );
    }
    server.document_cache().unwrap().clear();
    server
        .persisted_operations()
        .unwrap()
        .apq_cache()
        .unwrap()
        .clear();

    let parses_before = counter.parse.load(Ordering::SeqCst);
    let validates_before = counter.validate.load(Ordering::SeqCst);

    // Trusted operation STILL hits its un-evictable validated slot with ZERO parse/validate!
    let r2 = server
        .execute(Request::new("").extensions(apq_exts(1, &trusted_id)))
        .await;
    assert_eq!(
        r2.to_json_string(),
        r#"{"data":{"hello":"Hello, trusted!"}}"#
    );
    assert_eq!(counter.parse.load(Ordering::SeqCst), parses_before);
    assert_eq!(counter.validate.load(Ordering::SeqCst), validates_before);
}

#[tokio::test]
async fn permissive_trusted_store_without_apq_rejects_id_and_body_together() {
    let manifest = OperationManifest::new().operation("op1", "{ hello }");
    let server = base_builder()
        .trusted_operations(TrustedOperationsConfig::permissive(manifest))
        .build()
        .unwrap();

    // Freeform query allowed.
    assert!(server.execute(Request::new("{ secret }")).await.is_ok());

    // ID + body rejected with CANNOT_SEND_PQ_ID_AND_BODY.
    let both = server
        .execute(Request::new("{ hello }").extensions(apq_exts(1, "op1")))
        .await;
    assert!(both.data.is_none());
    assert_eq!(
        both.errors[0].extensions.get("code"),
        Some(&Value::from(codes::CANNOT_SEND_PQ_ID_AND_BODY))
    );
}

#[tokio::test]
async fn custom_operation_store_trait_supports_source_and_validated() {
    struct CustomStore {
        entries: HashMap<String, StoredOperation>,
    }

    impl OperationStore for CustomStore {
        fn get(&self, id: &str) -> Option<StoredOperation> {
            self.entries.get(id).cloned()
        }
    }

    let pre_parsed = Arc::new(
        artemis_parser::parse("{ hello(name: \"PreValidated\") }")
            .into_result()
            .unwrap(),
    );
    let store = CustomStore {
        entries: HashMap::from([
            (
                "from-source".to_owned(),
                StoredOperation::source("{ hello }"),
            ),
            (
                "from-ast".to_owned(),
                StoredOperation::validated(Arc::clone(&pre_parsed)),
            ),
        ]),
    };

    let counter = Arc::new(PhaseCounter::default());
    let server = base_builder()
        .trusted_operations(TrustedOperationsConfig::allow_list_store(store))
        .instrumentation(counter.clone())
        .build()
        .unwrap();

    let r1 = server
        .execute(Request::new("").document_id("from-source"))
        .await;
    assert_eq!(r1.to_json_string(), r#"{"data":{"hello":"Hello, world!"}}"#);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);

    let r2 = server
        .execute(Request::new("").document_id("from-ast"))
        .await;
    assert_eq!(
        r2.to_json_string(),
        r#"{"data":{"hello":"Hello, PreValidated!"}}"#
    );
    // Validated AST skipped parse & built-in validate.
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.validate.load(Ordering::SeqCst), 1);
}

// ---------------------------------------------------------------------------
// 3. PerRequest validation hooks & built-in max_depth still apply on hits
// ---------------------------------------------------------------------------

#[tokio::test]
async fn per_request_validation_and_max_depth_still_reject_on_apq_and_trusted_hits() {
    let introspect = "{ __schema { queryType { name } } }";
    let introspect_hash = sha256_hex(introspect.as_bytes());

    // A) APQ: authenticated caller registers introspection; unauthenticated APQ hit MUST be rejected.
    let guard_apq = Arc::new(RequireAdminForIntrospection::default());
    let apq_server = base_builder()
        .apq(ApqConfig::default())
        .instrumentation(guard_apq.clone())
        .build()
        .unwrap();

    let ok = apq_server
        .execute(
            Request::new(introspect)
                .data(Admin)
                .extensions(apq_exts(1, &introspect_hash)),
        )
        .await;
    assert!(ok.is_ok());

    let denied = apq_server
        .execute(Request::new("").extensions(apq_exts(1, &introspect_hash)))
        .await;
    assert!(denied.data.is_none());
    assert_eq!(denied.errors[0].message, "introspection requires admin");
    assert_eq!(guard_apq.saw_already_validated.load(Ordering::SeqCst), 1);

    // B) Trusted allow-list: authenticated caller warms manifest slot; unauthenticated hit MUST be rejected.
    let deep_query = "{ node { child { child { label } } } }";
    let mut manifest = OperationManifest::new();
    manifest.insert("introspect", introspect);
    manifest.insert("deep", deep_query);

    let guard_trusted = Arc::new(RequireAdminForIntrospection::default());
    let trusted_server = base_builder()
        .max_depth(Some(3))
        .trusted_operations(TrustedOperationsConfig::allow_list(manifest))
        .instrumentation(guard_trusted.clone())
        .build()
        .unwrap();

    assert!(
        trusted_server
            .execute(Request::new("").document_id("introspect").data(Admin))
            .await
            .is_ok()
    );
    let denied_trusted = trusted_server
        .execute(Request::new("").document_id("introspect"))
        .await;
    assert!(denied_trusted.data.is_none());
    assert_eq!(
        denied_trusted.errors[0].message,
        "introspection requires admin"
    );
    assert_eq!(
        guard_trusted.saw_already_validated.load(Ordering::SeqCst),
        1
    );

    // Built-in `max_depth` still rejects a deep trusted operation.
    let deep_resp = trusted_server
        .execute(Request::new("").document_id("deep"))
        .await;
    assert!(deep_resp.data.is_none());
    assert!(
        deep_resp.errors[0]
            .message
            .contains("exceeds maximum allowed depth of 3")
    );
}

#[tokio::test]
async fn explicit_apq_not_supported_mode() {
    let server = base_builder()
        .persisted_operations(Arc::new(PersistedOperations::apq_not_supported()))
        .build()
        .unwrap();

    let resp = server
        .execute(Request::new("").extensions(apq_exts(1, &sha256_hex(b"{ hello }"))))
        .await;
    assert!(resp.data.is_none());
    assert_eq!(
        resp.errors[0].message,
        PERSISTED_QUERY_NOT_SUPPORTED_MESSAGE
    );
    assert_eq!(
        resp.errors[0].extensions.get("code"),
        Some(&Value::from(codes::PERSISTED_QUERY_NOT_SUPPORTED))
    );

    // Plain queries still succeed.
    assert!(server.execute(Request::new("{ hello }")).await.is_ok());
}
