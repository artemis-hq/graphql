//! Regression and equivalence tests for persisted operations
//! (`spec/PersistedApq.tla`).

use std::sync::Arc;

use artemis_core::persisted::ServerPersistedResolution;
use artemis_core::{
    ApqConfig, DocumentCache, ExecutionRequest, ExecutionResponse, Instrumentation, OrderedMap,
    PersistedOperations, Schema, SchemaBuilder, TrustedOperationsConfig, Value, execute,
    sha256_hex,
};

fn schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl("type Query { hello: String! deep: Query }")
        .sync_resolver("Query", "hello", |_| Ok(Value::from("hi")))
        .sync_resolver("Query", "deep", |_| Ok(Value::object([("x", Value::Null)])))
        .build()
        .expect("valid schema")
}

fn pq_ext(hash: &str) -> OrderedMap<String, Value> {
    let mut pq = OrderedMap::new();
    pq.insert("version".to_owned(), Value::Int(1));
    pq.insert("sha256Hash".to_owned(), Value::from(hash));
    let mut ext = OrderedMap::new();
    ext.insert("persistedQuery".to_owned(), Value::Object(pq));
    ext
}

fn has_data(resp: &ExecutionResponse) -> bool {
    resp.errors.is_empty() && resp.data.is_some()
}

/// Trace (asis/PersistedApqAsIs.cfg, RegistrationSticks): instrumentation
/// order `[DocumentCache, PersistedOperations]`. A plain query fills the
/// cache; the registration (`query` + hash) is served by the outer cache, so
/// the `DocumentOnly` persisted validate hook is skipped and the document is
/// never registered: every later hash-only request is `PersistedQueryNotFound`.
#[tokio::test]
async fn apq_registers_when_an_outer_document_cache_serves_the_registration() {
    let schema = schema();
    let cache: Arc<dyn Instrumentation> = Arc::new(DocumentCache::new());
    let persisted: Arc<dyn Instrumentation> = Arc::new(PersistedOperations::apq(ApqConfig::new()));
    let query = "{ hello }";
    let hash = sha256_hex(query.as_bytes());
    let run = |req: ExecutionRequest| {
        let schema = &schema;
        let cache = Arc::clone(&cache);
        let persisted = Arc::clone(&persisted);
        async move {
            execute(
                schema,
                req.instrumentation(cache).instrumentation(persisted),
            )
            .await
        }
    };

    assert!(has_data(&run(ExecutionRequest::new(query)).await));
    let register = run(ExecutionRequest::new(query).extensions(pq_ext(&hash))).await;
    assert!(has_data(&register), "{:?}", register.errors);
    let lookup = run(ExecutionRequest::new("").extensions(pq_ext(&hash))).await;
    assert!(has_data(&lookup), "{:?}", lookup.errors);
}

/// The server's order (`[PersistedOperations, DocumentCache]`) already
/// registered on a cache hit; it still does.
#[tokio::test]
async fn apq_registers_when_an_inner_document_cache_serves_the_registration() {
    let schema = schema();
    let cache: Arc<dyn Instrumentation> = Arc::new(DocumentCache::new());
    let persisted: Arc<dyn Instrumentation> = Arc::new(PersistedOperations::apq(ApqConfig::new()));
    let query = "{ hello }";
    let hash = sha256_hex(query.as_bytes());
    let run = |req: ExecutionRequest| {
        let schema = &schema;
        let cache = Arc::clone(&cache);
        let persisted = Arc::clone(&persisted);
        async move {
            execute(
                schema,
                req.instrumentation(persisted).instrumentation(cache),
            )
            .await
        }
    };
    assert!(has_data(&run(ExecutionRequest::new(query)).await));
    assert!(has_data(
        &run(ExecutionRequest::new(query).extensions(pq_ext(&hash))).await
    ));
    assert!(has_data(
        &run(ExecutionRequest::new("").extensions(pq_ext(&hash))).await
    ));
}

/// An APQ registration of a document deeper than `max_depth` is rejected
/// and not registered, whichever order the cache is in.
#[tokio::test]
async fn apq_never_registers_a_document_over_the_depth_limit() {
    let schema = schema();
    let query = "{ deep { deep { deep { hello } } } }";
    let hash = sha256_hex(query.as_bytes());
    for cache_outer in [false, true] {
        let cache: Arc<dyn Instrumentation> = Arc::new(DocumentCache::new());
        let persisted: Arc<dyn Instrumentation> =
            Arc::new(PersistedOperations::apq(ApqConfig::new()));
        let run = |req: ExecutionRequest, max_depth| {
            let schema = &schema;
            let cache = Arc::clone(&cache);
            let persisted = Arc::clone(&persisted);
            async move {
                let req = if cache_outer {
                    req.instrumentation(cache).instrumentation(persisted)
                } else {
                    req.instrumentation(persisted).instrumentation(cache)
                };
                execute(schema, req.max_depth(max_depth)).await
            }
        };
        // Cached without a depth limit, then registered under a limit of 2.
        assert!(has_data(&run(ExecutionRequest::new(query), None).await));
        let register = run(
            ExecutionRequest::new(query).extensions(pq_ext(&hash)),
            Some(2),
        )
        .await;
        assert!(!has_data(&register));
        let lookup = run(ExecutionRequest::new("").extensions(pq_ext(&hash)), None).await;
        assert_eq!(
            lookup.errors.first().map(|e| e.message.as_str()),
            Some("PersistedQueryNotFound"),
            "cache_outer = {cache_outer}"
        );
    }
}

// ---------------------------------------------------------------------------
// Route equivalence: `__resolve_for_server` (artemis-server's fast route when
// no other instrumentation is installed) against `on_request_start` on the
// full pipeline, for every request shape and configuration.
// ---------------------------------------------------------------------------

const QUERY: &str = "{ hello }";

type MakePersisted = fn() -> PersistedOperations;

fn configs() -> Vec<(&'static str, MakePersisted)> {
    fn manifest() -> artemis_core::OperationManifest {
        let mut m = artemis_core::OperationManifest::new();
        m.insert_hashed(QUERY);
        m.insert("custom-id", "{ deep { hello } }");
        m
    }
    vec![
        ("apq", || PersistedOperations::apq(ApqConfig::new())),
        ("not_supported", PersistedOperations::apq_not_supported),
        ("allow_list", || {
            PersistedOperations::trusted(TrustedOperationsConfig::allow_list(manifest()))
        }),
        ("permissive", || {
            PersistedOperations::trusted(TrustedOperationsConfig::permissive(manifest()))
        }),
        ("permissive_apq", || {
            PersistedOperations::trusted_and_apq(
                TrustedOperationsConfig::permissive(manifest()),
                ApqConfig::new(),
            )
            .expect("permissive")
        }),
    ]
}

/// One request shape: `(query, document_id, extensions)`.
fn shapes() -> Vec<(String, Option<String>, OrderedMap<String, Value>)> {
    let good = sha256_hex(QUERY.as_bytes());
    let unknown = sha256_hex(b"{ other }");
    let queries = ["", QUERY, "{ deep { hello } }"];
    let ids: Vec<Option<String>> = vec![
        None,
        Some(String::new()),
        Some("custom-id".to_owned()),
        Some("unknown-id".to_owned()),
        Some(format!("sha256:{good}")),
    ];
    let mut exts = vec![
        OrderedMap::new(),
        pq_ext(&good),
        pq_ext(&unknown),
        pq_ext("not-hex"),
    ];
    let mut v2 = pq_ext(&good);
    if let Some(Value::Object(pq)) = v2.get_mut("persistedQuery") {
        pq.insert("version".to_owned(), Value::Int(2));
    }
    exts.push(v2);
    let mut malformed = OrderedMap::new();
    malformed.insert("persistedQuery".to_owned(), Value::from("x"));
    exts.push(malformed);

    let mut out = Vec::new();
    for q in queries {
        for id in &ids {
            for ext in &exts {
                out.push((q.to_owned(), id.clone(), ext.clone()));
            }
        }
    }
    out
}

fn request(q: &str, id: Option<&String>, ext: &OrderedMap<String, Value>) -> ExecutionRequest {
    let mut req = ExecutionRequest::new(q).extensions(ext.clone());
    req.document_id = id.cloned();
    req
}

/// What artemis-server's `Server::execute` does with a resolution.
async fn run_server_route(
    schema: &Schema,
    persisted: &Arc<PersistedOperations>,
    q: &str,
    id: Option<&String>,
    ext: &OrderedMap<String, Value>,
) -> ExecutionResponse {
    match persisted.__resolve_for_server(q, id.map(String::as_str), ext) {
        ServerPersistedResolution::Respond(resp) => resp,
        ServerPersistedResolution::ValidatedSharedHit(insts) => {
            execute(
                schema,
                ExecutionRequest::new(q).shared_instrumentations(insts),
            )
            .await
        }
        ServerPersistedResolution::ValidatedHit(inst) => {
            execute(schema, ExecutionRequest::new(q).instrumentation(inst)).await
        }
        ServerPersistedResolution::PlainQuery => execute(schema, ExecutionRequest::new(q)).await,
        ServerPersistedResolution::NeedsFullPipeline(decision) => {
            let mut req = request(q, id, ext)
                .instrumentation(Arc::clone(persisted) as Arc<dyn Instrumentation>);
            decision.attach(&mut req);
            execute(schema, req).await
        }
    }
}

#[tokio::test]
async fn server_route_and_hook_route_agree_on_every_request_shape() {
    let schema = schema();
    let shapes = shapes();
    for (name, make) in configs() {
        for warm in [false, true] {
            // Two identical instances; warm both the same way (register the
            // APQ document and fill the manifest slots) when `warm`.
            let a = Arc::new(make());
            let b = Arc::new(make());
            if warm {
                for p in [&a, &b] {
                    let ext = pq_ext(&sha256_hex(QUERY.as_bytes()));
                    for req in [
                        request(QUERY, None, &ext),
                        request("", None, &ext),
                        request("", Some(&"custom-id".to_owned()), &OrderedMap::new()),
                    ] {
                        let _ = execute(
                            &schema,
                            req.instrumentation(Arc::clone(p) as Arc<dyn Instrumentation>),
                        )
                        .await;
                    }
                }
            }
            for (q, id, ext) in &shapes {
                let hooks = execute(
                    &schema,
                    request(q, id.as_ref(), ext)
                        .instrumentation(Arc::clone(&a) as Arc<dyn Instrumentation>),
                )
                .await;
                let server = run_server_route(&schema, &b, q, id.as_ref(), ext).await;
                assert_eq!(
                    hooks.to_json_string(),
                    server.to_json_string(),
                    "{name} warm={warm} query={q:?} id={id:?} ext={ext:?}"
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------
// One decision per request (artemis-server PR #60's P-2): the server route
// used to decide in `__resolve_for_server` and again in `on_request_start`.
// ---------------------------------------------------------------------------

struct CountingStore(std::sync::atomic::AtomicUsize);

impl artemis_core::OperationStore for CountingStore {
    fn get(&self, id: &str) -> Option<artemis_core::StoredOperation> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        (id == "op").then(|| artemis_core::StoredOperation::source(QUERY))
    }
}

/// Before the fix the same request called the store twice (once in
/// `__resolve_for_server`, once more in `on_request_start` on the full
/// pipeline it asked for).
#[tokio::test]
async fn a_request_needing_the_full_pipeline_looks_up_the_store_once() {
    let schema = schema();
    let store = Arc::new(CountingStore(std::sync::atomic::AtomicUsize::new(0)));
    let persisted = Arc::new(PersistedOperations::trusted(
        TrustedOperationsConfig::allow_list_store(Arc::clone(&store)),
    ));
    let id = Some("op".to_owned());
    let resolution = persisted.__resolve_for_server("", id.as_deref(), &OrderedMap::new());
    assert!(matches!(
        resolution,
        ServerPersistedResolution::NeedsFullPipeline(_)
    ));
    drop(resolution);
    store.0.store(0, std::sync::atomic::Ordering::SeqCst);

    let resp = run_server_route(&schema, &persisted, "", id.as_ref(), &OrderedMap::new()).await;
    assert!(has_data(&resp), "{:?}", resp.errors);
    assert_eq!(store.0.load(std::sync::atomic::Ordering::SeqCst), 1);

    // The hook route alone also looks it up once.
    store.0.store(0, std::sync::atomic::Ordering::SeqCst);
    let resp = execute(
        &schema,
        request("", id.as_ref(), &OrderedMap::new())
            .instrumentation(Arc::clone(&persisted) as Arc<dyn Instrumentation>),
    )
    .await;
    assert!(has_data(&resp));
    assert_eq!(store.0.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// A decision carried for one instance is not used by another.
#[tokio::test]
async fn a_carried_decision_is_only_used_by_the_instance_that_made_it() {
    let schema = schema();
    let mut manifest = artemis_core::OperationManifest::new();
    manifest.insert("op", QUERY);
    let a = PersistedOperations::trusted(TrustedOperationsConfig::allow_list(manifest));
    let b = Arc::new(PersistedOperations::trusted(
        TrustedOperationsConfig::allow_list(artemis_core::OperationManifest::new()),
    ));
    let ServerPersistedResolution::NeedsFullPipeline(decision) =
        a.__resolve_for_server("", Some("op"), &OrderedMap::new())
    else {
        panic!("a cold manifest entry needs the full pipeline");
    };
    let mut req = request("", Some(&"op".to_owned()), &OrderedMap::new())
        .instrumentation(b as Arc<dyn Instrumentation>);
    decision.attach(&mut req);
    let resp = execute(&schema, req).await;
    assert!(!has_data(&resp), "b's own allow-list rejects the id");
}
