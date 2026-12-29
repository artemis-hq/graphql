//! Regression tests for the findings of `spec/Pipeline.tla`: what a built
//! server's instrumentation pipeline says about itself, and the two routes
//! `Server::execute` takes through it (see `spec/README.md`).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_server::{
    ApqConfig, FederatedTracingOptions, OperationManifest, OperationStore, OrderedMap,
    PersistedOperations, Request, Server, ServerBuilder, StoredOperation, TrustedOperationsConfig,
    Value, sha256_hex, stream,
};

fn builder() -> ServerBuilder {
    Server::builder()
        .sdl("type Query { hello: String! }")
        .query("hello", |_| Ok("world"))
}

/// P-1: federated tracing is a `REQUEST`-phase instrumentation, but it never
/// resolves a request without `query` text. A server with tracing and no
/// persisted operations told transports it did, so `artemis-axum` passed a
/// hash-only APQ request (what Apollo Router sends a subgraph with APQ on) to
/// `execute`, which answered with a syntax error instead of
/// `PERSISTED_QUERY_NOT_SUPPORTED`, the answer the router falls back on.
#[test]
fn federated_tracing_alone_does_not_handle_persisted_requests() {
    let server = builder()
        .federated_tracing(FederatedTracingOptions::new())
        .build()
        .unwrap();
    assert!(server.has_federated_tracing());
    assert!(!server.handles_persisted_requests());

    // Every combination that does resolve them still says so.
    let with_apq = builder()
        .federated_tracing(FederatedTracingOptions::new())
        .apq(ApqConfig::default())
        .build()
        .unwrap();
    assert!(with_apq.handles_persisted_requests());
    let plain = builder().build().unwrap();
    assert!(!plain.handles_persisted_requests());
    let no_cache = builder().document_cache(None).build().unwrap();
    assert!(!no_cache.handles_persisted_requests());
}

/// P-3: a caller's instrumentation with a `REQUEST` hook that only observes
/// (the shape of `artemis-opentelemetry`'s, which has every phase) made the
/// server claim it resolves requests without `query` text, the same
/// symptom as P-1 through a user instrumentation. Whether it does is now
/// its own answer, `Instrumentation::supplies_documents`.
struct RequestObserver;
impl artemis_core::Instrumentation for RequestObserver {}

/// A caller's resolver of `documentId`s, which says so.
struct IdResolver;
impl artemis_core::Instrumentation for IdResolver {
    fn phases(&self) -> artemis_core::InstrumentationPhases {
        artemis_core::InstrumentationPhases::REQUEST
    }
    fn supplies_documents(&self) -> bool {
        true
    }
    fn on_request_start(
        &self,
        ctx: &mut artemis_core::RequestContext<'_>,
    ) -> artemis_core::RequestAction {
        if ctx.document_id() == Some("hello-op") {
            ctx.set_query("{ hello }");
        }
        artemis_core::RequestAction::Continue
    }
}

#[test]
fn an_observing_request_hook_does_not_handle_persisted_requests() {
    for b in [
        builder().instrumentation(RequestObserver),
        builder()
            .instrumentation(RequestObserver)
            .federated_tracing(FederatedTracingOptions::new()),
        builder()
            .instrumentation(RequestObserver)
            .persisted_operations(Arc::new(PersistedOperations::apq_not_supported())),
        builder().outer_instrumentation(RequestObserver),
        builder()
            .outer_instrumentation(RequestObserver)
            .document_cache(None),
        builder()
            .outer_instrumentation(RequestObserver)
            .federated_tracing(FederatedTracingOptions::new()),
        builder()
            .outer_instrumentation(RequestObserver)
            .persisted_operations(Arc::new(PersistedOperations::apq_not_supported())),
    ] {
        let server = b.build().unwrap();
        assert!(server.has_instrumentations());
        assert!(!server.handles_persisted_requests());
    }
}

/// A caller's instrumentation that supplies documents still gets requests
/// without `query` text through to execution, alone, beside an observer,
/// and behind federated tracing — whether registered in the inner or outer
/// ring.
#[tokio::test]
async fn a_supplying_instrumentation_handles_persisted_requests() {
    for b in [
        builder().instrumentation(IdResolver),
        builder()
            .instrumentation(RequestObserver)
            .instrumentation(IdResolver),
        builder()
            .federated_tracing(FederatedTracingOptions::new())
            .instrumentation(IdResolver),
        builder().outer_instrumentation(IdResolver),
        builder()
            .outer_instrumentation(RequestObserver)
            .outer_instrumentation(IdResolver),
        builder()
            .outer_instrumentation(IdResolver)
            .instrumentation(RequestObserver),
        builder()
            .federated_tracing(FederatedTracingOptions::new())
            .outer_instrumentation(IdResolver),
    ] {
        let server = b.build().unwrap();
        assert!(server.handles_persisted_requests());
        let response = server
            .execute(Request::new("").document_id("hello-op"))
            .await;
        assert_eq!(response.to_json_string(), r#"{"data":{"hello":"world"}}"#);
    }
}

struct CountingStore {
    gets: AtomicUsize,
    entries: HashMap<&'static str, StoredOperation>,
}

impl OperationStore for CountingStore {
    fn get(&self, id: &str) -> Option<StoredOperation> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.entries.get(id).cloned()
    }
}

/// Both routes of `Server::execute` (the persisted fast path of a server
/// with no other instrumentation, and the full instrumentation chain) give
/// the same response for every kind of trusted-store hit.
#[tokio::test]
async fn trusted_store_routes_agree() {
    let doc = Arc::new(artemis_parser::parse("{ hello }").into_result().unwrap());
    for (id, op) in [
        ("source", StoredOperation::source("{ hello }")),
        ("validated", StoredOperation::validated(Arc::clone(&doc))),
    ] {
        let mut responses = Vec::new();
        for with_observer in [false, true] {
            let store = Arc::new(CountingStore {
                gets: AtomicUsize::new(0),
                entries: HashMap::from([(id, op.clone())]),
            });
            let mut b = builder()
                .trusted_operations(TrustedOperationsConfig::allow_list_store(store.clone()));
            if with_observer {
                b = b.instrumentation(Observer);
            }
            let server = b.build().unwrap();
            let response = server.execute(Request::new("").document_id(id)).await;
            assert_eq!(
                store.gets.load(Ordering::SeqCst),
                1,
                "{id} with_observer={with_observer}"
            );
            responses.push(response.to_json_string());
        }
        assert_eq!(responses[0], responses[1], "{id}");
        assert_eq!(responses[0], r#"{"data":{"hello":"world"}}"#);
    }
}

use crate::{Observer, apq_exts_values as pq};

#[derive(Clone, Copy, Debug)]
enum Persisted {
    Apq,
    AllowList,
    Permissive,
    PermissiveApq,
    NotSupported,
}

#[derive(Clone, Copy, Debug)]
enum ObserverPlacement {
    None,
    Inner,
    Outer,
}

fn persisted_builder(kind: Persisted, cache: bool, observer: ObserverPlacement) -> ServerBuilder {
    let mut manifest = OperationManifest::new();
    manifest.insert("op1", "{ hello }");
    manifest.insert("deep", DEEP);
    let mut b = Server::builder()
        .sdl("type Query { hello: String! node: Node! } type Node { child: Node! label: String! }")
        .query("hello", |_| Ok("world"))
        .query("node", |_| Ok(Value::Object(OrderedMap::new())))
        .resolver("Node", "child", |_| Ok(Value::Object(OrderedMap::new())))
        .resolver("Node", "label", |_| Ok("n"))
        .max_depth(Some(4));
    b = match kind {
        Persisted::Apq => b.apq(ApqConfig::default()),
        Persisted::AllowList => b.trusted_operations(TrustedOperationsConfig::allow_list(manifest)),
        Persisted::Permissive => {
            b.trusted_operations(TrustedOperationsConfig::permissive(manifest))
        }
        Persisted::PermissiveApq => b
            .trusted_operations(TrustedOperationsConfig::permissive(manifest))
            .apq(ApqConfig::default()),
        Persisted::NotSupported => {
            b.persisted_operations(Arc::new(PersistedOperations::apq_not_supported()))
        }
    };
    if !cache {
        b = b.document_cache(None);
    }
    match observer {
        ObserverPlacement::None => b,
        ObserverPlacement::Inner => b.instrumentation(Observer),
        ObserverPlacement::Outer => b.outer_instrumentation(Observer),
    }
}

const DEEP: &str = "{ node { child { child { child { child { label } } } } } }";

fn hash(q: &str) -> Value {
    Value::String(sha256_hex(q.as_bytes()))
}

/// Every request kind the persisted-operations resolution distinguishes, in
/// an order that registers, hits, warms and misses.
fn script() -> Vec<Request> {
    let q2 = "{ __typename hello }";
    let mut malformed = OrderedMap::new();
    malformed.insert("persistedQuery".to_owned(), Value::String("x".to_owned()));
    vec![
        Request::new("{ hello }"),
        Request::new(""),
        Request::new("").extensions(pq(Value::Int(1), hash(q2))),
        Request::new(q2).extensions(pq(Value::Int(1), hash(q2))),
        Request::new("").extensions(pq(Value::Int(1), hash(q2))),
        Request::new(q2).extensions(pq(Value::Int(1), hash(q2))),
        Request::new(q2).extensions(pq(Value::Int(1), hash("{ hello }"))),
        Request::new(q2).extensions(malformed.clone()),
        Request::new("").extensions(malformed),
        Request::new("").extensions(pq(Value::Int(2), hash(q2))),
        Request::new("").document_id("op1"),
        Request::new("").document_id("op1"),
        Request::new("").document_id("nope"),
        Request::new("")
            .document_id("op1")
            .extensions(pq(Value::Int(1), hash(q2))),
        Request::new("{ hello }").document_id("op1"),
        Request::new("").extensions(pq(Value::Int(1), Value::String("op1".to_owned()))),
        Request::new(DEEP).extensions(pq(Value::Int(1), hash(DEEP))),
        Request::new("").extensions(pq(Value::Int(1), hash(DEEP))),
        Request::new("").document_id("deep"),
        Request::new("").document_id("deep"),
        Request::new("subscription { x }"),
    ]
}

/// The property `Pipeline.tla` checks as `RoutesAgree`, run on the real
/// server: for every persisted-operations configuration, with and without
/// the document cache, the fast path and the full chain (with either an inner
/// or an outer observer) answer every request of the script the same way and
/// leave the caches in the same state.
#[tokio::test]
async fn persisted_routes_agree_on_every_request_kind() {
    for kind in [
        Persisted::Apq,
        Persisted::AllowList,
        Persisted::Permissive,
        Persisted::PermissiveApq,
        Persisted::NotSupported,
    ] {
        for cache in [true, false] {
            let fast = persisted_builder(kind, cache, ObserverPlacement::None)
                .build()
                .unwrap();
            let full_inner = persisted_builder(kind, cache, ObserverPlacement::Inner)
                .build()
                .unwrap();
            let full_outer = persisted_builder(kind, cache, ObserverPlacement::Outer)
                .build()
                .unwrap();
            for (i, ((a, b), c)) in script().into_iter().zip(script()).zip(script()).enumerate() {
                let ra = fast.execute(a).await.to_json_string();
                let rb = full_inner.execute(b).await.to_json_string();
                let rc = full_outer.execute(c).await.to_json_string();
                assert_eq!(ra, rb, "{kind:?} cache={cache} inner request #{i}");
                assert_eq!(ra, rc, "{kind:?} cache={cache} outer request #{i}");
            }
            let stats = |s: &Server| {
                (
                    s.document_cache().map(|c| c.stats()),
                    s.persisted_operations()
                        .and_then(|p| p.apq_cache())
                        .map(|c| c.stats()),
                )
            };
            assert_eq!(
                stats(&fast),
                stats(&full_inner),
                "{kind:?} cache={cache} inner"
            );
            assert_eq!(
                stats(&fast),
                stats(&full_outer),
                "{kind:?} cache={cache} outer"
            );
        }
    }
}

#[derive(Clone)]
struct Echo;
impl artemis_dataloader::BatchLoader for Echo {
    type Key = i64;
    type Value = i64;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
        std::future::ready(Ok(keys.iter().map(|&k| (k, k)).collect()))
    }
}

/// `Ctx::request_extensions` reads the request's `extensions` from the
/// request scope (a server with loaders) or from the lighter extensions
/// entry (without): every route and entry point sees the same map.
#[tokio::test]
async fn request_extensions_agree_on_every_route() {
    let q = "{ ext }";
    let ext = |hashed: bool| {
        let mut e = if hashed {
            pq(Value::Int(1), hash(q))
        } else {
            OrderedMap::new()
        };
        e.insert("k".to_owned(), Value::String("v".to_owned()));
        e
    };
    for loaders in [false, true] {
        for observer in [false, true] {
            let mut b = Server::builder()
                .sdl("type Query { ext: String! } type Subscription { ext: String! }")
                .query("ext", |ctx| {
                    Ok(ctx
                        .request_extensions()
                        .and_then(|e| e.get("k"))
                        .and_then(Value::as_str)
                        .unwrap_or("none")
                        .to_owned())
                })
                .subscription("ext", |ctx| {
                    let k = ctx
                        .request_extensions()
                        .and_then(|e| e.get("k"))
                        .and_then(Value::as_str)
                        .unwrap_or("none")
                        .to_owned();
                    Ok(stream::iter([k]))
                })
                .apq(ApqConfig::default());
            if loaders {
                b = b.loader(Echo);
            }
            if observer {
                b = b.instrumentation(Observer);
            }
            let server = b.build().unwrap();
            let expect = r#"{"data":{"ext":"v"}}"#;
            let ctx = format!("loaders={loaders} observer={observer}");
            // Plain query, the APQ registration, then the hash-only hit.
            for (query, hashed) in [(q, false), (q, true), ("", true)] {
                let r = server
                    .execute(Request::new(query).extensions(ext(hashed)))
                    .await;
                assert_eq!(r.to_json_string(), expect, "{ctx} {query:?} {hashed}");
            }
            let mut sub = server
                .subscribe(Request::new("subscription { ext }").extensions(ext(false)))
                .await
                .expect("subscribed");
            let event = sub.next().await.unwrap();
            assert_eq!(event.to_json_string(), expect, "{ctx} subscribe");
            let mut inc = server
                .execute_incremental(Request::new(q).extensions(ext(false)))
                .await
                .expect("executed");
            assert_eq!(
                inc.next().await.unwrap().to_json_string(),
                expect,
                "{ctx} incremental"
            );
        }
    }
}
