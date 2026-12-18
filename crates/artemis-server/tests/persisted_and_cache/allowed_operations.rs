//! `Request::allowed_operations` on every route of the server: the
//! persisted fast path of `Server::execute` (each `__resolve_for_server`
//! answer), the full instrumentation chain, `subscribe` and
//! `execute_incremental`, with and without the document cache. A request
//! that may not run mutations (what `artemis-axum` sends for GET and HEAD)
//! never runs one, whatever resolves its document.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_server::{
    ApqConfig, FederatedTracingOptions, OperationManifest, OperationStore, OperationTypes, Request,
    Response, Server, ServerBuilder, StoredOperation, TrustedOperationsConfig, Value, codes,
    stream,
};

const BUMP: &str = "mutation { bump }";
const NO_MUTATIONS: OperationTypes = OperationTypes::ALL.without(OperationTypes::MUTATION);

fn builder(bumps: &Arc<AtomicUsize>) -> ServerBuilder {
    let bumps = Arc::clone(bumps);
    Server::builder()
        .sdl(
            "type Query { hello: String! } type Mutation { bump: Int! } \
             type Subscription { ticks: Int! }",
        )
        .query("hello", |_| Ok("hi"))
        .mutation("bump", move |_| {
            let n = bumps.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(i64::try_from(n).unwrap())
        })
        .subscription("ticks", |_| Ok(stream::iter(0..2)))
        .incremental_delivery(true)
}

use crate::{Observer, apq};

fn code(response: &Response) -> Option<&str> {
    response
        .errors
        .first()
        .and_then(|e| e.extensions.get("code"))
        .and_then(Value::as_str)
}

#[track_caller]
fn assert_refused(response: &Response) {
    assert!(response.data.is_none(), "{}", response.to_json_string());
    assert_eq!(
        code(response),
        Some(codes::OPERATION_NOT_ALLOWED),
        "{}",
        response.to_json_string()
    );
}

#[track_caller]
fn assert_ran(response: &Response) {
    assert!(
        response.errors.is_empty() && response.data.is_some(),
        "{}",
        response.to_json_string()
    );
}

struct Store(HashMap<&'static str, StoredOperation>);
impl OperationStore for Store {
    fn get(&self, id: &str) -> Option<StoredOperation> {
        self.0.get(id).cloned()
    }
}

#[derive(Clone, Copy, Debug)]
enum Persisted {
    Apq,
    Permissive,
    PermissiveApq,
    CustomStore,
}

/// Each configuration on the fast path (`observer == false`, no tracing)
/// and on the full chain, with the document cache on and off.
fn configurations() -> Vec<(Persisted, bool, bool)> {
    let mut v = Vec::new();
    for p in [
        Persisted::Apq,
        Persisted::Permissive,
        Persisted::PermissiveApq,
        Persisted::CustomStore,
    ] {
        for cache in [true, false] {
            for observer in [false, true] {
                v.push((p, cache, observer));
            }
        }
    }
    v
}

fn server(bumps: &Arc<AtomicUsize>, p: Persisted, cache: bool, observer: bool) -> Server {
    let manifest = || {
        OperationManifest::new()
            .operation("bump-op", BUMP)
            .operation("hello-op", "{ hello }")
    };
    let mut b = builder(bumps);
    b = match p {
        Persisted::Apq => b.apq(ApqConfig::default()),
        Persisted::Permissive => {
            b.trusted_operations(TrustedOperationsConfig::permissive(manifest()))
        }
        Persisted::PermissiveApq => b
            .trusted_operations(TrustedOperationsConfig::permissive(manifest()))
            .apq(ApqConfig::default()),
        Persisted::CustomStore => {
            let doc = Arc::new(artemis_parser::parse(BUMP).into_result().unwrap());
            b.trusted_operations(TrustedOperationsConfig::permissive_store(Arc::new(Store(
                HashMap::from([
                    ("bump-op", StoredOperation::source(BUMP)),
                    ("bump-validated", StoredOperation::validated(doc)),
                ]),
            ))))
        }
    };
    if !cache {
        b = b.document_cache(None);
    }
    if observer {
        b = b.instrumentation(Observer);
    }
    b.build().unwrap()
}

fn restricted(request: Request) -> Request {
    request.allowed_operations(NO_MUTATIONS)
}

/// `Server::execute`: every answer of the persisted resolution
/// (`PlainQuery`, `NeedsFullPipeline` for an APQ registration and a cold
/// manifest entry or store source, `ValidatedHit` for an APQ hit or a
/// validated store entry, `ValidatedSharedHit` for a warm manifest entry),
/// on the fast path and the full chain.
#[tokio::test]
async fn execute_refuses_a_mutation_on_every_route() {
    for (p, cache, observer) in configurations() {
        let row = format!("{p:?} cache={cache} observer={observer}");
        let bumps = Arc::new(AtomicUsize::new(0));
        let server = server(&bumps, p, cache, observer);
        let mut runs = 0;

        // Text (`PlainQuery` on the fast path).
        assert_refused(&server.execute(restricted(Request::new(BUMP))).await);
        assert_ran(&server.execute(restricted(Request::new("{ hello }"))).await);

        if matches!(p, Persisted::Apq | Persisted::PermissiveApq) {
            // A registration (`NeedsFullPipeline`) is refused, and registers
            // nothing.
            let register = Request::new(BUMP).extensions(apq(BUMP));
            assert_refused(&server.execute(restricted(register)).await);
            let lookup = server.execute(Request::new("").extensions(apq(BUMP))).await;
            assert_eq!(
                code(&lookup),
                Some(codes::PERSISTED_QUERY_NOT_FOUND),
                "{row}"
            );
            // Registered unrestricted, the hit (`ValidatedHit`) is refused.
            let register = Request::new(BUMP).extensions(apq(BUMP));
            assert_ran(&server.execute(register).await);
            runs += 1;
            let hit = Request::new("").extensions(apq(BUMP));
            assert_refused(&server.execute(restricted(hit)).await);
        }
        if matches!(p, Persisted::Permissive | Persisted::PermissiveApq) {
            // Cold (`NeedsFullPipeline`), then warm (`ValidatedSharedHit`).
            let by_id = || Request::new("").document_id("bump-op");
            assert_refused(&server.execute(restricted(by_id())).await);
            assert_ran(&server.execute(by_id()).await);
            runs += 1;
            assert_refused(&server.execute(restricted(by_id())).await);
            let hello = restricted(Request::new("").document_id("hello-op"));
            assert_ran(&server.execute(hello).await);
        }
        if matches!(p, Persisted::CustomStore) {
            for id in ["bump-op", "bump-validated"] {
                let by_id = Request::new("").document_id(id);
                assert_refused(&server.execute(restricted(by_id)).await);
            }
        }
        assert_eq!(bumps.load(Ordering::SeqCst), runs, "{row}");
    }
}

/// `subscribe` and `execute_incremental` always take the full chain: they
/// refuse a persisted mutation, and a subscription still streams (GraphQL
/// over SSE on GET).
#[tokio::test]
async fn streams_refuse_a_mutation_and_run_a_subscription() {
    for (p, cache, observer) in configurations() {
        let row = format!("{p:?} cache={cache} observer={observer}");
        let bumps = Arc::new(AtomicUsize::new(0));
        let server = server(&bumps, p, cache, observer);
        let requests = || {
            let mut v = vec![Request::new(BUMP)];
            match p {
                Persisted::Apq => {}
                Persisted::Permissive | Persisted::PermissiveApq | Persisted::CustomStore => {
                    v.push(Request::new("").document_id("bump-op"));
                }
            }
            v
        };
        for request in requests() {
            let Err(response) = server.subscribe(restricted(request)).await else {
                panic!("{row}: subscribed to a refused mutation");
            };
            assert_refused(&response);
        }
        for request in requests() {
            let Err(response) = server.execute_incremental(restricted(request)).await else {
                panic!("{row}: executed a refused mutation");
            };
            assert_refused(&response);
        }
        let mut ticks = server
            .subscribe(restricted(Request::new("subscription { ticks }")))
            .await
            .unwrap_or_else(|r| panic!("{row}: {}", r.to_json_string()));
        let mut events = Vec::new();
        while let Some(event) = ticks.next().await {
            events.push(event.to_json_string());
        }
        assert_eq!(
            events,
            [r#"{"data":{"ticks":0}}"#, r#"{"data":{"ticks":1}}"#],
            "{row}"
        );
        assert_eq!(bumps.load(Ordering::SeqCst), 0, "{row}");
    }
}

/// With federated tracing (a `REQUEST` hook that resolves nothing) the
/// refusal is still a request error, with no `data`.
#[tokio::test]
async fn a_traced_request_is_refused_too() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let server = builder(&bumps)
        .federated_tracing(FederatedTracingOptions::new())
        .apq(ApqConfig::default())
        .build()
        .unwrap();
    assert_refused(&server.execute(restricted(Request::new(BUMP))).await);
    assert_ran(
        &server
            .execute(Request::new(BUMP).extensions(apq(BUMP)))
            .await,
    );
    assert_refused(
        &server
            .execute(restricted(Request::new("").extensions(apq(BUMP))))
            .await,
    );
    assert_eq!(bumps.load(Ordering::SeqCst), 1);
}

/// The default request allows everything.
#[tokio::test]
async fn the_default_request_runs_a_mutation() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let server = builder(&bumps).build().unwrap();
    assert_eq!(Request::new("").allowed_operations, OperationTypes::ALL);
    assert_ran(&server.execute(Request::new(BUMP)).await);
    assert_eq!(bumps.load(Ordering::SeqCst), 1);
}
