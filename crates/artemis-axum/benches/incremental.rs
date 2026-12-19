#![allow(missing_docs)]

//! Criterion benchmarks for incremental delivery over HTTP, in process
//! (`tower::ServiceExt::oneshot`, body read to the end):
//!
//! - `http_defer/*`: `{ hello ... @defer { slow } }` answered as one merged
//!   JSON response (`Accept: application/json`) vs a `multipart/mixed`
//!   response of two parts.
//! - `http_stream/N`: `@stream(initialCount: 0)` over a list-stream
//!   resolver of N items as `multipart/mixed` (one part per item); frame
//!   throughput in parts.
//!
//! Run with:
//! `cargo bench -p artemis-axum --bench incremental`

mod support;

use std::hint::black_box;

use artemis_axum::GraphQL;
use artemis_server::Value;
use axum::body::Body;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use http::Request;
use http_body_util::BodyExt;
use tower::ServiceExt;

use support::incremental::server;

/// Runs inside the measured closures, so it stays separate from
/// `support::incremental::post_request`, which builds its body differently:
/// sharing one would shift this benchmark's or `incremental_allocs`' baseline.
fn post(query: &str, accept: &'static str) -> Request<Body> {
    let body = Value::object([("query", Value::from(query))]).to_json_string();
    Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", accept)
        .body(Body::from(body))
        .unwrap()
}

async fn roundtrip(service: &GraphQL, request: Request<Body>) -> usize {
    let response = service.clone().oneshot(request).await.unwrap();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    black_box(bytes.len())
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

fn bench_http(c: &mut Criterion) {
    let rt = rt();
    let service = GraphQL::new(server());
    let deferred = "{ hello ... @defer { slow } }";

    let mut group = c.benchmark_group("http_defer");
    group.bench_function("merged_json", |b| {
        b.iter(|| rt.block_on(roundtrip(&service, post(deferred, "application/json"))));
    });
    group.bench_function("multipart", |b| {
        b.iter(|| rt.block_on(roundtrip(&service, post(deferred, "multipart/mixed"))));
    });
    group.finish();

    let mut group = c.benchmark_group("http_stream");
    for n in [10_u64, 100, 1_000, 10_000] {
        group.throughput(Throughput::Elements(n));
        let query = format!("{{ numbers(n: {n}) @stream(initialCount: 0) }}");
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, _| {
            b.iter(|| rt.block_on(roundtrip(&service, post(&query, "multipart/mixed"))));
        });
    }
    group.finish();
}

criterion_group!(benches, bench_http);
criterion_main!(benches);
