#![allow(missing_docs)]

//! Criterion latency benchmarks for `artemis-federation`.
//!
//! Workloads:
//! - Subgraph schema transformation (startup): `transform` alone and the full
//!   `SubgraphBuilder::build` (transform + core schema build + federation
//!   validation) for the compatibility `products` schema and the medium SDL
//! - `_service { sdl }` execution
//! - `_entities` routing and `_Any` coercion across 1–1k representations:
//!   single-type and mixed-type batches, and `@requires` resolution
//!   (throughput is reported per representation)
//!
//! Run with:
//! `cargo bench -p artemis-federation --bench federation`

mod support;

use std::hint::black_box;
use std::sync::Arc;

use artemis_bench::corpora::federation::{BATCH_SIZES, ENTITIES_QUERY, EntityMix, PRODUCTS_SDL};
use artemis_bench::corpora::graphql;
use artemis_core::{ExecutionRequest, execute_document};
use artemis_federation::{
    FederatedTracingInstrumentation, FederatedTracingOptions, FederatedTracingRequest,
    SubgraphBuilder, TransformedSubgraph, auto_import_federation_directives,
};
use artemis_parser::{parse, parse_type_system};
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

fn bench_transform(c: &mut Criterion) {
    let medium_sdl = graphql::medium_sdl();
    let large_sdl = graphql::large_sdl();
    let mut group = c.benchmark_group("subgraph_transform");
    for (name, sdl) in [
        ("products", PRODUCTS_SDL),
        ("medium_sdl", medium_sdl.as_str()),
        ("large_sdl", large_sdl.as_str()),
    ] {
        group.throughput(Throughput::Bytes(sdl.len() as u64));
        group.bench_with_input(BenchmarkId::new("transform", name), sdl, |b, src| {
            b.iter(|| {
                black_box(TransformedSubgraph::from_sdl(black_box(src)).expect("transforms"))
            });
        });
        group.bench_with_input(BenchmarkId::new("build", name), sdl, |b, src| {
            b.iter(|| {
                black_box(
                    SubgraphBuilder::new()
                        .add_sdl(black_box(src))
                        .build()
                        .expect("builds"),
                )
            });
        });
    }
    group.finish();
}

fn bench_auto_import(c: &mut Criterion) {
    let medium_sdl = graphql::medium_sdl().replace(
        r#"import: ["@key", "@shareable", "@external", "@requires", "@provides", "@tag"]"#,
        r#"import: ["@key"]"#,
    );
    let large_sdl = graphql::large_sdl().replace(
        r#"import: ["@key", "@shareable", "@external", "@requires", "@provides", "@tag"]"#,
        r#"import: ["@key"]"#,
    );
    let mut group = c.benchmark_group("link_auto_import");
    for (name, sdl) in [
        ("medium_sdl", medium_sdl.as_str()),
        ("large_sdl", large_sdl.as_str()),
    ] {
        let parsed = parse_type_system(sdl).into_result().expect("valid sdl");
        group.throughput(Throughput::Bytes(sdl.len() as u64));
        group.bench_function(name, |b| {
            b.iter_batched(
                || vec![parsed.clone()],
                |mut docs| {
                    black_box(
                        auto_import_federation_directives(&mut docs).expect("auto-import succeeds"),
                    )
                },
                BatchSize::SmallInput,
            );
        });
    }
    group.finish();
}

fn bench_service(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let products = support::products_subgraph();
    let medium = SubgraphBuilder::new()
        .add_sdl(&graphql::medium_sdl())
        .build()
        .expect("medium subgraph builds");
    let doc = parse("{ _service { sdl } }").into_result().unwrap();
    let req = ExecutionRequest::new("").validate(false);

    let mut group = c.benchmark_group("service_sdl");
    for (name, subgraph) in [("products", &products), ("medium_sdl", &medium)] {
        group.throughput(Throughput::Bytes(subgraph.sdl().len() as u64));
        group.bench_function(name, |b| {
            b.iter(|| {
                rt.block_on(async {
                    black_box(execute_document(subgraph.schema(), &doc, &req).await)
                })
            });
        });
    }
    group.finish();
}

fn bench_entities(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let subgraph = support::products_subgraph();
    let doc = parse(ENTITIES_QUERY).into_result().unwrap();

    for mix in [
        EntityMix::SingleType,
        EntityMix::MixedTypes,
        EntityMix::Requires,
    ] {
        let mut group = c.benchmark_group(format!("entities/{}", mix.label()));
        for &n in &BATCH_SIZES {
            let req = support::entities_request(n, mix);
            group.throughput(Throughput::Elements(n as u64));
            group.bench_with_input(BenchmarkId::from_parameter(n), &req, |b, req| {
                b.iter(|| {
                    rt.block_on(async {
                        let resp = execute_document(subgraph.schema(), &doc, req).await;
                        debug_assert!(resp.errors.is_empty(), "{:?}", resp.errors);
                        black_box(resp)
                    })
                });
            });
        }
        group.finish();
    }

    let mixed_async = support::products_mixed_async_subgraph();
    let mut group = c.benchmark_group("entities/mixed_sync_async");
    let req = support::entities_request(100, EntityMix::MixedTypes);
    group.throughput(Throughput::Elements(100));
    group.bench_with_input(BenchmarkId::from_parameter(100), &req, |b, req| {
        b.iter(|| {
            rt.block_on(async {
                let resp = execute_document(mixed_async.schema(), &doc, req).await;
                debug_assert!(resp.errors.is_empty(), "{:?}", resp.errors);
                black_box(resp)
            })
        });
    });
    group.finish();
}

fn bench_ftv1(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let subgraph = support::products_subgraph();
    let doc = parse(ENTITIES_QUERY).into_result().unwrap();
    let tracer = Arc::new(FederatedTracingInstrumentation::new());

    let mut group = c.benchmark_group("ftv1/entities_mixed_100");
    group.throughput(Throughput::Elements(100));

    let req_absent =
        support::entities_request(100, EntityMix::MixedTypes).shared_instrumentations(Arc::from([
            tracer.clone() as Arc<dyn artemis_core::Instrumentation>,
        ]));
    group.bench_function("header_absent", |b| {
        b.iter(|| {
            rt.block_on(async {
                let resp = execute_document(subgraph.schema(), &doc, &req_absent).await;
                debug_assert!(resp.extensions.get("ftv1").is_none());
                black_box(resp)
            })
        });
    });

    let req_present = support::entities_request(100, EntityMix::MixedTypes)
        .data(FederatedTracingRequest::Ftv1)
        .shared_instrumentations(Arc::from(
            [tracer as Arc<dyn artemis_core::Instrumentation>],
        ));
    group.bench_function("header_present", |b| {
        b.iter(|| {
            rt.block_on(async {
                let resp = execute_document(subgraph.schema(), &doc, &req_present).await;
                debug_assert!(resp.extensions.get("ftv1").is_some());
                black_box(resp)
            })
        });
    });

    let custom_only = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new().include_trivial_fields(false),
    ));
    let req_custom_only = support::entities_request(100, EntityMix::MixedTypes)
        .data(FederatedTracingRequest::Ftv1)
        .shared_instrumentations(Arc::from([
            custom_only as Arc<dyn artemis_core::Instrumentation>
        ]));
    group.bench_function("custom_only", |b| {
        b.iter(|| {
            rt.block_on(async {
                let resp = execute_document(subgraph.schema(), &doc, &req_custom_only).await;
                debug_assert!(resp.extensions.get("ftv1").is_some());
                black_box(resp)
            })
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_transform,
    bench_auto_import,
    bench_service,
    bench_entities,
    bench_ftv1
);
criterion_main!(benches);
