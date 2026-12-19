#![allow(missing_docs)]

//! Criterion latency benchmarks for `artemis-server`.
//!
//! Each workload is measured twice — through the
//! server and through hand-wired `artemis-core` / `artemis-federation` on
//! the same SDL and resolver logic — so the difference is the framework's
//! abstraction tax:
//!
//! - `startup/{server,core}`: SDL load, resolver registration and (server
//!   only) verification, for a plain schema, the compatibility `products`
//!   subgraph, and the generated medium SDL
//! - `request/{server,core}`: per-request execution with context and DI,
//!   dynamic resolver dispatch, per-request dataloaders, custom scalars,
//!   error mapping, and `_entities`
//! - `subscription_event/{server,core}`: one event of an established
//!   subscription (small, list-heavy, and dataloader-backed with fresh
//!   loaders per event), reported as events per second
//! - `subscribe/{server,core}`: subscribe and execute the first event
//!
//! Run with:
//! `cargo bench -p artemis-server --bench server`
//! (compare runs with `--save-baseline <name>` / `--baseline <name>`).

mod support;

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use support::{CacheWorkload, PersistedWorkload, Startup, SubscriptionWorkload, Workload};

fn bench_startup(c: &mut Criterion) {
    let mut group = c.benchmark_group("startup");
    group.sample_size(20);
    for w in Startup::all() {
        group.throughput(Throughput::Bytes(w.sdl.len() as u64));
        group.bench_with_input(BenchmarkId::new("server", w.name), &w, |b, w| {
            b.iter(|| black_box(w.server()));
        });
        group.bench_with_input(BenchmarkId::new("core", w.name), &w, |b, w| {
            b.iter(|| black_box(w.core()));
        });
    }
    group.finish();
}

fn bench_requests(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut group = c.benchmark_group("request");
    for w in Workload::all() {
        w.assert_equivalent(&rt);
        group.throughput(Throughput::Elements(w.fields));
        group.bench_with_input(BenchmarkId::new("server", w.name), &w, |b, w| {
            b.iter(|| rt.block_on(async { black_box(w.run_server().await) }));
        });
        group.bench_with_input(BenchmarkId::new("core", w.name), &w, |b, w| {
            b.iter(|| rt.block_on(async { black_box(w.run_core().await) }));
        });
    }
    group.finish();
}

fn bench_subscriptions(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let workloads = SubscriptionWorkload::all();
    let mut group = c.benchmark_group("subscription_event");
    group.throughput(Throughput::Elements(1));
    for w in &workloads {
        w.assert_equivalent(&rt);
        let mut server = rt.block_on(w.subscribe_server());
        let mut core = rt.block_on(w.subscribe_core());
        group.bench_function(BenchmarkId::new("server", w.name), |b| {
            b.iter(|| rt.block_on(async { black_box(server.next().await) }));
        });
        group.bench_function(BenchmarkId::new("core", w.name), |b| {
            b.iter(|| rt.block_on(async { black_box(core.next().await) }));
        });
    }
    group.finish();

    let mut group = c.benchmark_group("subscribe");
    for w in &workloads {
        group.bench_function(BenchmarkId::new("server", w.name), |b| {
            b.iter(|| rt.block_on(async { black_box(w.subscribe_server().await.next().await) }));
        });
        group.bench_function(BenchmarkId::new("core", w.name), |b| {
            b.iter(|| rt.block_on(async { black_box(w.subscribe_core().await.next().await) }));
        });
    }
    group.finish();
}

fn bench_document_cache(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut group = c.benchmark_group("document_cache");
    for w in CacheWorkload::all() {
        w.assert_equivalent(&rt);
        // Warm up the hit server once.
        rt.block_on(
            w.hit_server
                .execute(artemis_server::Request::new(w.query.as_str())),
        );

        group.bench_function(BenchmarkId::new("hit", w.name), |b| {
            b.iter(|| {
                rt.block_on(async {
                    black_box(
                        w.hit_server
                            .execute(artemis_server::Request::new(w.query.as_str()))
                            .await,
                    )
                })
            });
        });

        let mut idx = 0usize;
        group.bench_function(BenchmarkId::new("miss", w.name), |b| {
            b.iter(|| {
                // Clear before each batch wrap so every iteration is a true
                // cache miss (parse + validate + store).
                if idx.is_multiple_of(w.miss_queries.len())
                    && let Some(cache) = w.miss_server.document_cache()
                {
                    cache.clear();
                }
                let q = &w.miss_queries[idx % w.miss_queries.len()];
                idx = idx.wrapping_add(1);
                rt.block_on(async {
                    black_box(
                        w.miss_server
                            .execute(artemis_server::Request::new(q.as_str()))
                            .await,
                    )
                })
            });
        });

        group.bench_function(BenchmarkId::new("off", w.name), |b| {
            b.iter(|| {
                rt.block_on(async {
                    black_box(
                        w.off_server
                            .execute(artemis_server::Request::new(w.query.as_str()))
                            .await,
                    )
                })
            });
        });
    }
    group.finish();
}

fn bench_persisted_operations(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut group = c.benchmark_group("persisted_operations");
    for w in PersistedWorkload::all() {
        w.warm_and_assert_equivalent(&rt);

        group.bench_function(BenchmarkId::new("apq_hit", w.name), |b| {
            b.iter(|| {
                rt.block_on(async { black_box(w.apq_server.execute(w.apq_request()).await) })
            });
        });

        group.bench_function(BenchmarkId::new("trusted_allow_list_hit", w.name), |b| {
            b.iter(|| {
                rt.block_on(async {
                    black_box(w.trusted_server.execute(w.trusted_request()).await)
                })
            });
        });

        group.bench_function(BenchmarkId::new("plain_cache_hit", w.name), |b| {
            b.iter(|| {
                rt.block_on(async {
                    black_box(
                        w.plain_server
                            .execute(artemis_server::Request::new(w.query.as_str()))
                            .await,
                    )
                })
            });
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_startup,
    bench_requests,
    bench_subscriptions,
    bench_document_cache,
    bench_persisted_operations
);
criterion_main!(benches);
