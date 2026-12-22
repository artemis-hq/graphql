#![allow(missing_docs)]

//! Startup and runtime latency benchmarks for `artemis-code-first`:
//! - `startup/schema_build`: walking Rust types into `TypeRegistry` -> AST
//! - `startup/schema_to_sdl`: printing the generated schema to canonical SDL
//! - `startup/server_build`: full `Schema` build + `ServerBuilder::build`
//! - `request/{hand,code_first}/*`: per-request execution vs hand-written
//!
//! Run with: `cargo bench -p artemis-code-first --bench code_first`
//! (deterministic allocations: `--bench code_first_allocs`).

mod support;

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use support::{Store, Workload};

fn bench_startup(c: &mut Criterion) {
    let store = Store::new(200);
    let schema = support::build_schema(&store);
    let mut group = c.benchmark_group("startup");
    group.bench_function("schema_build", |b| {
        b.iter(|| black_box(support::build_schema(&store)));
    });
    group.bench_function("schema_to_sdl", |b| {
        b.iter(|| black_box(schema.to_sdl()));
    });
    group.bench_function("server_build", |b| {
        b.iter(|| black_box(support::build_code_first_server(&store)));
    });
    group.finish();
}

fn bench_requests(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let store = Store::new(200);
    let hand = support::build_hand_written_server(&store);
    let cf = support::build_code_first_server(&store);
    let mut group = c.benchmark_group("request");
    for w in Workload::all() {
        w.assert_equivalent(&rt, &hand, &cf);
        group.bench_with_input(BenchmarkId::new("hand", w.name), &w, |b, w| {
            b.iter(|| rt.block_on(async { black_box(w.run(&hand).await) }));
        });
        group.bench_with_input(BenchmarkId::new("code_first", w.name), &w, |b, w| {
            b.iter(|| rt.block_on(async { black_box(w.run(&cf).await) }));
        });
    }
    group.finish();
}

criterion_group!(benches, bench_startup, bench_requests);
criterion_main!(benches);
