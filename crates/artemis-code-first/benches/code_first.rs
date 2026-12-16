#![allow(missing_docs)]

//! Startup and runtime latency benchmarks for `artemis-code-first`:
//!
//! - `code_first_startup/schema_build`: `Schema::builder()...build()` on a ~25-type schema
//! - `code_first_startup/schema_to_sdl`: rendering the built AST to SDL
//! - `code_first_startup/server_build`: full `Schema` build + `ServerBuilder::register().build()`
//! - `code_first_request/{hand,code_first}`: per-request execution vs hand-written `artemis-server`
//!
//! Run with: `cargo bench -p artemis-code-first --bench code_first`

mod support;

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use support::{Store, Workload};

fn bench_startup(c: &mut Criterion) {
    let store = Store::new(200);
    let schema_for_sdl = support::build_schema();
    let mut group = c.benchmark_group("code_first_startup");
    group.bench_function("schema_build", |b| {
        b.iter(|| black_box(support::build_schema()));
    });
    group.bench_function("schema_to_sdl", |b| {
        b.iter(|| black_box(schema_for_sdl.to_sdl()));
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
    let sdl = support::build_schema().to_sdl();
    let hand = support::build_hand_server(&sdl, &store);
    let cf = support::build_code_first_server(&store);
    let mut group = c.benchmark_group("code_first_request");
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
