#![allow(missing_docs)]

//! Criterion benchmarks for incremental delivery (`@defer` / `@stream`) in
//! `artemis-core`:
//!
//! - `unused/*` (the leading number): the cost of the directives being
//!   *available but unused*. `option_off` vs `option_on` runs the same
//!   query without directives through `execute` on a schema without and
//!   with `incremental_delivery(true)`; `if_false` runs it with
//!   `@defer(if: false)` and `@stream(if: false)` through
//!   `execute_incremental` (one payload, byte-identical to `execute`).
//! - `first_payload/*`: time to the initial payload. `execute` is the whole
//!   non-incremental response; `defer` is `execute_incremental` up to its
//!   first payload; `defer_all` drains every payload (the incremental tax
//!   is `defer_all - execute`).
//! - `stream_items/{sync,async}/N`: `@stream(initialCount: 0)` over a list of
//!   N items (10..10k), all payloads drained; throughput in items. `sync` is
//!   a list resolved at once (the rest in one payload), `async` an async
//!   list resolver (one item per payload).
//! - `nested_defer/D`: D nested `@defer` fragments, all payloads drained.
//!
//! Run with:
//! `cargo bench -p artemis-core --bench incremental`

mod support;

use std::hint::black_box;

use artemis_core::{Value, execute, execute_incremental};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

use support::incremental_fixtures::{
    DEFERRED_QUERY, IF_FALSE_QUERY, PLAIN_QUERY, SHARED_DEDUP, SIBLINGS_DEFER, SIBLINGS_PLAIN,
    bag_root, dl_request, dl_root, drain, nested_defer_query, request, root, schema,
};

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

fn bench_unused(c: &mut Criterion) {
    let rt = rt();
    let off = schema(false);
    let on = schema(true);
    let root = root(100, 0);

    let mut group = c.benchmark_group("unused");
    group.bench_function("option_off", |b| {
        b.iter(|| rt.block_on(execute(&off, request(PLAIN_QUERY, &root))));
    });
    group.bench_function("option_on", |b| {
        b.iter(|| rt.block_on(execute(&on, request(PLAIN_QUERY, &root))));
    });
    group.bench_function("execute_incremental", |b| {
        b.iter(|| rt.block_on(drain(&on, request(PLAIN_QUERY, &root))));
    });
    group.bench_function("if_false", |b| {
        b.iter(|| rt.block_on(drain(&on, request(IF_FALSE_QUERY, &root))));
    });
    group.finish();
}

fn bench_first_payload(c: &mut Criterion) {
    let rt = rt();
    let on = schema(true);
    let root = root(100, 0);

    let mut group = c.benchmark_group("first_payload");
    group.bench_function("execute", |b| {
        b.iter(|| rt.block_on(execute(&on, request(PLAIN_QUERY, &root))));
    });
    group.bench_function("defer", |b| {
        b.iter(|| {
            rt.block_on(async {
                let mut stream = execute_incremental(&on, request(DEFERRED_QUERY, &root))
                    .await
                    .unwrap();
                black_box(stream.next().await)
            })
        });
    });
    group.bench_function("defer_all", |b| {
        b.iter(|| rt.block_on(drain(&on, request(DEFERRED_QUERY, &root))));
    });
    group.finish();
}

fn bench_stream_items(c: &mut Criterion) {
    let rt = rt();
    let on = schema(true);
    let mut group = c.benchmark_group("stream_items");
    for n in [10_usize, 100, 1_000, 10_000] {
        group.throughput(Throughput::Elements(n as u64));
        let root = root(n, 0);
        if n == 1_000 {
            let plain = "{ items { id name } }";
            group.bench_with_input(BenchmarkId::new("plain", n), &n, |b, _| {
                b.iter(|| rt.block_on(execute(&on, request(plain, &root))));
            });
        }
        let sync = "{ items @stream(initialCount: 0) { id name } }";
        group.bench_with_input(BenchmarkId::new("sync", n), &n, |b, _| {
            b.iter(|| rt.block_on(drain(&on, request(sync, &root))));
        });
        let asynchronous =
            format!("{{ asyncItems(n: {n}) @stream(initialCount: 0) {{ id name }} }}");
        let empty = Value::Null;
        group.bench_with_input(BenchmarkId::new("async", n), &n, |b, _| {
            b.iter(|| rt.block_on(drain(&on, request(&asynchronous, &empty))));
        });
    }
    group.finish();
}

fn bench_defer_shapes(c: &mut Criterion) {
    let rt = rt();
    let on = schema(true);
    let root = bag_root();

    let mut group = c.benchmark_group("defer_shapes");
    group.bench_function("siblings_8_plain", |b| {
        b.iter(|| rt.block_on(execute(&on, request(SIBLINGS_PLAIN, &root))));
    });
    group.bench_function("siblings_8", |b| {
        b.iter(|| rt.block_on(drain(&on, request(SIBLINGS_DEFER, &root))));
    });
    group.bench_function("shared_dedup", |b| {
        b.iter(|| rt.block_on(drain(&on, request(SHARED_DEDUP, &root))));
    });
    group.finish();
}

fn bench_stream_dataloader(c: &mut Criterion) {
    let rt = rt();
    let on = schema(true);
    let root = dl_root(100);
    let empty = Value::Null;

    let mut group = c.benchmark_group("stream_dataloader");
    group.throughput(Throughput::Elements(100));
    group.bench_function("plain_100", |b| {
        b.iter(|| rt.block_on(execute(&on, dl_request("{ dlItems { id label } }", &root))));
    });
    group.bench_function("sync_100", |b| {
        b.iter(|| {
            rt.block_on(drain(
                &on,
                dl_request("{ dlItems @stream(initialCount: 0) { id label } }", &root),
            ))
        });
    });
    group.bench_function("async_100", |b| {
        b.iter(|| {
            rt.block_on(drain(
                &on,
                dl_request(
                    "{ asyncDlItems(n: 100) @stream(initialCount: 0) { id label } }",
                    &empty,
                ),
            ))
        });
    });
    group.finish();
}

fn bench_nested_defer(c: &mut Criterion) {
    let rt = rt();
    let on = schema(true);
    let mut group = c.benchmark_group("nested_defer");
    for depth in [1_usize, 4, 16] {
        let root = root(0, depth);
        let query = nested_defer_query(depth);
        group.bench_with_input(BenchmarkId::from_parameter(depth), &depth, |b, _| {
            b.iter(|| rt.block_on(drain(&on, request(&query, &root))));
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_unused,
    bench_first_payload,
    bench_defer_shapes,
    bench_stream_items,
    bench_stream_dataloader,
    bench_nested_defer
);
criterion_main!(benches);
