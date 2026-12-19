//! Deterministic per-payload allocations for incremental delivery over
//! `multipart/mixed`, GraphQL over SSE, and `graphql-transport-ws` (in
//! process), against pulling the same payloads straight from
//! `Server::execute_incremental`.
//!
//! - **Per streamed payload**: `numbers(n: 2000)` minus `numbers(n: 1000)`
//!   divided by 1,000 (and `items(n: 200)` minus `items(n: 100)` divided by
//!   100), so request setup and teardown cancel out.
//! - **Whole `@defer` request**: `{ hello ... @defer { slow } }` across
//!   merged JSON, multipart, SSE and WebSocket.
//!
//! Run with:
//! `cargo bench -p artemis-axum --features ws --bench incremental_allocs`

mod stream;
mod support;

use std::hint::black_box;

use artemis_axum::GraphQL;
use artemis_axum::ws::GraphQLWs;
use artemis_bench::alloc::{AllocReport, CountingAllocator, measure_allocs, print_alloc_table};
use artemis_server::Request;
use stream::{sse_all, ws_all};
use support::incremental::{direct_all, merged_json, multipart_all, server};

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

const SHORT: u64 = 1_000;
const LONG: u64 = 2_000;
const OBJ_SHORT: u64 = 100;
const OBJ_LONG: u64 = 200;

type Run<'a> = Box<dyn Fn(&str) -> usize + 'a>;

fn minus(long: AllocReport, short: AllocReport) -> AllocReport {
    AllocReport {
        allocs: long.allocs.saturating_sub(short.allocs),
        deallocs: long.deallocs.saturating_sub(short.deallocs),
        reallocs: long.reallocs.saturating_sub(short.reallocs),
        bytes_allocated: long.bytes_allocated.saturating_sub(short.bytes_allocated),
        bytes_deallocated: long
            .bytes_deallocated
            .saturating_sub(short.bytes_deallocated),
        peak_live_bytes: long.peak_live_bytes.saturating_sub(short.peak_live_bytes),
        net_live_bytes: long.net_live_bytes - short.net_live_bytes,
    }
}

fn main() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let server = server();
    let ws = GraphQLWs::new(server.clone()).max_operations(100);
    let http = GraphQL::new(server.clone()).sse_keep_alive(None);

    let short_num = format!("{{ numbers(n: {SHORT}) @stream(initialCount: 0) }}");
    let long_num = format!("{{ numbers(n: {LONG}) @stream(initialCount: 0) }}");
    let short_obj = format!("{{ items(n: {OBJ_SHORT}) @stream(initialCount: 0) {{ id name }} }}");
    let long_obj = format!("{{ items(n: {OBJ_LONG}) @stream(initialCount: 0) {{ id name }} }}");

    // Warm up.
    for _ in 0..2 {
        rt.block_on(direct_all(&server, &short_num, true));
        rt.block_on(multipart_all(&http, &short_num));
        rt.block_on(sse_all(&http, &short_num));
        rt.block_on(ws_all(&ws, &short_num));
    }

    let runs: [(&str, Run<'_>); 5] = [
        (
            "Server::execute_incremental (pull)",
            Box::new(|q| rt.block_on(direct_all(&server, q, false))),
        ),
        (
            "Server::execute_incremental (pull + JSON)",
            Box::new(|q| rt.block_on(direct_all(&server, q, true))),
        ),
        (
            "Multipart in process",
            Box::new(|q| rt.block_on(multipart_all(&http, q))),
        ),
        (
            "SSE in process",
            Box::new(|q| rt.block_on(sse_all(&http, q))),
        ),
        (
            "WebSocket in process",
            Box::new(|q| rt.block_on(ws_all(&ws, q))),
        ),
    ];

    let mut num_rows = Vec::new();
    for (name, run) in &runs {
        let (n_s, short) = measure_allocs(|| black_box(run(&short_num)));
        let (n_l, long) = measure_allocs(|| black_box(run(&long_num)));
        assert_eq!((n_l - n_s) as u64, LONG - SHORT, "{name}");
        num_rows.push((*name, LONG - SHORT, minus(long, short)));
    }
    println!("\n=== per streamed scalar payload: numbers(n: {LONG}) minus numbers(n: {SHORT}) ===");
    print_alloc_table(&num_rows);

    let mut obj_rows = Vec::new();
    for (name, run) in &runs {
        black_box(run(&short_obj));
        let (n_s, short) = measure_allocs(|| black_box(run(&short_obj)));
        let (n_l, long) = measure_allocs(|| black_box(run(&long_obj)));
        assert_eq!((n_l - n_s) as u64, OBJ_LONG - OBJ_SHORT, "{name} (obj)");
        obj_rows.push((*name, OBJ_LONG - OBJ_SHORT, minus(long, short)));
    }
    println!(
        "\n=== per streamed object payload: items(n: {OBJ_LONG}) minus items(n: {OBJ_SHORT}) ==="
    );
    print_alloc_table(&obj_rows);

    let deferred = "{ hello ... @defer { slow } }";
    let mut defer_rows = Vec::new();
    let (_, r) = measure_allocs(|| black_box(rt.block_on(server.execute(Request::new(deferred)))));
    defer_rows.push(("Server::execute (merged)", 1, r));

    let (_, r) = measure_allocs(|| black_box(rt.block_on(direct_all(&server, deferred, false))));
    defer_rows.push(("Server::execute_incremental (pull)", 1, r));

    let (_, r) = measure_allocs(|| black_box(rt.block_on(merged_json(&http, deferred))));
    defer_rows.push(("HTTP merged JSON", 1, r));

    let (_, r) = measure_allocs(|| black_box(rt.block_on(multipart_all(&http, deferred))));
    defer_rows.push(("Multipart in process", 1, r));

    let (_, r) = measure_allocs(|| black_box(rt.block_on(sse_all(&http, deferred))));
    defer_rows.push(("SSE in process", 1, r));

    let (_, r) = measure_allocs(|| black_box(rt.block_on(ws_all(&ws, deferred))));
    defer_rows.push(("WebSocket in process", 1, r));

    println!("\n=== whole @defer request: {{ hello ... @defer {{ slow }} }} ===");
    print_alloc_table(&defer_rows);
}
