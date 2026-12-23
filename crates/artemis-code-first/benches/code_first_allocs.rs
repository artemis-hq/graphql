#![allow(missing_docs)]

//! Deterministic allocation counts for `artemis-code-first` schema startup
//! (`schema_build`, `schema_to_sdl`, `server_build`) and request execution
//! against hand-written registrations.
//!
//! Run with: `cargo bench -p artemis-code-first --bench code_first_allocs`

mod support;

use std::hint::black_box;

use artemis_bench::alloc::{AllocReport, CountingAllocator, measure_allocs, print_alloc_table};
use support::{Store, Workload};

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

#[allow(clippy::cast_possible_wrap)]
fn delta(a: u64, b: u64) -> i64 {
    a as i64 - b as i64
}

fn main() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let store = Store::new(200);

    let mut rows: Vec<(String, u64, AllocReport)> = Vec::new();
    let mut deltas: Vec<(String, AllocReport, AllocReport)> = Vec::new();

    // Warm up lazily initialised state outside measurements.
    let warmed_schema = black_box(support::build_schema(&store));
    black_box(warmed_schema.to_sdl());
    black_box(support::build_code_first_server(&store));

    let (schema, schema_build) = measure_allocs(|| black_box(support::build_schema(&store)));
    let (_, schema_to_sdl) = measure_allocs(|| black_box(schema.to_sdl()));
    let (_, server_build) = measure_allocs(|| black_box(support::build_code_first_server(&store)));
    rows.push(("startup: schema_build".into(), 1, schema_build));
    rows.push(("startup: schema_to_sdl".into(), 1, schema_to_sdl));
    rows.push(("startup: server_build".into(), 1, server_build));

    let hand_server = support::build_hand_written_server(&store);
    let cf_server = support::build_code_first_server(&store);
    for w in Workload::all() {
        w.assert_equivalent(&rt, &hand_server, &cf_server);
        for _ in 0..3 {
            black_box(rt.block_on(w.run(&hand_server)));
            black_box(rt.block_on(w.run(&cf_server)));
        }
        let (_, hand) = measure_allocs(|| black_box(rt.block_on(w.run(&hand_server))));
        let (_, cf) = measure_allocs(|| black_box(rt.block_on(w.run(&cf_server))));
        rows.push((format!("{} (hand)", w.name), 1, hand));
        rows.push((format!("{} (code_first)", w.name), 1, cf));
        deltas.push((w.name.to_owned(), cf, hand));
    }

    println!("\n=== artemis-code-first deterministic allocation report ===");
    let table: Vec<(&str, u64, AllocReport)> =
        rows.iter().map(|(n, o, r)| (n.as_str(), *o, *r)).collect();
    print_alloc_table(&table);

    println!("\n=== code-first overhead: code_first minus hand-written, per operation ===");
    println!(
        "{:<42} {:>12} {:>14} {:>12}",
        "Workload", "Δ allocs", "Δ bytes", "Δ peak live"
    );
    println!("{}", "-".repeat(84));
    for (name, cf, hand) in &deltas {
        println!(
            "{:<42} {:>12} {:>14} {:>12}",
            name,
            delta(cf.allocs, hand.allocs),
            delta(cf.bytes_allocated, hand.bytes_allocated),
            delta(cf.peak_live_bytes, hand.peak_live_bytes),
        );
    }
}
