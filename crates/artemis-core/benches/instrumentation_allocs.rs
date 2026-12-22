#![allow(missing_docs)]

//! Deterministic allocation-counting and future-size harness for `artemis-core`
//! wrapping instrumentation hooks.
//!
//! Run with:
//! `cargo bench -p artemis-core --bench instrumentation_allocs`

mod support;

use std::hint::black_box;
use std::mem::{size_of, size_of_val};

use artemis_bench::alloc::{CountingAllocator, measure_allocs, print_alloc_table};
use artemis_core::{
    ExecutionRequest, OwnedResolveContext, execute, execute_document, execute_incremental,
    subscribe,
};
use artemis_parser::parse;

use support::instrumentation_fixtures::{HookSets, build_schema};

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

fn main() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let schema = build_schema();

    let small_query = "{ ping }";
    let list_query = "{ items { id title score active } }";
    let list_doc = parse(list_query).into_result().unwrap();
    let sub_query = "subscription { tick }";

    println!("=== artemis-core top-level future sizes ===");
    let req_probe = ExecutionRequest::new(small_query);
    println!(
        "  execute()             = {:>5} B",
        size_of_val(&execute(&schema, ExecutionRequest::new(small_query)))
    );
    println!(
        "  execute_document()    = {:>5} B",
        size_of_val(&execute_document(&schema, &list_doc, &req_probe))
    );
    println!(
        "  subscribe()           = {:>5} B",
        size_of_val(&subscribe(&schema, ExecutionRequest::new(sub_query)))
    );
    println!(
        "  execute_incremental() = {:>5} B",
        size_of_val(&execute_incremental(
            &schema,
            ExecutionRequest::new(small_query)
        ))
    );
    println!(
        "  OwnedResolveContext   = {:>5} B",
        size_of::<OwnedResolveContext<'_>>()
    );

    let hooks = HookSets::new();
    let mut rows = Vec::new();

    for (name, insts) in [
        ("small: uninstrumented", Vec::new()),
        ("small: 1 parse/validate only", hooks.single_pv.clone()),
        ("small: 4 noop (narrow phases)", hooks.noop_pv.clone()),
        ("small: 4 noop (all phases)", hooks.noop_all.clone()),
        ("small: 1 request state", hooks.req_state.clone()),
        ("small: 1 wrap_execute future", hooks.exec_future.clone()),
        ("small: per-phase async exec", hooks.per_phase_async_exec),
        (
            "small: per-phase sync + field_wrap",
            hooks.per_phase_sync.clone(),
        ),
    ] {
        let mut req = ExecutionRequest::new(small_query);
        req.instrumentations.clone_from(&insts);
        let (_, r) =
            measure_allocs(|| rt.block_on(async { black_box(execute(&schema, req).await) }));
        rows.push((name, 1, r));
    }

    for (name, insts) in [
        ("list_100: uninstrumented", Vec::new()),
        ("list_100: 4 noop (narrow phases)", hooks.noop_pv),
        ("list_100: 4 noop (all phases)", hooks.noop_all),
        ("list_100: pv + field_timing", hooks.pv_plus_timing),
        ("list_100: 1 wrap_execute future", hooks.exec_future),
        ("list_100: 1 field_wrapper sync", hooks.sync_fw),
        ("list_100: 1 field_wrapper async", hooks.async_fw),
        (
            "list_100: per-phase sync + field_wrap",
            hooks.per_phase_sync,
        ),
    ] {
        let mut req = ExecutionRequest::new(list_query).validate(false);
        req.instrumentations = insts;
        let (_, r) = measure_allocs(|| {
            rt.block_on(async { black_box(execute_document(&schema, &list_doc, &req).await) })
        });
        rows.push((name, 401, r));
    }

    for (name, insts) in [
        ("subscribe: uninstrumented", Vec::new()),
        ("subscribe: 1 parse/validate only", hooks.single_pv),
        ("subscribe: 1 wrap_subscribe", hooks.sub_wrap),
    ] {
        let mut req = ExecutionRequest::new(sub_query);
        req.instrumentations.clone_from(&insts);
        let (_, r) = measure_allocs(|| {
            rt.block_on(async {
                let mut s = subscribe(&schema, req).await.unwrap();
                black_box(s.next().await)
            })
        });
        rows.push((name, 1, r));
    }

    println!("\n=== artemis-core instrumentation deterministic allocation report ===");
    print_alloc_table(&rows);
}
