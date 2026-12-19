#![allow(missing_docs)]

//! Criterion latency benchmarks for `artemis-core` wrapping instrumentation hooks.
//!
//! Covers:
//! - uninstrumented vs parse/validate-only (default `Server` path)
//! - N=4 no-op instrumentations (default `ALL` phases vs narrowed phases)
//! - `ParseValidateOnly` + `FieldTimingInstrumentation` (default `Server` + timing)
//! - `REQUEST`-only instrumentation setting/reading per-request state
//! - one wrapping instrumentation per phase (sync & async `wrap_execute`)
//! - `FieldWrapper` sync vs async pass-through over `list_100` (401 fields)
//! - `wrap_subscribe` subscription setup
//!
//! Run with:
//! `cargo bench -p artemis-core --bench instrumentation`

mod support;

use std::hint::black_box;

use artemis_core::{ExecutionRequest, execute, execute_document, subscribe};
use artemis_parser::parse;
use criterion::{Criterion, criterion_group, criterion_main};

use support::instrumentation_fixtures::{HookSets, build_schema};

fn bench_instrumentation(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let schema = build_schema();

    let small_query = "{ ping }";
    let list_query = "{ items { id title score active } }";
    let list_doc = parse(list_query).into_result().unwrap();
    let sub_query = "subscription { tick }";

    let hooks = HookSets::new();

    let mut group = c.benchmark_group("inst_small_query");
    for (name, insts) in [
        ("uninstrumented", Vec::new()),
        ("1_parse_validate_only", hooks.single_pv.clone()),
        ("4_noop_narrow_phases", hooks.noop_pv.clone()),
        ("4_noop_all_phases", hooks.noop_all.clone()),
        ("1_request_state", hooks.req_state.clone()),
        ("1_wrap_execute_future", hooks.exec_future.clone()),
        ("per_phase_async_exec", hooks.per_phase_async_exec.clone()),
        (
            "per_phase_sync_with_field_wrap",
            hooks.per_phase_sync.clone(),
        ),
    ] {
        group.bench_function(name, |b| {
            b.iter(|| {
                let mut req = ExecutionRequest::new(small_query);
                req.instrumentations.clone_from(&insts);
                rt.block_on(async { black_box(execute(&schema, req).await) })
            });
        });
    }
    group.finish();

    let mut group = c.benchmark_group("inst_list_100");
    for (name, insts) in [
        ("uninstrumented", Vec::new()),
        ("4_noop_narrow_phases", hooks.noop_pv),
        ("4_noop_all_phases", hooks.noop_all),
        ("pv_plus_field_timing", hooks.pv_plus_timing),
        ("1_wrap_execute_future", hooks.exec_future),
        ("1_field_wrapper_sync", hooks.sync_fw),
        ("1_field_wrapper_async", hooks.async_fw),
        ("per_phase_sync_with_field_wrap", hooks.per_phase_sync),
    ] {
        let mut req = ExecutionRequest::new(list_query).validate(false);
        req.instrumentations = insts;
        group.bench_function(name, |b| {
            b.iter(|| {
                rt.block_on(async { black_box(execute_document(&schema, &list_doc, &req).await) })
            });
        });
    }
    group.finish();

    let mut group = c.benchmark_group("inst_subscribe");
    for (name, insts) in [
        ("uninstrumented", Vec::new()),
        ("1_parse_validate_only", hooks.single_pv),
        ("1_wrap_subscribe", hooks.sub_wrap),
    ] {
        group.bench_function(name, |b| {
            b.iter(|| {
                let mut req = ExecutionRequest::new(sub_query);
                req.instrumentations.clone_from(&insts);
                rt.block_on(async {
                    let mut stream = subscribe(&schema, req).await.unwrap();
                    black_box(stream.next().await)
                })
            });
        });
    }
    group.finish();
}

criterion_group!(benches, bench_instrumentation);
criterion_main!(benches);
