#![allow(missing_docs)]

//! Deterministic allocation counts and emitted-code size (token count and
//! printed bytes) for macro expansion over `proc_macro2` token streams,
//! covering individual items, SDL parsing (small/medium/large), and
//! multi-item crate workloads (100 and 300 macro invocations).
//!
//! Run with: `cargo bench -p artemis-schema-first --bench expand_allocs`

mod expand_support;

use std::hint::black_box;

use artemis_bench::alloc::{AllocReport, CountingAllocator, measure_allocs, print_alloc_table};
use artemis_bench::corpora::graphql;
use proc_macro2::TokenStream;
use quote::quote;

use expand_support as sup;

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

struct SizeRow {
    name: &'static str,
    tokens: usize,
    bytes: usize,
}

fn measure_item(
    name: &'static str,
    rows: &mut Vec<(&'static str, u64, AllocReport)>,
    sizes: &mut Vec<SizeRow>,
    mut run: impl FnMut() -> TokenStream,
) {
    // Warm up any lazily initialised state / caches outside the measurement.
    let sample = run();
    sup::assert_clean(&sample, name);
    let tokens = sup::count_tokens(&sample);
    let bytes = sample.to_string().len();

    let (out, report) = measure_allocs(|| black_box(run()));
    drop(out);
    rows.push((name, 1, report));
    sizes.push(SizeRow {
        name,
        tokens,
        bytes,
    });
}

#[allow(clippy::too_many_lines)]
fn main() {
    assert!(
        std::env::var_os("CARGO_MANIFEST_DIR").is_some(),
        "run through `cargo bench`"
    );

    let mut rows: Vec<(&'static str, u64, AllocReport)> = Vec::new();
    let mut sizes: Vec<SizeRow> = Vec::new();

    let small = sup::small_block();
    let large = sup::large_block();
    let query = sup::query_fn();
    let single = sup::entity_single_fn();
    let batch = sup::entity_batch_fn();
    let loader = sup::entity_loader_fn();
    let loader_struct = sup::entity_loader_struct();
    let input_obj = sup::derive_input_object_item();
    let input_obj_sdl = sup::derive_input_object_checked_item();
    let enum_item = sup::derive_enum_item();
    let scalar_item = sup::derive_scalar_item();

    let schema = sup::SCHEMA;
    let empty = quote!();
    let schema_attr = quote!(schema = #schema);
    let entity_single_attr = quote!(Author);
    let entity_single_sdl_attr = quote!(Author, schema = #schema);
    let entity_batch_attr = quote!(Author, batch);
    let entity_loader_attr = quote!(Author, key = "id", loader = AuthorLoader);
    let entity_key_attr = quote!(Author, loader = AuthorLoader);

    // Pre-clone inputs outside the measured closure so we measure expansion
    // itself rather than cloning the input TokenStream.
    measure_item("resolvers/small", &mut rows, &mut sizes, || {
        artemis_macros_impl::resolvers(empty.clone(), small.clone())
    });
    measure_item("resolvers/small + sdl", &mut rows, &mut sizes, || {
        artemis_macros_impl::resolvers(schema_attr.clone(), small.clone())
    });
    measure_item(
        "resolvers/large (40 methods)",
        &mut rows,
        &mut sizes,
        || artemis_macros_impl::resolvers(empty.clone(), large.clone()),
    );

    measure_item("function/query", &mut rows, &mut sizes, || {
        artemis_macros_impl::query(empty.clone(), query.clone())
    });
    measure_item("function/query + sdl", &mut rows, &mut sizes, || {
        artemis_macros_impl::query(schema_attr.clone(), query.clone())
    });
    measure_item("function/entity single", &mut rows, &mut sizes, || {
        artemis_macros_impl::entity(entity_single_attr.clone(), single.clone())
    });
    measure_item(
        "function/entity single + sdl",
        &mut rows,
        &mut sizes,
        || artemis_macros_impl::entity(entity_single_sdl_attr.clone(), single.clone()),
    );
    measure_item("function/entity batch", &mut rows, &mut sizes, || {
        artemis_macros_impl::entity(entity_batch_attr.clone(), batch.clone())
    });
    measure_item(
        "function/entity loader direct",
        &mut rows,
        &mut sizes,
        || artemis_macros_impl::entity(entity_loader_attr.clone(), loader_struct.clone()),
    );
    measure_item("function/entity_key", &mut rows, &mut sizes, || {
        artemis_macros_impl::entity_key(entity_key_attr.clone(), loader.clone())
    });

    measure_item("derive/input object", &mut rows, &mut sizes, || {
        artemis_macros_impl::derive_input_object(input_obj.clone())
    });
    measure_item("derive/input object + sdl", &mut rows, &mut sizes, || {
        artemis_macros_impl::derive_input_object(input_obj_sdl.clone())
    });
    measure_item("derive/enum", &mut rows, &mut sizes, || {
        artemis_macros_impl::derive_enum(enum_item.clone())
    });
    measure_item("derive/scalar", &mut rows, &mut sizes, || {
        artemis_macros_impl::derive_scalar(scalar_item.clone())
    });

    let cf_obj = sup::cf_object_block();
    let cf_simple = sup::cf_simple_object_item();
    let cf_input = sup::cf_input_object_item();
    let cf_enum = sup::cf_enum_item();
    let cf_union = sup::cf_union_item();
    let cf_iface = sup::cf_interface_item();
    measure_item(
        "code_first/object (20 methods)",
        &mut rows,
        &mut sizes,
        || artemis_macros_impl::code_first::object(empty.clone(), cf_obj.clone()),
    );
    measure_item("code_first/simple_object", &mut rows, &mut sizes, || {
        artemis_macros_impl::derive_simple_object(cf_simple.clone())
    });
    measure_item("code_first/input_object", &mut rows, &mut sizes, || {
        artemis_macros_impl::derive_input_object(cf_input.clone())
    });
    measure_item("code_first/enum", &mut rows, &mut sizes, || {
        artemis_macros_impl::derive_enum(cf_enum.clone())
    });
    measure_item("code_first/union", &mut rows, &mut sizes, || {
        artemis_macros_impl::derive_union(cf_union.clone())
    });
    measure_item("code_first/interface", &mut rows, &mut sizes, || {
        artemis_macros_impl::derive_interface(cf_iface.clone())
    });

    // SDL parse & index across small (library), medium (~35 KB) and large (~215 KB).
    let library_sdl =
        std::fs::read_to_string(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(schema))
            .unwrap();
    let medium_sdl = graphql::medium_sdl();
    let large_sdl = graphql::large_sdl();

    for (name, label, text) in [
        ("sdl/parse library (~1 KB)", schema, library_sdl.as_str()),
        (
            "sdl/parse medium (~35 KB)",
            "medium.graphql",
            medium_sdl.as_str(),
        ),
        (
            "sdl/parse large (~215 KB)",
            "large.graphql",
            large_sdl.as_str(),
        ),
    ] {
        let _ = black_box(artemis_macros_impl::sdl::SchemaIndex::parse(&[(label, text)]).unwrap());
        let (idx, report) = measure_allocs(|| {
            black_box(artemis_macros_impl::sdl::SchemaIndex::parse(&[(label, text)]).unwrap())
        });
        drop(idx);
        rows.push((name, 1, report));
    }

    // Whole-crate workloads: 100 invocations against medium SDL and 300
    // invocations against large SDL (SDL cached across invocations, as in a
    // single rustc compilation).
    let medium_crate = sup::CrateWorkload::new("allocs-medium", &medium_sdl, 25);
    medium_crate.assert_all_clean("crate/medium");
    let med_tokens = medium_crate.total_tokens();
    let ((), med_report) = measure_allocs(|| medium_crate.expand_all());
    rows.push(("crate/medium (100 items + sdl)", 100, med_report));
    sizes.push(SizeRow {
        name: "crate/medium (100 items + sdl)",
        tokens: med_tokens,
        bytes: 0,
    });

    let large_crate = sup::CrateWorkload::new("allocs-large", &large_sdl, 75);
    large_crate.assert_all_clean("crate/large");
    let large_tokens = large_crate.total_tokens();
    let ((), large_report) = measure_allocs(|| large_crate.expand_all());
    rows.push(("crate/large (300 items + sdl)", 300, large_report));
    sizes.push(SizeRow {
        name: "crate/large (300 items + sdl)",
        tokens: large_tokens,
        bytes: 0,
    });

    println!("\n=== artemis-schema-first expansion deterministic allocation report ===");
    print_alloc_table(&rows);

    println!("\n=== emitted code size (compile-cost proxy) ===");
    println!(
        "{:<42} {:>12} {:>14}",
        "Workload", "Tokens", "Printed bytes"
    );
    println!("{}", "-".repeat(70));
    for s in &sizes {
        if s.bytes > 0 {
            println!("{:<42} {:>12} {:>14}", s.name, s.tokens, s.bytes);
        } else {
            println!("{:<42} {:>12} {:>14}", s.name, s.tokens, "-");
        }
    }
}
