#![allow(missing_docs)]

//! Expansion cost of the macros, measured on `proc_macro2` token streams
//! through `artemis-macros-impl` (the code the proc-macro entry points
//! call), so it runs outside rustc:
//!
//! - `resolvers/{small,large}`: a `#[resolvers]` block with 4 and 40
//!   methods (sync, async, data, loaders, parents, entities)
//! - `function/*`: a free `#[query]` and the three `#[entity]` forms
//! - `derive/*`: `InputObject`, `Enum` and `Scalar`
//! - each of the above `+ sdl`: the same input checked against
//!   `tests/fixtures/library.graphql` (the parsed schema is cached per
//!   file, as it is within one rustc process; `sdl/parse*` is the cost of
//!   the first load)
//! - `crate/{medium,large}`: 100 and 300 SDL-checked macro invocations
//!   against the shared medium (~35 KB) and large (~215 KB) SDL corpora
//!
//! Deterministic allocation counts and emitted token counts:
//! `--bench expand_allocs`. Whole-crate compile time is measured with
//! `cargo build --timings`; see `benches/README.md`.
//!
//! Run with: `cargo bench -p artemis-schema-first --bench expand`

mod expand_support;

use std::hint::black_box;

use artemis_bench::corpora::graphql;
use criterion::{Criterion, criterion_group, criterion_main};
use proc_macro2::TokenStream;
use quote::quote;

use expand_support as sup;

fn bench_resolvers(c: &mut Criterion) {
    let mut group = c.benchmark_group("resolvers");
    let small = sup::small_block();
    let large = sup::large_block();
    let schema = sup::SCHEMA;
    let schema_attr = quote!(schema = #schema);
    group.bench_function("small", |b| {
        b.iter(|| black_box(artemis_macros_impl::resolvers(quote!(), small.clone())));
    });
    group.bench_function("small + sdl", |b| {
        b.iter(|| {
            black_box(artemis_macros_impl::resolvers(
                schema_attr.clone(),
                small.clone(),
            ))
        });
    });
    group.bench_function("large (40 methods)", |b| {
        b.iter(|| black_box(artemis_macros_impl::resolvers(quote!(), large.clone())));
    });
    group.finish();
}

fn bench_functions(c: &mut Criterion) {
    let mut group = c.benchmark_group("function");
    let query = sup::query_fn();
    let schema = sup::SCHEMA;
    let schema_attr = quote!(schema = #schema);
    group.bench_function("query", |b| {
        b.iter(|| black_box(artemis_macros_impl::query(quote!(), query.clone())));
    });
    group.bench_function("query + sdl", |b| {
        b.iter(|| {
            black_box(artemis_macros_impl::query(
                schema_attr.clone(),
                query.clone(),
            ))
        });
    });
    let single = sup::entity_single_fn();
    let batch = sup::entity_batch_fn();
    let loader = sup::entity_loader_fn();
    let loader_struct = sup::entity_loader_struct();
    for (name, attr, item) in [
        ("entity single", quote!(Author), &single),
        (
            "entity single + sdl",
            quote!(Author, schema = #schema),
            &single,
        ),
        ("entity batch", quote!(Author, batch), &batch),
        (
            "entity loader direct",
            quote!(Author, key = "id", loader = AuthorLoader),
            &loader_struct,
        ),
    ] {
        group.bench_function(name, |b| {
            b.iter(|| black_box(artemis_macros_impl::entity(attr.clone(), item.clone())));
        });
    }
    group.bench_function("entity_key", |b| {
        b.iter(|| {
            black_box(artemis_macros_impl::entity_key(
                quote!(Author, loader = AuthorLoader),
                loader.clone(),
            ))
        });
    });
    group.finish();
}

fn bench_derives(c: &mut Criterion) {
    let mut group = c.benchmark_group("derive");
    let cases = [
        (
            "input object",
            artemis_macros_impl::derive_input_object as fn(TokenStream) -> TokenStream,
            sup::derive_input_object_item(),
        ),
        (
            "enum",
            artemis_macros_impl::derive_enum,
            sup::derive_enum_item(),
        ),
        (
            "scalar",
            artemis_macros_impl::derive_scalar,
            sup::derive_scalar_item(),
        ),
    ];
    for (name, derive, item) in &cases {
        group.bench_function(*name, |b| {
            b.iter(|| black_box(derive(item.clone())));
        });
    }
    let checked = sup::derive_input_object_checked_item();
    group.bench_function("input object + sdl", |b| {
        b.iter(|| black_box(artemis_macros_impl::derive_input_object(checked.clone())));
    });
    group.finish();
}

fn bench_code_first(c: &mut Criterion) {
    let mut group = c.benchmark_group("code_first");
    let cf_obj = sup::cf_object_block();
    let cf_simple = sup::cf_simple_object_item();
    let cf_input = sup::cf_input_object_item();
    let cf_enum = sup::cf_enum_item();
    let cf_union = sup::cf_union_item();
    let cf_iface = sup::cf_interface_item();
    group.bench_function("object (20 methods)", |b| {
        b.iter(|| {
            black_box(artemis_macros_impl::code_first::object(
                quote!(),
                cf_obj.clone(),
            ))
        });
    });
    group.bench_function("simple_object", |b| {
        b.iter(|| black_box(artemis_macros_impl::derive_simple_object(cf_simple.clone())));
    });
    group.bench_function("input_object", |b| {
        b.iter(|| black_box(artemis_macros_impl::derive_input_object(cf_input.clone())));
    });
    group.bench_function("enum", |b| {
        b.iter(|| black_box(artemis_macros_impl::derive_enum(cf_enum.clone())));
    });
    group.bench_function("union", |b| {
        b.iter(|| black_box(artemis_macros_impl::derive_union(cf_union.clone())));
    });
    group.bench_function("interface", |b| {
        b.iter(|| black_box(artemis_macros_impl::derive_interface(cf_iface.clone())));
    });
    group.finish();
}

fn bench_sdl_parse(c: &mut Criterion) {
    let mut group = c.benchmark_group("sdl");
    let schema = sup::SCHEMA;
    let sdl =
        std::fs::read_to_string(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(schema))
            .unwrap();
    let medium_sdl = graphql::medium_sdl();
    let large_sdl = graphql::large_sdl();
    group.bench_function("parse", |b| {
        b.iter(|| {
            black_box(artemis_macros_impl::sdl::SchemaIndex::parse(&[(
                schema, &sdl,
            )]))
        });
    });
    group.bench_function("parse medium", |b| {
        b.iter(|| {
            black_box(artemis_macros_impl::sdl::SchemaIndex::parse(&[(
                "medium.graphql",
                &medium_sdl,
            )]))
        });
    });
    group.bench_function("parse large", |b| {
        b.iter(|| {
            black_box(artemis_macros_impl::sdl::SchemaIndex::parse(&[(
                "large.graphql",
                &large_sdl,
            )]))
        });
    });
    group.finish();
}

fn bench_crate_workloads(c: &mut Criterion) {
    let mut group = c.benchmark_group("crate");
    group.sample_size(20);
    let medium = sup::CrateWorkload::new("bench-medium", &graphql::medium_sdl(), 25);
    medium.assert_all_clean("crate/medium");
    group.bench_function("medium (100 items + sdl)", |b| {
        b.iter(|| medium.expand_all());
    });
    let large = sup::CrateWorkload::new("bench-large", &graphql::large_sdl(), 75);
    large.assert_all_clean("crate/large");
    group.bench_function("large (300 items + sdl)", |b| {
        b.iter(|| large.expand_all());
    });
    group.finish();
}

fn sanity() {
    // Expansion resolves `schema` relative to CARGO_MANIFEST_DIR, which
    // `cargo bench` sets to this crate.
    assert!(
        std::env::var_os("CARGO_MANIFEST_DIR").is_some(),
        "run through `cargo bench`"
    );
    let schema = sup::SCHEMA;
    sup::assert_clean(
        &artemis_macros_impl::resolvers(quote!(schema = #schema), sup::small_block()),
        "small + sdl",
    );
    sup::assert_clean(
        &artemis_macros_impl::resolvers(quote!(), sup::large_block()),
        "large",
    );
    sup::assert_clean(
        &artemis_macros_impl::entity(quote!(Author, batch), sup::entity_batch_fn()),
        "entity batch",
    );
}

fn bench_all(c: &mut Criterion) {
    sanity();
    bench_resolvers(c);
    bench_functions(c);
    bench_derives(c);
    bench_code_first(c);
    bench_sdl_parse(c);
    bench_crate_workloads(c);
}

criterion_group!(benches, bench_all);
criterion_main!(benches);
