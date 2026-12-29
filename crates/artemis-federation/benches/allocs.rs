//! Deterministic allocation-counting harness for `artemis-federation`.
//!
//! Reports allocation counts and bytes for subgraph transformation and
//! build, `_service { sdl }`, and `_entities` routing / `_Any` coercion,
//! with `_entities` rows normalised per representation.
//!
//! Run with:
//! `cargo bench -p artemis-federation --bench allocs`

mod support;

use std::hint::black_box;
use std::sync::Arc;

use artemis_bench::alloc::{CountingAllocator, measure_allocs, print_alloc_table};
use artemis_bench::corpora::federation::{ENTITIES_QUERY, EntityMix, PRODUCTS_SDL};
use artemis_bench::corpora::graphql;
use artemis_core::{ExecutionRequest, execute_document};
use artemis_federation::{
    FederatedTracingInstrumentation, FederatedTracingOptions, FederatedTracingRequest,
    SubgraphBuilder, TransformedSubgraph, auto_import_federation_directives,
};
use artemis_parser::{parse, parse_type_system};

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

#[allow(clippy::too_many_lines)]
fn main() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let medium_sdl = graphql::medium_sdl();
    let large_sdl = graphql::large_sdl();
    let subgraph = support::products_subgraph();
    let mixed_async_subgraph = support::products_mixed_async_subgraph();
    let batch_sync_subgraph = support::products_batch_sync_subgraph();
    let entities_doc = parse(ENTITIES_QUERY).into_result().unwrap();
    let service_doc = parse("{ _service { sdl } }").into_result().unwrap();
    let plain = ExecutionRequest::new("").validate(false);

    let mut rows: Vec<(String, u64, _)> = Vec::new();

    let (_, r) = measure_allocs(|| {
        black_box(TransformedSubgraph::from_sdl(black_box(PRODUCTS_SDL)).unwrap())
    });
    rows.push(("transform products".to_owned(), 1, r));
    let (_, r) = measure_allocs(|| {
        black_box(TransformedSubgraph::from_sdl(black_box(&medium_sdl)).unwrap())
    });
    rows.push(("transform medium_sdl".to_owned(), 1, r));
    let (_, r) = measure_allocs(|| {
        black_box(
            SubgraphBuilder::new()
                .add_sdl(PRODUCTS_SDL)
                .build()
                .unwrap(),
        )
    });
    rows.push(("build products".to_owned(), 1, r));
    let (_, r) =
        measure_allocs(|| black_box(SubgraphBuilder::new().add_sdl(&medium_sdl).build().unwrap()));
    rows.push(("build medium_sdl".to_owned(), 1, r));
    let (_, r) =
        measure_allocs(|| black_box(TransformedSubgraph::from_sdl(black_box(&large_sdl)).unwrap()));
    rows.push(("transform large_sdl".to_owned(), 1, r));
    let (_, r) =
        measure_allocs(|| black_box(SubgraphBuilder::new().add_sdl(&large_sdl).build().unwrap()));
    rows.push(("build large_sdl".to_owned(), 1, r));

    let medium_bare_sdl = medium_sdl.replace(
        r#"import: ["@key", "@shareable", "@external", "@requires", "@provides", "@tag"]"#,
        r#"import: ["@key"]"#,
    );
    let large_bare_sdl = large_sdl.replace(
        r#"import: ["@key", "@shareable", "@external", "@requires", "@provides", "@tag"]"#,
        r#"import: ["@key"]"#,
    );
    for (label, src) in [
        ("auto_import medium_sdl", medium_bare_sdl.as_str()),
        ("auto_import large_sdl", large_bare_sdl.as_str()),
    ] {
        let mut docs = vec![parse_type_system(src).into_result().unwrap()];
        let (res, r) = measure_allocs(|| black_box(auto_import_federation_directives(&mut docs)));
        assert!(res.is_ok(), "{:?}", res.err());
        rows.push((label.to_owned(), 1, r));
    }

    let (_, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(execute_document(subgraph.schema(), &service_doc, &plain).await)
        })
    });
    rows.push(("_service { sdl } products".to_owned(), 1, r));

    for mix in [
        EntityMix::SingleType,
        EntityMix::MixedTypes,
        EntityMix::Requires,
    ] {
        for n in [1_usize, 100, 1000] {
            let req = support::entities_request(n, mix);
            let (resp, r) = measure_allocs(|| {
                rt.block_on(async {
                    black_box(execute_document(subgraph.schema(), &entities_doc, &req).await)
                })
            });
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);
            rows.push((
                format!("_entities {} x{n} (per rep)", mix.label()),
                n as u64,
                r,
            ));
        }
    }

    let req_mixed_async = support::entities_request(100, EntityMix::MixedTypes);
    let (resp, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(
                execute_document(
                    mixed_async_subgraph.schema(),
                    &entities_doc,
                    &req_mixed_async,
                )
                .await,
            )
        })
    });
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    rows.push((
        "_entities mixed_sync_async x100 (per rep)".to_owned(),
        100,
        r,
    ));

    // Whole-call count (not per rep) so one extra allocation is visible.
    let req_batch_sync = support::entities_request(100, EntityMix::MixedTypes);
    let (resp, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(
                execute_document(batch_sync_subgraph.schema(), &entities_doc, &req_batch_sync)
                    .await,
            )
        })
    });
    assert!(resp.data.is_some());
    rows.push((
        "_entities mixed_batch_sync x100 (per call)".to_owned(),
        1,
        r,
    ));

    let tracer: Arc<dyn artemis_core::Instrumentation> =
        Arc::new(FederatedTracingInstrumentation::new());
    let shared: Arc<[Arc<dyn artemis_core::Instrumentation>]> = Arc::from([tracer]);
    let req_absent = support::entities_request(100, EntityMix::MixedTypes)
        .shared_instrumentations(Arc::clone(&shared));
    let (resp, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(execute_document(subgraph.schema(), &entities_doc, &req_absent).await)
        })
    });
    assert!(resp.extensions.get("ftv1").is_none());
    rows.push((
        "_entities mixed_types x100 ftv1 absent (per rep)".to_owned(),
        100,
        r,
    ));

    let req_present = support::entities_request(100, EntityMix::MixedTypes)
        .data(FederatedTracingRequest::Ftv1)
        .shared_instrumentations(shared);
    let (resp, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(execute_document(subgraph.schema(), &entities_doc, &req_present).await)
        })
    });
    assert!(resp.extensions.get("ftv1").is_some());
    rows.push((
        "_entities mixed_types x100 ftv1 present (per rep)".to_owned(),
        100,
        r,
    ));

    let custom_only_tracer: Arc<dyn artemis_core::Instrumentation> =
        Arc::new(FederatedTracingInstrumentation::with_options(
            FederatedTracingOptions::new().include_trivial_fields(false),
        ));
    let req_custom_only = support::entities_request(100, EntityMix::MixedTypes)
        .data(FederatedTracingRequest::Ftv1)
        .shared_instrumentations(Arc::from([custom_only_tracer]));
    let (resp, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(execute_document(subgraph.schema(), &entities_doc, &req_custom_only).await)
        })
    });
    assert!(resp.extensions.get("ftv1").is_some());
    rows.push((
        "_entities mixed_types x100 ftv1 custom_only (per rep)".to_owned(),
        100,
        r,
    ));

    println!("\n=== artemis-federation deterministic allocation report ===");
    let table: Vec<_> = rows.iter().map(|(n, o, r)| (n.as_str(), *o, *r)).collect();
    print_alloc_table(&table);
}
