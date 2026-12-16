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
    FederatedTracingInstrumentation, FederatedTracingRequest, SubgraphBuilder, TransformedSubgraph,
};
use artemis_parser::parse;

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

fn main() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let medium_sdl = graphql::medium_sdl();
    let subgraph = support::products_subgraph();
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

    measure_server_entities(&rt, &mut rows);

    println!("\n=== artemis-federation deterministic allocation report ===");
    let table: Vec<_> = rows.iter().map(|(n, o, r)| (n.as_str(), *o, *r)).collect();
    print_alloc_table(&table);
}

fn measure_server_entities(
    rt: &tokio::runtime::Runtime,
    rows: &mut Vec<(String, u64, artemis_bench::alloc::AllocReport)>,
) {
    let server = support::realistic_entities_server();
    let vars = support::entities_variables(100, EntityMix::MixedTypes);
    let warm = rt.block_on(server.execute(support::server_entities_request(
        ENTITIES_QUERY,
        &vars,
        false,
    )));
    assert!(warm.errors.is_empty(), "{:?}", warm.errors);

    for (label, ftv1) in [
        ("server _entities mixed_100 ftv1 off (per rep)", false),
        ("server _entities mixed_100 ftv1 on (per rep)", true),
    ] {
        let req = support::server_entities_request(ENTITIES_QUERY, &vars, ftv1);
        let (resp, r) =
            measure_allocs(|| rt.block_on(async { black_box(server.execute(req).await) }));
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(resp.extensions.get("ftv1").is_some(), ftv1);
        rows.push((label.to_owned(), 100, r));
    }
}
