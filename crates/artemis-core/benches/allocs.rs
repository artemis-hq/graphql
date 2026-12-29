//! Deterministic allocation-counting harness for `artemis-core`.
//!
//! Reports per-phase allocation counts and bytes across schema building,
//! document validation, field collection, query execution (sync, async,
//! introspection, instrumentation on/off), subscriptions (one event of an
//! established subscription vs a query executing the same selection), and
//! JSON serialization.
//!
//! Run with:
//! `cargo bench -p artemis-core --bench allocs`

mod support;

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;

use artemis_bench::alloc::{CountingAllocator, measure_allocs, print_alloc_table};
use artemis_bench::corpora::graphql;
use artemis_core::{
    DocumentCache, ExecutionRequest, FieldTimingInstrumentation, Instrumentation,
    MaxComplexityInstrumentation, MaxDepthInstrumentation, OrderedMap, Schema, SchemaBuilder,
    Value, collect_fields, execute, execute_document, subscribe, validate,
};
use artemis_dataloader::{DataLoader, LoaderRegistry};
use artemis_parser::{Definition, parse};

use support::core_fixtures::{
    ItemBatchLoader, OwnedDetailResolver, RegistryDispatcher, SMALL_FRAG_QUERY, build_dl_schema,
    build_shared_str_list_schema, deep_frag_query, deep_plain_query, with_directive_decls,
};

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

fn build_list_schema(list_len: usize, with_detail: bool) -> Schema {
    build_list_schema_with_mode(list_len, with_detail, false)
}

fn build_list_schema_with_mode(
    list_len: usize,
    with_detail: bool,
    use_resolve_owned: bool,
) -> Schema {
    let items: Vec<Value> = (0..i64::try_from(list_len).unwrap())
        .map(|i| {
            if with_detail {
                Value::object([
                    ("id", Value::Int(i)),
                    ("title", Value::String(format!("Item {i}"))),
                    ("score", Value::Int(i * 10)),
                    ("active", Value::Boolean(i % 2 == 0)),
                    (
                        "detail",
                        Value::object([("label", Value::String(format!("detail-{i}")))]),
                    ),
                ])
            } else {
                Value::object([
                    ("id", Value::Int(i)),
                    ("title", Value::String(format!("Item {i}"))),
                    ("score", Value::Int(i * 10)),
                    ("active", Value::Boolean(i % 2 == 0)),
                ])
            }
        })
        .collect();
    let items_arc = Arc::new(items);

    let mut builder = SchemaBuilder::new()
        .add_sdl(if with_detail {
            r"
            type Query { items: [Item!]! }
            type Item { id: Int! title: String! score: Int! active: Boolean! detail: Detail! }
            type Detail { label: String! }
            "
        } else {
            r"
            type Query { items: [Item!]! }
            type Item { id: Int! title: String! score: Int! active: Boolean! }
            "
        })
        .sync_resolver("Query", "items", move |_| {
            Ok(Value::List((*items_arc).clone()))
        });
    if with_detail {
        if use_resolve_owned {
            builder = builder.resolver_impl("Item", "detail", OwnedDetailResolver);
        } else {
            builder = builder.async_resolver("Item", "detail", |ctx| {
                let id = ctx
                    .parent
                    .as_object()
                    .and_then(|o| o.get("id"))
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                async move {
                    Ok(Value::object([(
                        "label",
                        Value::String(format!("async-{id}")),
                    )]))
                }
            });
        }
    }
    builder.build().expect("valid list schema")
}

fn build_tree_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { tree(depth: Int = 5): Node! }
            type Node { id: Int! label: String! child: Node }
            ",
        )
        .sync_resolver("Query", "tree", |ctx| {
            let depth = ctx.arg_value("depth").and_then(Value::as_i64).unwrap_or(5);
            let mut node = Value::object([("id", Value::Int(0)), ("label", Value::from("leaf"))]);
            for d in 1..=depth {
                node = Value::object([
                    ("id", Value::Int(d)),
                    ("label", Value::String(format!("level-{d}"))),
                    ("child", node),
                ]);
            }
            Ok(node)
        })
        .build()
        .expect("valid tree schema")
}

#[allow(clippy::too_many_lines)]
fn main() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let small_sdl = with_directive_decls(graphql::SMALL_SDL);
    let medium_sdl = with_directive_decls(&graphql::medium_sdl());
    let medium_schema = Schema::from_sdl(&medium_sdl).expect("valid medium schema");
    let list_schema = build_list_schema(100, false);
    let async_list_schema = build_list_schema(100, true);
    let owned_async_list_schema = build_list_schema_with_mode(100, true, true);

    let dl_schema = build_dl_schema(100);

    let intro_doc = parse(graphql::INTROSPECTION_QUERY).into_result().unwrap();
    let list_doc = parse("{ items { id title score active } }")
        .into_result()
        .unwrap();
    let async_list_doc = parse("{ items { id title score active detail { label } } }")
        .into_result()
        .unwrap();
    let dl_doc = parse("{ items { id label } }").into_result().unwrap();

    let mut rows = Vec::new();

    let (_, r) =
        measure_allocs(|| black_box(Schema::from_sdl(black_box(small_sdl.as_str())).unwrap()));
    rows.push(("schema_build small_sdl", 1, r));

    let (_, r) = measure_allocs(|| black_box(Schema::from_sdl(black_box(&medium_sdl)).unwrap()));
    rows.push(("schema_build medium_sdl", 1, r));

    let (_, r) =
        measure_allocs(|| black_box(validate(black_box(&medium_schema), black_box(&intro_doc))));
    rows.push(("validate introspection_query", 1, r));

    let (_, r) =
        measure_allocs(|| black_box(validate(black_box(&list_schema), black_box(&list_doc))));
    rows.push(("validate list_query", 1, r));

    let empty_frags = HashMap::new();
    let empty_vars = OrderedMap::new();
    let Definition::Operation(ref op) = list_doc.definitions[0] else {
        panic!("expected op");
    };
    let (_, r) = measure_allocs(|| {
        black_box(collect_fields(
            &list_schema,
            &empty_frags,
            &empty_vars,
            list_schema.query_type(),
            &[&op.selection_set],
        ))
    });
    rows.push(("collect_fields root", 1, r));

    let req = ExecutionRequest::new("").validate(false);
    // 1 root field + 100 * 4 item fields = 401 resolved fields
    let (list_resp, r) = measure_allocs(|| {
        rt.block_on(async { black_box(execute_document(&list_schema, &list_doc, &req).await) })
    });
    rows.push(("execute list_100 sync (401 fields)", 401, r));

    let products_doc = parse("{ products { id title url summary } }")
        .into_result()
        .unwrap();
    let products_string_schema = build_shared_str_list_schema(1_500, false);
    let products_shared_schema = build_shared_str_list_schema(1_500, true);
    let (products_string_resp, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(execute_document(&products_string_schema, &products_doc, &req).await)
        })
    });
    rows.push(("execute list_1500 sync_resolver String", 6001, r));
    let (products_shared_resp, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(execute_document(&products_shared_schema, &products_doc, &req).await)
        })
    });
    rows.push(("execute list_1500 sync_resolver SharedStr", 6001, r));
    let (json_string, r) = measure_allocs(|| black_box(products_string_resp.to_json_string()));
    rows.push(("serialize list_1500 String response", 1, r));
    let (json_shared, r) = measure_allocs(|| black_box(products_shared_resp.to_json_string()));
    rows.push(("serialize list_1500 SharedStr response", 1, r));
    assert_eq!(json_string, json_shared);

    // 1 root field + 100 * (5 item + 1 detail) = 601 resolved fields
    let (_, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(execute_document(&async_list_schema, &async_list_doc, &req).await)
        })
    });
    rows.push(("execute list_100 async (601 fields)", 601, r));

    let (_, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(execute_document(&owned_async_list_schema, &async_list_doc, &req).await)
        })
    });
    rows.push(("execute list_100 resolve_owned (601 fields)", 601, r));

    // 1 root field + 100 * 2 item fields = 201 resolved fields
    let (_, r) = measure_allocs(|| {
        let reg = Arc::new(LoaderRegistry::new().loader(DataLoader::new(ItemBatchLoader)));
        let dl_req = ExecutionRequest::new("")
            .validate(false)
            .data_arc(Arc::clone(&reg))
            .dispatcher(Arc::new(RegistryDispatcher(reg)));
        rt.block_on(async { black_box(execute_document(&dl_schema, &dl_doc, &dl_req).await) })
    });
    rows.push(("execute list_100 dl_batched (201 fields)", 201, r));

    let (intro_resp, r) = measure_allocs(|| {
        rt.block_on(async { black_box(execute_document(&medium_schema, &intro_doc, &req).await) })
    });
    rows.push(("execute introspection (medium_sdl)", 1, r));

    let inst_req = ExecutionRequest::new("")
        .validate(false)
        .instrumentation(
            Arc::new(FieldTimingInstrumentation::new(false)) as Arc<dyn Instrumentation>
        );
    let (_, r) = measure_allocs(|| {
        rt.block_on(async { black_box(execute_document(&list_schema, &list_doc, &inst_req).await) })
    });
    rows.push(("execute list_100 inst_on (401 fields)", 401, r));

    // Subscriptions: one event (after the first) vs the same selection as
    // a pre-parsed, unvalidated query.
    let broadcast = support::Broadcast::default();
    let sub_schema = support::schema(&broadcast);
    for (name, field, selection, fields) in [
        ("small", "small", support::SMALL_SELECTION, 4),
        ("list_100", "list", support::LIST_SELECTION, 404),
    ] {
        let doc = parse(&format!("{{ {field} {selection} }}"))
            .into_result()
            .unwrap();
        let (_, r) = measure_allocs(|| {
            rt.block_on(async { black_box(execute_document(&sub_schema, &doc, &req).await) })
        });
        let label: &'static str =
            Box::leak(format!("query {name} ({fields} fields)").into_boxed_str());
        rows.push((label, fields, r));
        let mut stream = rt
            .block_on(subscribe(
                &sub_schema,
                ExecutionRequest::new(format!("subscription {{ {field} {selection} }}")),
            ))
            .unwrap();
        rt.block_on(stream.next()).unwrap();
        let (_, r) = measure_allocs(|| rt.block_on(async { black_box(stream.next().await) }));
        let label: &'static str =
            Box::leak(format!("subscription event {name} ({fields} fields)").into_boxed_str());
        rows.push((label, fields, r));
    }
    // Subscription with variables, named fragment, and @skip directive.
    {
        let doc = parse(support::VARS_FRAG_QUERY).into_result().unwrap();
        let vreq = ExecutionRequest::new("")
            .operation_name("Watch")
            .variables(support::vars_frag_variables())
            .validate(false);
        let (_, r) = measure_allocs(|| {
            rt.block_on(async { black_box(execute_document(&sub_schema, &doc, &vreq).await) })
        });
        rows.push(("query vars_frags (4 fields)", 4, r));

        let mut stream = rt
            .block_on(subscribe(
                &sub_schema,
                ExecutionRequest::new(support::VARS_FRAG_SUBSCRIPTION)
                    .operation_name("Watch")
                    .variables(support::vars_frag_variables()),
            ))
            .unwrap();
        rt.block_on(stream.next()).unwrap();
        let (_, r) = measure_allocs(|| rt.block_on(async { black_box(stream.next().await) }));
        rows.push(("subscription event vars_frags (4 fields)", 4, r));
    }
    // Amortized per-event allocations over 1,000 events.
    {
        let mut stream = rt
            .block_on(subscribe(
                &sub_schema,
                ExecutionRequest::new("subscription { small { id title score } }"),
            ))
            .unwrap();
        rt.block_on(stream.next()).unwrap();
        let ((), r) = measure_allocs(|| {
            rt.block_on(async {
                for _ in 0..1000 {
                    black_box(stream.next().await);
                }
            });
        });
        rows.push(("subscription 1000 events small", 1000, r));
    }
    // Stream setup breakdown (parse / validate / subscribe only / subscribe + first event).
    let small_sub_query = "subscription { small { id title score } }";
    let (small_sub_doc, r) =
        measure_allocs(|| black_box(parse(small_sub_query).into_result().unwrap()));
    rows.push(("subscribe phase: parse small", 1, r));
    let (_, r) = measure_allocs(|| black_box(validate(&sub_schema, &small_sub_doc)));
    rows.push(("subscribe phase: validate small", 1, r));
    let (_, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(
                subscribe(&sub_schema, ExecutionRequest::new(small_sub_query))
                    .await
                    .unwrap(),
            )
        })
    });
    rows.push(("subscribe setup only small", 1, r));
    let (_, r) = measure_allocs(|| {
        rt.block_on(async {
            let mut s = subscribe(&sub_schema, ExecutionRequest::new(small_sub_query))
                .await
                .unwrap();
            black_box(s.next().await)
        })
    });
    rows.push(("subscribe + first event small", 1, r));

    let (_, r) = measure_allocs(|| black_box(list_resp.to_json_string()));
    rows.push(("serialize list_100 response", 1, r));

    let (_, r) = measure_allocs(|| black_box(intro_resp.to_json_string()));
    rows.push(("serialize introspection response", 1, r));

    // Depth guard, iterative traversals, and cache-hit workloads.
    let tree_schema = build_tree_schema();
    let deep_plain_src = deep_plain_query(40);
    let deep_plain_doc = parse(&deep_plain_src).into_result().unwrap();
    let deep_frag_src = deep_frag_query(20);
    let deep_frag_doc = parse(&deep_frag_src).into_result().unwrap();

    let (_, r) =
        measure_allocs(|| black_box(validate(black_box(&tree_schema), black_box(&deep_frag_doc))));
    rows.push(("validate deep_legal_fragments_20", 1, r));

    let depth_inst = MaxDepthInstrumentation::new(usize::MAX);
    let complexity_inst = MaxComplexityInstrumentation::new(usize::MAX);
    let (_, r) = measure_allocs(|| black_box(depth_inst.measure_document(black_box(&intro_doc))));
    rows.push(("max_depth introspection", 1, r));
    let (_, r) =
        measure_allocs(|| black_box(depth_inst.measure_document(black_box(&deep_frag_doc))));
    rows.push(("max_depth deep_fragments_20", 1, r));
    let (_, r) = measure_allocs(|| {
        black_box(
            complexity_inst.measure_document(black_box(&medium_schema), black_box(&intro_doc)),
        )
    });
    rows.push(("max_complexity introspection", 1, r));
    let (_, r) = measure_allocs(|| {
        black_box(
            complexity_inst.measure_document(black_box(&tree_schema), black_box(&deep_frag_doc)),
        )
    });
    rows.push(("max_complexity deep_fragments_20", 1, r));

    let cf_frag_doc = parse(
        "{ ...RootF ... on Query { tree { id } } tree { label } } \
         fragment RootF on Query { tree { id } }",
    )
    .into_result()
    .unwrap();
    let mut cf_frags = HashMap::new();
    let mut cf_op = None;
    for def in &cf_frag_doc.definitions {
        match def {
            Definition::Operation(o) => cf_op = Some(o),
            Definition::Fragment(f) => {
                cf_frags.insert(f.name.as_str().to_owned(), f);
            }
            _ => {}
        }
    }
    let cf_op = cf_op.unwrap();
    let (_, r) = measure_allocs(|| {
        black_box(collect_fields(
            &tree_schema,
            &cf_frags,
            &empty_vars,
            tree_schema.query_type(),
            &[&cf_op.selection_set],
        ))
    });
    rows.push(("collect_fields fragments", 1, r));

    let (_, r) = measure_allocs(|| {
        rt.block_on(async {
            black_box(execute_document(&tree_schema, &deep_plain_doc, &req).await)
        })
    });
    rows.push(("execute deep_legal_plain_40", 1, r));

    let (_, r) = measure_allocs(|| {
        rt.block_on(async { black_box(execute_document(&tree_schema, &deep_frag_doc, &req).await) })
    });
    rows.push(("execute deep_legal_fragments_20", 1, r));

    let doc_cache: Arc<dyn Instrumentation> = Arc::new(DocumentCache::new());
    let warm_small = rt.block_on(execute(
        &tree_schema,
        ExecutionRequest::new(SMALL_FRAG_QUERY).instrumentation(Arc::clone(&doc_cache)),
    ));
    assert!(warm_small.is_ok(), "{:?}", warm_small.errors);
    let warm_deep = rt.block_on(execute(
        &tree_schema,
        ExecutionRequest::new(deep_frag_src.as_str()).instrumentation(Arc::clone(&doc_cache)),
    ));
    assert!(warm_deep.is_ok(), "{:?}", warm_deep.errors);
    let (_, r) = measure_allocs(|| {
        let creq = ExecutionRequest::new(SMALL_FRAG_QUERY).instrumentation(Arc::clone(&doc_cache));
        rt.block_on(async { black_box(execute(&tree_schema, creq).await) })
    });
    rows.push(("execute cache_hit_fragments_3", 1, r));

    let (_, r) = measure_allocs(|| {
        let creq =
            ExecutionRequest::new(deep_frag_src.as_str()).instrumentation(Arc::clone(&doc_cache));
        rt.block_on(async { black_box(execute(&tree_schema, creq).await) })
    });
    rows.push(("execute cache_hit_deep_fragments_20", 1, r));

    println!("\n=== artemis-core deterministic allocation report ===");
    print_alloc_table(&rows);

    // Per-subscriber retained memory for 1,000 idle subscriptions.
    println!("\n=== artemis-core per-subscriber retained heap (1,000 idle subscriptions) ===");
    for (label, make_req) in [
        (
            "fanout small",
            Box::new(|| ExecutionRequest::new("subscription { fanout { id title score } }"))
                as Box<dyn Fn() -> ExecutionRequest>,
        ),
        (
            "vars_frags",
            Box::new(|| {
                ExecutionRequest::new(support::VARS_FRAG_SUBSCRIPTION)
                    .operation_name("Watch")
                    .variables(support::vars_frag_variables())
            }),
        ),
    ] {
        let count: usize = 1000;
        let (streams, report) = measure_allocs(|| {
            let mut v = Vec::with_capacity(count);
            for _ in 0..count {
                v.push(rt.block_on(subscribe(&sub_schema, make_req())).unwrap());
            }
            v
        });
        let per_sub = report.net_live_bytes / i64::try_from(count).unwrap();
        println!(
            "  {label:<24} net_live = {:>10} B  ({:>6} B / subscriber, allocs/sub = {:.1})",
            report.net_live_bytes,
            per_sub,
            report.allocs_per_op(count as u64),
        );
        drop(streams);
    }
}
