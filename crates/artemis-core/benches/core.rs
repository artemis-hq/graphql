#![allow(missing_docs)]

//! Criterion latency & throughput benchmarks for `artemis-core`.
//!
//! Workloads:
//! - Schema build & validation (small, medium, large SDLs)
//! - Document validation (valid & invalid)
//! - Query execution (wide/deep fan-out, list-heavy, introspection, null
//!   propagation/errors, sync vs async resolvers, instrumentation off vs on,
//!   and DataLoader-batched execution)
//!
//! Run with:
//! `cargo bench -p artemis-core --bench core`

mod support;

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;

use artemis_bench::corpora::graphql;
use artemis_core::{
    DocumentCache, ExecutionRequest, FieldError, FieldTimingInstrumentation, Instrumentation,
    MaxComplexityInstrumentation, MaxDepthInstrumentation, Schema, SchemaBuilder, Value,
    collect_fields, execute, execute_document, validate,
};
use artemis_dataloader::{DataLoader, LoaderRegistry};
use artemis_parser::parse;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

use support::core_fixtures::{
    ItemBatchLoader, OwnedDetailResolver, RegistryDispatcher, SMALL_FRAG_QUERY, build_dl_schema,
    build_shared_str_list_schema, deep_frag_query, deep_plain_query, with_directive_decls,
};

fn build_exec_schema(list_len: usize, async_resolvers: bool) -> Schema {
    build_exec_schema_with_mode(list_len, async_resolvers, false)
}

fn build_exec_schema_with_mode(
    list_len: usize,
    async_resolvers: bool,
    use_resolve_owned: bool,
) -> Schema {
    let sdl = r"
        type Query {
            items: [Item!]!
            tree(depth: Int = 5): Node!
            nullableWithError: Node
        }
        type Item {
            id: Int!
            title: String!
            score: Int!
            active: Boolean!
            detail: Detail!
        }
        type Detail {
            label: String!
        }
        type Node {
            id: Int!
            label: String!
            child: Node
            mustNotBeNull: String!
        }
    ";

    let items_data: Vec<Value> = (0..i64::try_from(list_len).unwrap())
        .map(|i| {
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
        })
        .collect();
    let items_arc = Arc::new(items_data);

    let mut builder = SchemaBuilder::new()
        .add_sdl(sdl)
        .sync_resolver("Query", "items", move |_| {
            Ok(Value::List((*items_arc).clone()))
        })
        .sync_resolver("Query", "tree", |ctx| {
            let depth = ctx.arg_value("depth").and_then(Value::as_i64).unwrap_or(5);
            let mut node = Value::object([
                ("id", Value::Int(0)),
                ("label", Value::from("leaf")),
                ("mustNotBeNull", Value::from("ok")),
            ]);
            for d in 1..=depth {
                node = Value::object([
                    ("id", Value::Int(d)),
                    ("label", Value::String(format!("level-{d}"))),
                    ("child", node),
                    ("mustNotBeNull", Value::from("ok")),
                ]);
            }
            Ok(node)
        })
        .sync_resolver("Query", "nullableWithError", |_| {
            Ok(Value::object([
                ("id", Value::Int(1)),
                ("label", Value::from("failing")),
            ]))
        })
        .sync_resolver("Node", "mustNotBeNull", |_| Err(FieldError::new("boom")));

    if async_resolvers {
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

    builder.build().expect("valid exec schema")
}

fn bench_schema_build(c: &mut Criterion) {
    let small_sdl = with_directive_decls(graphql::SMALL_SDL);
    let medium_sdl = with_directive_decls(&graphql::medium_sdl());
    let large_sdl = with_directive_decls(&graphql::large_sdl());
    let medium_ast = artemis_parser::parse_type_system(&medium_sdl)
        .into_result()
        .expect("valid medium SDL AST");

    let mut group = c.benchmark_group("schema_build");
    for (name, sdl) in [
        ("small_sdl", small_sdl.as_str()),
        ("medium_sdl", medium_sdl.as_str()),
        ("large_sdl", large_sdl.as_str()),
    ] {
        group.throughput(Throughput::Bytes(sdl.len() as u64));
        group.bench_with_input(BenchmarkId::from_parameter(name), sdl, |b, src| {
            b.iter(|| black_box(Schema::from_sdl(black_box(src)).expect("valid schema")));
        });
    }
    group.throughput(Throughput::Bytes(medium_sdl.len() as u64));
    group.bench_function("medium_from_ast", |b| {
        b.iter(|| black_box(Schema::from_ast(black_box(&medium_ast)).expect("valid schema")));
    });
    group.finish();
}

fn bench_validation(c: &mut Criterion) {
    let medium_sdl = with_directive_decls(&graphql::medium_sdl());
    let schema = Schema::from_sdl(&medium_sdl).expect("valid medium schema");

    let valid_intro = parse(graphql::INTROSPECTION_QUERY).into_result().unwrap();
    let valid_small = parse("query { __typename __schema { queryType { name } } }")
        .into_result()
        .unwrap();
    let invalid_doc = parse(
        r"
        query Bad($unused: Int, $badType: __Schema) {
            unknownField
            __schema { queryType { nope } }
            ...MissingFrag
        }
        fragment UnusedFrag on Query { __typename }
        ",
    )
    .into_result()
    .unwrap();

    let exec_schema = build_exec_schema(10, false);
    let deep_frag_doc = parse(&deep_frag_query(20)).into_result().unwrap();

    let mut group = c.benchmark_group("validate");
    group.bench_function("valid_small", |b| {
        b.iter(|| black_box(validate(black_box(&schema), black_box(&valid_small))));
    });
    group.bench_function("valid_introspection", |b| {
        b.iter(|| black_box(validate(black_box(&schema), black_box(&valid_intro))));
    });
    group.bench_function("deep_legal_fragments_20", |b| {
        b.iter(|| black_box(validate(black_box(&exec_schema), black_box(&deep_frag_doc))));
    });
    group.bench_function("invalid_multi_rule", |b| {
        b.iter(|| black_box(validate(black_box(&schema), black_box(&invalid_doc))));
    });
    group.finish();

    let depth_inst = MaxDepthInstrumentation::new(usize::MAX);
    let complexity_inst = MaxComplexityInstrumentation::new(usize::MAX);
    let mut group = c.benchmark_group("depth_complexity");
    group.bench_function("max_depth_introspection", |b| {
        b.iter(|| black_box(depth_inst.measure_document(black_box(&valid_intro))));
    });
    group.bench_function("max_depth_fragments_20", |b| {
        b.iter(|| black_box(depth_inst.measure_document(black_box(&deep_frag_doc))));
    });
    group.bench_function("max_complexity_introspection", |b| {
        b.iter(|| {
            black_box(complexity_inst.measure_document(black_box(&schema), black_box(&valid_intro)))
        });
    });
    group.bench_function("max_complexity_fragments_20", |b| {
        b.iter(|| {
            black_box(
                complexity_inst
                    .measure_document(black_box(&exec_schema), black_box(&deep_frag_doc)),
            )
        });
    });
    group.finish();
}

#[allow(clippy::too_many_lines)]
fn bench_execution(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let sync_schema = build_exec_schema(100, false);
    let async_schema = build_exec_schema(100, true);
    let owned_async_schema = build_exec_schema_with_mode(100, true, true);
    let medium_schema = Schema::from_sdl(&with_directive_decls(&graphql::medium_sdl())).unwrap();

    let list_doc = parse("{ items { id title score active detail { label } } }")
        .into_result()
        .unwrap();
    let deep_doc = parse(
        "{ tree(depth: 8) { id label child { id label child { id label child { id label child { id label } } } } } }",
    )
    .into_result()
    .unwrap();
    let error_doc = parse("{ nullableWithError { id mustNotBeNull } }")
        .into_result()
        .unwrap();
    let intro_doc = parse(graphql::INTROSPECTION_QUERY).into_result().unwrap();

    let mut group = c.benchmark_group("execute");

    // Pre-validated execution (isolating collect + execute + serialize)
    let req_no_val = ExecutionRequest::new("").validate(false);
    group.bench_function("list_100_sync", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(execute_document(&sync_schema, &list_doc, &req_no_val).await)
            })
        });
    });

    let products_doc = parse("{ products { id title url summary } }")
        .into_result()
        .unwrap();
    let products_string_schema = build_shared_str_list_schema(1_500, false);
    let products_shared_schema = build_shared_str_list_schema(1_500, true);
    group.bench_function("list_1500_sync_resolver_string", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(
                    execute_document(&products_string_schema, &products_doc, &req_no_val).await,
                )
            })
        });
    });
    group.bench_function("list_1500_sync_resolver_shared_str", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(
                    execute_document(&products_shared_schema, &products_doc, &req_no_val).await,
                )
            })
        });
    });
    group.bench_function("list_1500_sync_resolver_string_e2e_json", |b| {
        b.iter(|| {
            rt.block_on(async {
                let resp =
                    execute_document(&products_string_schema, &products_doc, &req_no_val).await;
                black_box(resp.to_json_string())
            })
        });
    });
    group.bench_function("list_1500_sync_resolver_shared_str_e2e_json", |b| {
        b.iter(|| {
            rt.block_on(async {
                let resp =
                    execute_document(&products_shared_schema, &products_doc, &req_no_val).await;
                black_box(resp.to_json_string())
            })
        });
    });

    group.bench_function("list_100_async", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(execute_document(&async_schema, &list_doc, &req_no_val).await)
            })
        });
    });

    group.bench_function("list_100_resolve_owned", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(execute_document(&owned_async_schema, &list_doc, &req_no_val).await)
            })
        });
    });

    group.bench_function("deep_tree_sync", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(execute_document(&sync_schema, &deep_doc, &req_no_val).await)
            })
        });
    });

    group.bench_function("null_propagation_error", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(execute_document(&sync_schema, &error_doc, &req_no_val).await)
            })
        });
    });

    group.bench_function("introspection_medium_schema", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(execute_document(&medium_schema, &intro_doc, &req_no_val).await)
            })
        });
    });

    // Instrumentation off vs on
    group.bench_function("list_100_instrumentation_on", |b| {
        b.iter(|| {
            let inst: Arc<dyn Instrumentation> = Arc::new(FieldTimingInstrumentation::new(false));
            let req = ExecutionRequest::new("")
                .validate(false)
                .instrumentation(inst);
            rt.block_on(async { black_box(execute_document(&sync_schema, &list_doc, &req).await) })
        });
    });

    // DataLoader-batched execution over 100 list items
    let dl_schema = build_dl_schema(100);
    let dl_doc = parse("{ items { id label } }").into_result().unwrap();

    group.bench_function("list_100_dataloader_batched", |b| {
        b.iter(|| {
            let reg = Arc::new(LoaderRegistry::new().loader(DataLoader::new(ItemBatchLoader)));
            let req = ExecutionRequest::new("")
                .validate(false)
                .data_arc(Arc::clone(&reg))
                .dispatcher(Arc::new(RegistryDispatcher(reg)));
            rt.block_on(async { black_box(execute_document(&dl_schema, &dl_doc, &req).await) })
        });
    });

    let deep_plain_src = deep_plain_query(40);
    let deep_plain_doc = parse(&deep_plain_src).into_result().unwrap();
    let deep_frag_src = deep_frag_query(20);
    let deep_frag_doc = parse(&deep_frag_src).into_result().unwrap();

    group.bench_function("deep_legal_plain_40", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(execute_document(&sync_schema, &deep_plain_doc, &req_no_val).await)
            })
        });
    });

    group.bench_function("deep_legal_fragments_20", |b| {
        b.iter(|| {
            rt.block_on(async {
                black_box(execute_document(&sync_schema, &deep_frag_doc, &req_no_val).await)
            })
        });
    });

    // Document-cache hit workloads where `measure_operation_depth` runs on every hit.
    let cache: Arc<dyn Instrumentation> = Arc::new(DocumentCache::new());
    let warm_small = rt.block_on(execute(
        &sync_schema,
        ExecutionRequest::new(SMALL_FRAG_QUERY).instrumentation(Arc::clone(&cache)),
    ));
    assert!(warm_small.is_ok(), "{:?}", warm_small.errors);
    let warm_deep = rt.block_on(execute(
        &sync_schema,
        ExecutionRequest::new(deep_frag_src.as_str()).instrumentation(Arc::clone(&cache)),
    ));
    assert!(warm_deep.is_ok(), "{:?}", warm_deep.errors);
    group.bench_function("cache_hit_fragments_3", |b| {
        b.iter(|| {
            let req = ExecutionRequest::new(SMALL_FRAG_QUERY).instrumentation(Arc::clone(&cache));
            rt.block_on(async { black_box(execute(&sync_schema, req).await) })
        });
    });
    group.bench_function("cache_hit_deep_fragments_20", |b| {
        b.iter(|| {
            let req =
                ExecutionRequest::new(deep_frag_src.as_str()).instrumentation(Arc::clone(&cache));
            rt.block_on(async { black_box(execute(&sync_schema, req).await) })
        });
    });

    // Collect fields micro-benchmarks (plain and with fragments/inline fragments)
    let empty_frags = HashMap::new();
    let empty_vars = artemis_core::OrderedMap::new();
    let artemis_parser::Definition::Operation(ref op) = list_doc.definitions[0] else {
        panic!("expected operation");
    };
    group.bench_function("collect_fields_root", |b| {
        b.iter(|| {
            black_box(collect_fields(
                &sync_schema,
                &empty_frags,
                &empty_vars,
                sync_schema.query_type(),
                &[&op.selection_set],
            ))
        });
    });

    let cf_frag_doc = parse(
        "{ ...RootF ... on Query { nullableWithError { id } } items { id } } \
         fragment RootF on Query { tree { id } }",
    )
    .into_result()
    .unwrap();
    let mut cf_frags = HashMap::new();
    let mut cf_op = None;
    for def in &cf_frag_doc.definitions {
        match def {
            artemis_parser::Definition::Operation(o) => cf_op = Some(o),
            artemis_parser::Definition::Fragment(f) => {
                cf_frags.insert(f.name.as_str().to_owned(), f);
            }
            _ => {}
        }
    }
    let cf_op = cf_op.unwrap();
    group.bench_function("collect_fields_fragments", |b| {
        b.iter(|| {
            black_box(collect_fields(
                &sync_schema,
                &cf_frags,
                &empty_vars,
                sync_schema.query_type(),
                &[&cf_op.selection_set],
            ))
        });
    });

    group.finish();
}

fn bench_serialize(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let sync_schema = build_exec_schema(100, false);
    let medium_schema = Schema::from_sdl(&with_directive_decls(&graphql::medium_sdl())).unwrap();
    let list_doc = parse("{ items { id title score active detail { label } } }")
        .into_result()
        .unwrap();
    let intro_doc = parse(graphql::INTROSPECTION_QUERY).into_result().unwrap();
    let req_no_val = ExecutionRequest::new("").validate(false);

    let list_resp = rt.block_on(execute_document(&sync_schema, &list_doc, &req_no_val));
    let intro_resp = rt.block_on(execute_document(&medium_schema, &intro_doc, &req_no_val));

    let list_json_len = list_resp.to_json_string().len() as u64;
    let intro_json_len = intro_resp.to_json_string().len() as u64;

    let mut group = c.benchmark_group("serialize");
    group.throughput(Throughput::Bytes(list_json_len));
    group.bench_function("list_100", |b| {
        b.iter(|| black_box(black_box(&list_resp).to_json_string()));
    });
    group.throughput(Throughput::Bytes(intro_json_len));
    group.bench_function("introspection_medium_schema", |b| {
        b.iter(|| black_box(black_box(&intro_resp).to_json_string()));
    });
    group.finish();
}

criterion_group!(
    benches,
    bench_schema_build,
    bench_validation,
    bench_execution,
    bench_serialize
);
criterion_main!(benches);
