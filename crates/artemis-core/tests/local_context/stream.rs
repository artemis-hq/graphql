//! Comprehensive integration tests for `@stream` list splitting and batch
//! continuation with [`LocalContext`]:
//! - `initialCount` == 0, < len, == len, > len
//! - shorter, equal, and longer `per_item` `LocalContextTree` slices
//! - list-level + per-item `Extend`, `Replace`, `Clear`, and no-op trees
//! - sync lists (`Value::List`) and async item streams (`ItemStream`)
//! - error / null-bubble items in initial prefix and streamed batches, plus
//!   async source errors and early drop/cancellation of `ItemStream`
//! - `@defer` inside `@stream` (`item_spine`), `@stream` inside `@defer`,
//!   nested lists (`[[Item!]!]!`), abstract (`Interface`) items, and
//!   leaf/default-object inline fast paths (`start_stream_batch`)
//! - exact equivalence across non-streamed `execute`, `@stream` fast paths,
//!   and `@stream` forced-general path (`IncrementalPathProbe::force_general`)

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use artemis_core::incremental::__private::{FastPath, IncrementalPathProbe};
use artemis_core::incremental::{ItemStream, scoped_item_stream};
use artemis_core::subscription;
use artemis_core::{
    ExecutionRequest, FieldError, LocalContext, LocalContextTree, LocalContextUpdate, OrderedMap,
    ResolvedValue, Schema, SchemaBuilder, Value, execute, execute_incremental,
};

use crate::{ItemTag, Tenant, block_on};

#[derive(Clone, Debug, PartialEq, Eq)]
struct SubTag(String);

fn noop_tree() -> LocalContextTree {
    LocalContextTree::Scoped {
        update: LocalContextUpdate::ExtendMany(OrderedMap::new()),
        items: None,
    }
}

fn item_obj(id: i64) -> Value {
    Value::object([("id", Value::Int(id))])
}

fn item_obj_with_nn(id: i64, nn: Value) -> Value {
    Value::object([("id", Value::Int(id)), ("nn", nn)])
}

/// Merge incremental `@stream` payloads for a single list field back into the
/// completed list of values (and collect any errors from initial, incremental,
/// and completed entries) so we can assert exact equivalence with `execute`.
async fn run_stream_and_merge(
    schema: &Schema,
    query: &str,
    field: &str,
    req_local: LocalContext,
    force_general: bool,
) -> (Vec<String>, Value, Vec<String>, Arc<IncrementalPathProbe>) {
    let mut req = ExecutionRequest::new(query).local_context(req_local);
    let probe = Arc::new(if force_general {
        IncrementalPathProbe::force_general()
    } else {
        IncrementalPathProbe::observe()
    });
    req.data.insert_arc(Arc::clone(&probe));
    let mut stream = execute_incremental(schema, req)
        .await
        .expect("execute_incremental");
    let mut raw_payloads = Vec::new();
    let mut merged_items: Option<Vec<Value>> = None;
    let mut errors = Vec::new();
    let mut stream_id: Option<String> = None;

    while let Some(resp) = stream.next().await {
        raw_payloads.push(resp.to_json_string());
        for err in &resp.errors {
            errors.push(err.message.clone());
        }
        if let Some(Value::Object(map)) = &resp.data
            && let Some(val) = map.get(field)
        {
            match val {
                Value::List(items) => merged_items = Some(items.clone()),
                Value::Null => merged_items = None,
                other => panic!("unexpected list value: {other:?}"),
            }
        }
        if let Some(inc) = &resp.incremental {
            for p in &inc.pending {
                if p.path.len() == 1
                    && matches!(&p.path[0], artemis_core::PathSegment::Field(f) if f == field)
                {
                    stream_id = Some(p.id.clone());
                }
            }
            for entry in &inc.incremental {
                if let artemis_core::incremental::IncrementalResult::Stream {
                    id,
                    items,
                    errors: entry_errors,
                } = entry
                    && stream_id.as_deref() == Some(id.as_str())
                {
                    merged_items
                        .get_or_insert_with(Vec::new)
                        .extend(items.iter().cloned());
                    for err in entry_errors {
                        errors.push(err.message.clone());
                    }
                }
            }
            for comp in &inc.completed {
                if stream_id.as_deref() == Some(comp.id.as_str()) {
                    for err in &comp.errors {
                        errors.push(err.message.clone());
                    }
                }
            }
        }
    }

    let merged_value = merged_items.map_or(Value::Null, Value::List);
    (raw_payloads, merged_value, errors, probe)
}

fn build_item_schema<F>(resolver: F) -> Schema
where
    F: Fn() -> Result<ResolvedValue, FieldError> + Send + Sync + 'static,
{
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                items: [Item!]
                nonNullItems: [Item!]!
                nullableItems: [Item]
            }
            type Item {
                id: Int!
                label: String!
                nn: String!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_scoped_resolver("Query", "items", move |_| resolver())
        .sync_resolver("Item", "label", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{id}:{t}:{tag}")))
        })
        .build()
        .expect("schema")
}

#[test]
fn sync_list_initial_count_boundary_cases_match_execute_on_fast_and_general() {
    // 3 items with both list-level Tenant and per-item ItemTag (including a
    // middle None and a Replace/Clear variant).
    let schema = build_item_schema(|| {
        let vals = Value::List(vec![item_obj(0), item_obj(1), item_obj(2)]);
        let tree = LocalContextTree::Scoped {
            update: LocalContextUpdate::extend(Tenant("list-t".into())),
            items: Some(Box::new([
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("t0".into()),
                ))),
                None,
                Some(LocalContextTree::scoped(LocalContextUpdate::replace(
                    LocalContext::new().with(ItemTag("replaced-2".into())),
                ))),
            ])),
        };
        Ok(ResolvedValue::with_local_updates(
            vals,
            Some(Box::new(tree)),
        ))
    });

    let req_local = LocalContext::new().with(Tenant("req-t".into()));
    let baseline = block_on(execute(
        &schema,
        ExecutionRequest::new("{ items { label } }").local_context(req_local.clone()),
    ));
    assert!(baseline.errors.is_empty(), "{:?}", baseline.errors);
    let expected = baseline
        .data
        .unwrap()
        .as_object()
        .unwrap()
        .get("items")
        .unwrap()
        .clone();
    assert_eq!(
        expected.to_json_string(),
        r#"[{"label":"0:list-t:t0"},{"label":"1:list-t:-"},{"label":"2:-:replaced-2"}]"#
    );

    // Test initialCount == 0, < len (1, 2), == len (3), > len (4).
    for initial_count in [0, 1, 2, 3, 4] {
        let query = format!("{{ items @stream(initialCount: {initial_count}) {{ label }} }}");
        let (fast_payloads, fast_merged, fast_errs, fast_probe) = block_on(run_stream_and_merge(
            &schema,
            &query,
            "items",
            req_local.clone(),
            false,
        ));
        let (gen_payloads, gen_merged, gen_errs, _) = block_on(run_stream_and_merge(
            &schema,
            &query,
            "items",
            req_local.clone(),
            true,
        ));

        assert!(fast_errs.is_empty(), "ic={initial_count}: {fast_errs:?}");
        assert!(gen_errs.is_empty(), "ic={initial_count}: {gen_errs:?}");
        assert_eq!(fast_merged, expected, "ic={initial_count} fast");
        assert_eq!(gen_merged, expected, "ic={initial_count} general");
        assert_eq!(fast_payloads, gen_payloads, "ic={initial_count} payloads");
        assert!(
            fast_probe.taken(FastPath::CompiledItems) > 0,
            "ic={initial_count} should use compiled item plan"
        );
        if initial_count <= 3 {
            assert_eq!(
                fast_payloads.len(),
                2,
                "ic={initial_count} should announce stream and complete in 2 payloads: {fast_payloads:?}"
            );
        } else {
            assert_eq!(
                fast_payloads.len(),
                1,
                "ic={initial_count} > len should complete in 1 payload: {fast_payloads:?}"
            );
        }
    }
}

#[test]
fn sync_list_shorter_longer_and_noop_per_item_slices_match_execute() {
    type CaseBuilder = fn() -> LocalContextTree;
    let cases: &[(&str, CaseBuilder)] = &[
        ("empty_per_item", || LocalContextTree::List(Box::new([]))),
        ("shorter_per_item_prefix_only", || {
            LocalContextTree::List(Box::new([Some(LocalContextTree::scoped(
                LocalContextUpdate::extend(ItemTag("only-0".into())),
            ))]))
        }),
        ("all_none_per_item", || {
            LocalContextTree::List(Box::new([None, None, None]))
        }),
        ("noop_trees_per_item", || LocalContextTree::Scoped {
            update: LocalContextUpdate::ExtendMany(OrderedMap::new()),
            items: Some(Box::new([Some(noop_tree()), Some(noop_tree())])),
        }),
        ("longer_per_item_extra_trailing", || {
            LocalContextTree::List(Box::new([
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("t0".into()),
                ))),
                None,
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("t2".into()),
                ))),
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("oob-3".into()),
                ))),
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("oob-4".into()),
                ))),
            ]))
        }),
        ("longer_per_item_only_oob_some", || {
            LocalContextTree::List(Box::new([
                None,
                None,
                None,
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("oob-3".into()),
                ))),
            ]))
        }),
    ];

    let req_local = LocalContext::new().with(Tenant("req".into()));
    for &(name, make_tree) in cases {
        let schema = build_item_schema(move || {
            let vals = Value::List(vec![item_obj(0), item_obj(1), item_obj(2)]);
            Ok(ResolvedValue::with_local_updates(
                vals,
                Some(Box::new(make_tree())),
            ))
        });
        let baseline = block_on(execute(
            &schema,
            ExecutionRequest::new("{ items { label } }").local_context(req_local.clone()),
        ));
        assert!(baseline.errors.is_empty(), "{name}: {:?}", baseline.errors);
        let expected = baseline
            .data
            .unwrap()
            .as_object()
            .unwrap()
            .get("items")
            .unwrap()
            .clone();

        for initial_count in [0, 1, 2, 3, 4] {
            let query = format!("{{ items @stream(initialCount: {initial_count}) {{ label }} }}");
            let (fast_payloads, fast_merged, fast_errs, _) = block_on(run_stream_and_merge(
                &schema,
                &query,
                "items",
                req_local.clone(),
                false,
            ));
            let (gen_payloads, gen_merged, gen_errs, _) = block_on(run_stream_and_merge(
                &schema,
                &query,
                "items",
                req_local.clone(),
                true,
            ));

            assert!(fast_errs.is_empty(), "{name} ic={initial_count}");
            assert!(gen_errs.is_empty(), "{name} ic={initial_count}");
            assert_eq!(fast_merged, expected, "{name} ic={initial_count} fast");
            assert_eq!(gen_merged, expected, "{name} ic={initial_count} general");
            assert_eq!(
                fast_payloads, gen_payloads,
                "{name} ic={initial_count} payloads"
            );
        }
    }
}

#[test]
fn empty_sync_list_initial_count_zero_and_one() {
    let schema = build_item_schema(|| {
        let tree = LocalContextTree::Scoped {
            update: LocalContextUpdate::extend(Tenant("list-t".into())),
            items: Some(Box::new([Some(LocalContextTree::scoped(
                LocalContextUpdate::extend(ItemTag("unused".into())),
            ))])),
        };
        Ok(ResolvedValue::with_local_updates(
            Value::List(Vec::new()),
            Some(Box::new(tree)),
        ))
    });

    for (ic, expected_payloads) in [(0, 2), (1, 1)] {
        let query = format!("{{ items @stream(initialCount: {ic}) {{ label }} }}");
        let (fast_p, fast_m, fast_e, _) = block_on(run_stream_and_merge(
            &schema,
            &query,
            "items",
            LocalContext::new(),
            false,
        ));
        let (gen_p, gen_m, gen_e, _) = block_on(run_stream_and_merge(
            &schema,
            &query,
            "items",
            LocalContext::new(),
            true,
        ));
        assert_eq!(fast_e, Vec::<String>::new());
        assert_eq!(gen_e, Vec::<String>::new());
        assert_eq!(fast_m, Value::List(Vec::new()));
        assert_eq!(gen_m, Value::List(Vec::new()));
        assert_eq!(fast_p, gen_p);
        assert_eq!(fast_p.len(), expected_payloads, "ic={ic}: {fast_p:?}");
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn async_item_stream_all_initial_counts_and_pending_handoff_match_execute() {
    fn make_items(tenant: &str) -> Vec<Result<ResolvedValue, FieldError>> {
        vec![
            Ok(ResolvedValue::new(item_obj(0)).with_local(ItemTag(format!("{tenant}-a0")))),
            // No-op local context tree on item 1 must behave identically to None.
            Ok(ResolvedValue::with_local_updates(
                item_obj(1),
                Some(Box::new(noop_tree())),
            )),
            Ok(ResolvedValue::new(item_obj(2))
                .replace_local(LocalContext::new().with(ItemTag("fresh-2".into())))),
        ]
    }

    // Stream that yields Pending once before each item so inline fast-path
    // handoff (`start_stream_batch` -> `run_stream_batch`) is also exercised.
    fn ticking_scoped(items: Vec<Result<ResolvedValue, FieldError>>) -> ItemStream {
        struct Ticking {
            iter: std::vec::IntoIter<Result<ResolvedValue, FieldError>>,
            ready: bool,
        }
        impl artemis_core::Stream for Ticking {
            type Item = Result<ResolvedValue, FieldError>;
            fn poll_next(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Option<Self::Item>> {
                if self.ready {
                    self.ready = false;
                    std::task::Poll::Ready(self.iter.next())
                } else {
                    self.ready = true;
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                }
            }
        }
        scoped_item_stream(Ticking {
            iter: items.into_iter(),
            ready: false,
        })
    }

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                readyItems: [Item!]!
                tickingItems: [Item!]!
                inlinePlain: [Plain!]!
            }
            type Item {
                id: Int!
                label: String!
            }
            type Plain {
                id: Int!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_list_stream("Query", "readyItems", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            Ok(scoped_item_stream(subscription::iter(make_items(t))))
        })
        .sync_list_stream("Query", "tickingItems", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            Ok(ticking_scoped(make_items(t)))
        })
        .sync_list_stream("Query", "inlinePlain", |_| {
            Ok(ticking_scoped(make_items("p")))
        })
        .sync_resolver("Item", "label", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{id}:{t}:{tag}")))
        })
        .build()
        .expect("schema");

    let req_local = LocalContext::new().with(Tenant("req".into()));
    let baseline = block_on(execute(
        &schema,
        ExecutionRequest::new("{ readyItems { label } }").local_context(req_local.clone()),
    ));
    assert!(baseline.errors.is_empty(), "{:?}", baseline.errors);
    let expected = baseline
        .data
        .unwrap()
        .as_object()
        .unwrap()
        .get("readyItems")
        .unwrap()
        .clone();
    assert_eq!(
        expected.to_json_string(),
        r#"[{"label":"0:req:req-a0"},{"label":"1:req:-"},{"label":"2:-:fresh-2"}]"#
    );

    for field in ["readyItems", "tickingItems"] {
        for ic in [0, 1, 2, 3, 4] {
            let query = format!("{{ {field} @stream(initialCount: {ic}) {{ label }} }}");
            let (fast_p, fast_m, fast_e, _) = block_on(run_stream_and_merge(
                &schema,
                &query,
                field,
                req_local.clone(),
                false,
            ));
            let (gen_p, gen_m, gen_e, _) = block_on(run_stream_and_merge(
                &schema,
                &query,
                field,
                req_local.clone(),
                true,
            ));
            assert!(fast_e.is_empty(), "{field} ic={ic}");
            assert!(gen_e.is_empty(), "{field} ic={ic}");
            assert_eq!(fast_m, expected, "{field} ic={ic} fast");
            assert_eq!(gen_m, expected, "{field} ic={ic} general");
            assert_eq!(fast_p, gen_p, "{field} ic={ic} payloads");
        }
    }

    // Inline fast path with pending async handoff (`start_stream_batch` -> `run_stream_batch`).
    let (fast_p, fast_m, fast_e, _) = block_on(run_stream_and_merge(
        &schema,
        "{ inlinePlain @stream(initialCount: 1) { id } }",
        "inlinePlain",
        req_local.clone(),
        false,
    ));
    let (gen_p, gen_m, gen_e, _) = block_on(run_stream_and_merge(
        &schema,
        "{ inlinePlain @stream(initialCount: 1) { id } }",
        "inlinePlain",
        req_local,
        true,
    ));
    assert_eq!(fast_e, Vec::<String>::new());
    assert_eq!(gen_e, Vec::<String>::new());
    assert_eq!(fast_m, gen_m);
    assert_eq!(fast_p, gen_p);
}

#[test]
fn inline_stream_batch_fast_path_sync_scoped_matches_general() {
    // Plain default-field object (no custom resolvers) exercises `start_stream_batch`
    // inline fast path with `SyncScoped` and `Empty` sources!
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                plain: [Plain!]!
                leaves: [Int!]!
            }
            type Plain {
                id: Int!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_scoped_resolver("Query", "plain", |_| {
            let vals = Value::List(vec![item_obj(1), item_obj(2), item_obj(3)]);
            let tree = LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(Tenant("t".into())),
                items: Some(Box::new([
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("a".into()),
                    ))),
                    None,
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("c".into()),
                    ))),
                ])),
            };
            Ok(ResolvedValue::with_local_updates(
                vals,
                Some(Box::new(tree)),
            ))
        })
        .sync_scoped_resolver("Query", "leaves", |_| {
            let vals = Value::List(vec![Value::Int(10), Value::Int(20)]);
            let tree = LocalContextTree::List(Box::new([
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("x".into()),
                ))),
                Some(noop_tree()),
            ]));
            Ok(ResolvedValue::with_local_updates(
                vals,
                Some(Box::new(tree)),
            ))
        })
        .build()
        .expect("schema");

    for (field, sel, ics) in [
        ("plain", "{ id }", &[0, 1, 2, 3, 4][..]),
        ("leaves", "", &[0, 1, 2, 3][..]),
    ] {
        for &ic in ics {
            let query = format!("{{ {field} @stream(initialCount: {ic}) {sel} }}");
            let (fast_p, fast_m, fast_e, probe) = block_on(run_stream_and_merge(
                &schema,
                &query,
                field,
                LocalContext::new(),
                false,
            ));
            let (gen_p, gen_m, gen_e, _) = block_on(run_stream_and_merge(
                &schema,
                &query,
                field,
                LocalContext::new(),
                true,
            ));
            assert!(fast_e.is_empty(), "{field} ic={ic}");
            assert!(gen_e.is_empty(), "{field} ic={ic}");
            assert_eq!(fast_m, gen_m, "{field} ic={ic}");
            assert_eq!(fast_p, gen_p, "{field} ic={ic}");
            if (field == "plain" && ic <= 3) || (field == "leaves" && ic <= 2) {
                assert!(
                    probe.taken(FastPath::InlineStreamBatch) > 0,
                    "{field} ic={ic} should take InlineStreamBatch fast path"
                );
            }
        }
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn stream_with_defer_spine_nested_list_and_abstract_items_preserve_local_context() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                items: [Item!]!
                nodes: [Node!]!
                matrix: [[Item!]!]!
                wrapper: Wrapper!
            }
            type Wrapper {
                items: [Item!]!
            }
            interface Node {
                label: String!
            }
            type Item implements Node {
                id: Int!
                label: String!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_scoped_resolver("Query", "items", |_| {
            let vals = Value::List(vec![item_obj(0), item_obj(1), item_obj(2)]);
            let tree = LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(Tenant("spine-list".into())),
                items: Some(Box::new([
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("i0".into()),
                    ))),
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("i1".into()),
                    ))),
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("i2".into()),
                    ))),
                ])),
            };
            Ok(ResolvedValue::with_local_updates(
                vals,
                Some(Box::new(tree)),
            ))
        })
        .sync_scoped_resolver("Query", "nodes", |_| {
            let vals = Value::List(vec![
                Value::object([("__typename", Value::from("Item")), ("id", Value::Int(0))]),
                Value::object([("__typename", Value::from("Item")), ("id", Value::Int(1))]),
            ]);
            let tree = LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(Tenant("abs-list".into())),
                items: Some(Box::new([
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("a0".into()),
                    ))),
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("a1".into()),
                    ))),
                ])),
            };
            Ok(ResolvedValue::with_local_updates(
                vals,
                Some(Box::new(tree)),
            ))
        })
        .sync_scoped_resolver("Query", "matrix", |_| {
            let vals = Value::List(vec![
                Value::List(vec![item_obj(0), item_obj(1)]),
                Value::List(vec![item_obj(2), item_obj(3)]),
            ]);
            let row0 = LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(SubTag("r0".into())),
                items: Some(Box::new([
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("c00".into()),
                    ))),
                    None,
                ])),
            };
            let row1 = LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(SubTag("r1".into())),
                items: Some(Box::new([
                    None,
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("c11".into()),
                    ))),
                ])),
            };
            let tree = LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(Tenant("mat".into())),
                items: Some(Box::new([Some(row0), Some(row1)])),
            };
            Ok(ResolvedValue::with_local_updates(
                vals,
                Some(Box::new(tree)),
            ))
        })
        .sync_scoped_resolver("Query", "wrapper", |_| {
            Ok(ResolvedValue::new(Value::Object(OrderedMap::new()))
                .with_local(Tenant("from-defer-parent".into())))
        })
        .sync_scoped_resolver("Wrapper", "items", |_| {
            let vals = Value::List(vec![item_obj(0), item_obj(1)]);
            let tree = LocalContextTree::List(Box::new([
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("w0".into()),
                ))),
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("w1".into()),
                ))),
            ]));
            Ok(ResolvedValue::with_local_updates(
                vals,
                Some(Box::new(tree)),
            ))
        })
        .sync_resolver("Item", "label", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            let sub = ctx.local_opt::<SubTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{id}:{t}:{tag}:{sub}")))
        })
        .build()
        .expect("schema");

    // 1. `@defer` inside `@stream` (`item_spine == true`):
    for force_general in [false, true] {
        let mut req =
            ExecutionRequest::new("{ items @stream(initialCount: 1) { id ... @defer { label } } }");
        if force_general {
            req.data
                .insert_arc(Arc::new(IncrementalPathProbe::force_general()));
        }
        let payloads: Vec<String> = block_on(async {
            let mut s = execute_incremental(&schema, req).await.unwrap();
            let mut out = Vec::new();
            while let Some(p) = s.next().await {
                out.push(p.to_json_string());
            }
            out
        });
        let joined = payloads.join("\n");
        assert!(joined.contains("0:spine-list:i0:-"), "{joined}");
        assert!(joined.contains("1:spine-list:i1:-"), "{joined}");
        assert!(joined.contains("2:spine-list:i2:-"), "{joined}");
    }

    // 2. `@stream` inside `@defer`:
    for force_general in [false, true] {
        let mut req = ExecutionRequest::new(
            "{ wrapper { ... @defer { items @stream(initialCount: 1) { label } } } }",
        );
        if force_general {
            req.data
                .insert_arc(Arc::new(IncrementalPathProbe::force_general()));
        }
        let payloads: Vec<String> = block_on(async {
            let mut s = execute_incremental(&schema, req).await.unwrap();
            let mut out = Vec::new();
            while let Some(p) = s.next().await {
                out.push(p.to_json_string());
            }
            out
        });
        let joined = payloads.join("\n");
        assert!(joined.contains("0:from-defer-parent:w0:-"), "{joined}");
        assert!(joined.contains("1:from-defer-parent:w1:-"), "{joined}");
    }

    // 3. Abstract (`Interface`) items with `@stream`:
    let baseline_nodes = block_on(execute(
        &schema,
        ExecutionRequest::new("{ nodes { label } }"),
    ))
    .data
    .unwrap()
    .as_object()
    .unwrap()
    .get("nodes")
    .unwrap()
    .clone();
    for ic in [0, 1, 2] {
        let q = format!("{{ nodes @stream(initialCount: {ic}) {{ label }} }}");
        let (fp, fm, fe, _) = block_on(run_stream_and_merge(
            &schema,
            &q,
            "nodes",
            LocalContext::new(),
            false,
        ));
        let (gp, gm, ge, _) = block_on(run_stream_and_merge(
            &schema,
            &q,
            "nodes",
            LocalContext::new(),
            true,
        ));
        assert!(fe.is_empty() && ge.is_empty());
        assert_eq!(fm, baseline_nodes);
        assert_eq!(gm, baseline_nodes);
        assert_eq!(fp, gp);
    }

    // 4. Nested list `[[Item!]!]!` with `@stream` on outer list:
    let baseline_matrix = block_on(execute(
        &schema,
        ExecutionRequest::new("{ matrix { label } }"),
    ))
    .data
    .unwrap()
    .as_object()
    .unwrap()
    .get("matrix")
    .unwrap()
    .clone();
    assert_eq!(
        baseline_matrix.to_json_string(),
        r#"[[{"label":"0:mat:c00:r0"},{"label":"1:mat:-:r0"}],[{"label":"2:mat:-:r1"},{"label":"3:mat:c11:r1"}]]"#
    );
    for ic in [0, 1, 2] {
        let q = format!("{{ matrix @stream(initialCount: {ic}) {{ label }} }}");
        let (fp, fm, fe, _) = block_on(run_stream_and_merge(
            &schema,
            &q,
            "matrix",
            LocalContext::new(),
            false,
        ));
        let (gp, gm, ge, _) = block_on(run_stream_and_merge(
            &schema,
            &q,
            "matrix",
            LocalContext::new(),
            true,
        ));
        assert!(fe.is_empty() && ge.is_empty());
        assert_eq!(fm, baseline_matrix);
        assert_eq!(gm, baseline_matrix);
        assert_eq!(fp, gp);
    }
}

struct CountingStream {
    items: std::vec::IntoIter<Result<ResolvedValue, FieldError>>,
    polls: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
}

impl Drop for CountingStream {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

impl artemis_core::Stream for CountingStream {
    type Item = Result<ResolvedValue, FieldError>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        std::task::Poll::Ready(self.items.next())
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn error_and_null_bubble_in_sync_and_async_streams_drop_source_and_match_general() {
    let polls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));

    let polls_clone = Arc::clone(&polls);
    let dropped_clone = Arc::clone(&dropped);
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                syncFail: [Item!]
                asyncFail: [Item!]
                asyncSrcErr: [Item!]
            }
            type Item {
                id: Int!
                nn: String!
                label: String!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_scoped_resolver("Query", "syncFail", |_| {
            let vals = Value::List(vec![
                item_obj_with_nn(0, Value::from("ok0")),
                item_obj_with_nn(1, Value::from("ok1")),
                item_obj_with_nn(2, Value::Null), // bubbles in batch!
                item_obj_with_nn(3, Value::from("ok3")),
            ]);
            let tree = LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(Tenant("t".into())),
                items: Some(Box::new([
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("k0".into()),
                    ))),
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("k1".into()),
                    ))),
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("k2".into()),
                    ))),
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("k3".into()),
                    ))),
                ])),
            };
            Ok(ResolvedValue::with_local_updates(
                vals,
                Some(Box::new(tree)),
            ))
        })
        .sync_list_stream("Query", "asyncFail", move |_| {
            let items = vec![
                Ok(ResolvedValue::new(item_obj_with_nn(0, Value::from("ok0")))
                    .with_local(ItemTag("a0".into()))),
                Ok(ResolvedValue::new(item_obj_with_nn(1, Value::Null))
                    .with_local(ItemTag("a1".into()))),
                Ok(
                    ResolvedValue::new(item_obj_with_nn(2, Value::from("never")))
                        .with_local(ItemTag("a2".into())),
                ),
            ];
            Ok(scoped_item_stream(CountingStream {
                items: items.into_iter(),
                polls: Arc::clone(&polls_clone),
                dropped: Arc::clone(&dropped_clone),
            }))
        })
        .sync_list_stream("Query", "asyncSrcErr", |_| {
            let items = vec![
                Ok(ResolvedValue::new(item_obj_with_nn(0, Value::from("ok0")))
                    .with_local(ItemTag("e0".into()))),
                Err(FieldError::new("boom")),
                Ok(ResolvedValue::new(item_obj_with_nn(
                    2,
                    Value::from("never"),
                ))),
            ];
            Ok(scoped_item_stream(subscription::iter(items)))
        })
        .sync_resolver("Item", "label", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{id}:{t}:{tag}")))
        })
        .build()
        .expect("schema");

    // 1. Sync list: item 2 fails non-null in batch -> item 0 in initial, item 1 delivered,
    //    item 2 completes stream with error, item 3 dropped; fast == general.
    let q_sync = "{ syncFail @stream(initialCount: 1) { label nn } }";
    let (fp, fm, fe, _) = block_on(run_stream_and_merge(
        &schema,
        q_sync,
        "syncFail",
        LocalContext::new(),
        false,
    ));
    let (gp, gm, ge, _) = block_on(run_stream_and_merge(
        &schema,
        q_sync,
        "syncFail",
        LocalContext::new(),
        true,
    ));
    assert_eq!(fp, gp);
    assert_eq!(fm, gm);
    assert_eq!(fe, ge);
    assert_eq!(
        fm.to_json_string(),
        r#"[{"label":"0:t:k0","nn":"ok0"},{"label":"1:t:k1","nn":"ok1"}]"#
    );
    assert_eq!(fe.len(), 1);
    assert!(fe[0].contains("Item.nn"), "{fe:?}");

    // 2. Async stream: item 1 fails non-null in batch 1 -> stream dropped immediately
    //    without polling item 2!
    for force_general in [false, true] {
        polls.store(0, Ordering::SeqCst);
        dropped.store(false, Ordering::SeqCst);
        let async_query = "{ asyncFail @stream(initialCount: 1) { label nn } }";
        let (_, m, e, _) = block_on(run_stream_and_merge(
            &schema,
            async_query,
            "asyncFail",
            LocalContext::new().with(Tenant("req".into())),
            force_general,
        ));
        assert_eq!(m.to_json_string(), r#"[{"label":"0:req:a0","nn":"ok0"}]"#);
        assert_eq!(e.len(), 1);
        assert!(
            dropped.load(Ordering::SeqCst),
            "ItemStream must be dropped on failure"
        );
        assert_eq!(
            polls.load(Ordering::SeqCst),
            2,
            "item 2 must never be polled after item 1 failed"
        );
    }

    // 3. Async stream: item 1 fails non-null inside initial prefix (ic = 2) ->
    //    list becomes null, no stream announced, item 2 never polled!
    polls.store(0, Ordering::SeqCst);
    dropped.store(false, Ordering::SeqCst);
    let (fp, fm, fe, _) = block_on(run_stream_and_merge(
        &schema,
        "{ asyncFail @stream(initialCount: 2) { label nn } }",
        "asyncFail",
        LocalContext::new(),
        false,
    ));
    assert_eq!(
        fp.len(),
        1,
        "no stream announced when initial fails: {fp:?}"
    );
    assert_eq!(fm, Value::Null);
    assert_eq!(fe.len(), 1);
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(polls.load(Ordering::SeqCst), 2);

    // 4. Async source error after initialCount: delivers item 0, completes stream with "boom".
    let (fp, fm, fe, _) = block_on(run_stream_and_merge(
        &schema,
        "{ asyncSrcErr @stream(initialCount: 1) { label nn } }",
        "asyncSrcErr",
        LocalContext::new(),
        false,
    ));
    let (gp, gm, ge, _) = block_on(run_stream_and_merge(
        &schema,
        "{ asyncSrcErr @stream(initialCount: 1) { label nn } }",
        "asyncSrcErr",
        LocalContext::new(),
        true,
    ));
    assert_eq!(fp, gp);
    assert_eq!(fm, gm);
    assert_eq!(fe, ge);
    assert_eq!(fm.to_json_string(), r#"[{"label":"0:-:e0","nn":"ok0"}]"#);
    assert_eq!(fe, vec!["boom".to_owned()]);
}
