//! Regression and conformance tests for the `LocalContextUpdate` /
//! `LocalContextTree` / `ResolvedValue` state machine (`local_context.rs`),
//! corresponding to `crates/artemis-core/spec/LocalContextTree.tla`.

use std::sync::Arc;

use artemis_core::{
    ExecutionRequest, FieldWrapContext, FieldWrapper, Instrumentation, LocalContext,
    LocalContextTree, LocalContextUpdate, NextField, OrderedMap, ResolveFuture, ResolvedValue,
    SchemaBuilder, Value, execute,
};

use crate::{ItemTag, Locale, Tenant, block_on};

/// Evaluate a `LocalContextTree` at node level and at list item `idx`.
fn eval_node(tree: Option<&LocalContextTree>, base: &LocalContext) -> LocalContext {
    match tree {
        Some(t) => t.split_for_value_ref(base).0,
        None => base.clone(),
    }
}

fn eval_item(tree: Option<&LocalContextTree>, base: &LocalContext, idx: usize) -> LocalContext {
    match tree {
        Some(t) => {
            let (node_ctx, items) = t.split_for_value_ref(base);
            match items.and_then(|s| s.get(idx)).and_then(Option::as_ref) {
                Some(child) => child.split_for_value_ref(&node_ctx).0,
                None => node_ctx,
            }
        }
        None => base.clone(),
    }
}

// ---------------------------------------------------------------------------
// LC-1: ResolvedValue::clear_local() must clear per-item context on lists
// ---------------------------------------------------------------------------

struct ClearListWrapper;

impl FieldWrapper for ClearListWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let is_items = ctx.resolve.field_def.name == "items";
        let fut = next.resolve(ctx);
        if is_items {
            fut.map(|res| res.map(ResolvedValue::clear_local))
        } else {
            fut
        }
    }
}

impl Instrumentation for ClearListWrapper {
    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

#[test]
fn clear_local_on_list_clears_per_item_context() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { items: [Item!]! }
            type Item { id: ID! info: String! }
            ",
        )
        .sync_scoped_resolver("Query", "items", |_| {
            let vals = Value::List(vec![
                Value::object([("id", Value::from("1"))]),
                Value::object([("id", Value::from("2"))]),
            ]);
            let tree = LocalContextTree::list(vec![
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("secret-1".to_owned()),
                ))),
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    Tenant("item-tenant".to_owned()),
                ))),
            ])
            .map(Box::new);
            Ok(ResolvedValue::with_local_updates(vals, tree))
        })
        .sync_resolver("Item", "info", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{t}:{tag}")))
        })
        .build()
        .expect("schema");

    let req = ExecutionRequest::new("{ items { info } }")
        .local(Tenant("req-tenant".to_owned()))
        .instrumentation(Arc::new(ClearListWrapper));
    let resp = block_on(execute(&schema, req));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"items":[{"info":"-:-"},{"info":"-:-"}]}"#
    );
}

// ---------------------------------------------------------------------------
// LC-2: ResolvedValue::replace_local() must replace per-item context on lists
// ---------------------------------------------------------------------------

struct ReplaceListWrapper;

impl FieldWrapper for ReplaceListWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let is_items = ctx.resolve.field_def.name == "items";
        let fut = next.resolve(ctx);
        if is_items {
            fut.map(|res| {
                res.map(|rv| {
                    rv.replace_local(LocalContext::new().with(Locale("wrapper-only".to_owned())))
                })
            })
        } else {
            fut
        }
    }
}

impl Instrumentation for ReplaceListWrapper {
    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

#[test]
fn replace_local_on_list_replaces_per_item_context() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { items: [Item!]! }
            type Item { id: ID! info: String! }
            ",
        )
        .sync_scoped_resolver("Query", "items", |_| {
            let vals = Value::List(vec![
                Value::object([("id", Value::from("1"))]),
                Value::object([("id", Value::from("2"))]),
            ]);
            let tree = LocalContextTree::list(vec![
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("secret-1".to_owned()),
                ))),
                Some(LocalContextTree::scoped(LocalContextUpdate::clear())),
            ])
            .map(Box::new);
            Ok(ResolvedValue::with_local_updates(vals, tree))
        })
        .sync_resolver("Item", "info", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let l = ctx.local_opt::<Locale>().map_or("-", |l| l.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{t}:{l}:{tag}")))
        })
        .build()
        .expect("schema");

    let req = ExecutionRequest::new("{ items { info } }")
        .local(Tenant("req-tenant".to_owned()))
        .instrumentation(Arc::new(ReplaceListWrapper));
    let resp = block_on(execute(&schema, req));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"items":[{"info":"-:wrapper-only:-"},{"info":"-:wrapper-only:-"}]}"#
    );
}

// ---------------------------------------------------------------------------
// LC-3: ResolvedValue::with_local() overrides conflicting item keys and
// survives item-level clear_local()
// ---------------------------------------------------------------------------

struct OverrideTenantWrapper;

impl FieldWrapper for OverrideTenantWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let is_items = ctx.resolve.field_def.name == "items";
        let fut = next.resolve(ctx);
        if is_items {
            fut.map(|res| res.map(|rv| rv.with_local(Tenant("wrapper".to_owned()))))
        } else {
            fut
        }
    }
}

impl Instrumentation for OverrideTenantWrapper {
    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

#[test]
fn with_local_on_list_overrides_item_key_and_applies_on_top_of_item_clear() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { items: [Item!]! }
            type Item { id: ID! info: String! }
            ",
        )
        .sync_scoped_resolver("Query", "items", |_| {
            let vals = Value::List(vec![
                Value::object([("id", Value::from("1"))]),
                Value::object([("id", Value::from("2"))]),
                Value::object([("id", Value::from("3"))]),
            ]);
            let tree = LocalContextTree::list(vec![
                // Item 0 sets conflicting Tenant AND disjoint ItemTag.
                Some(LocalContextTree::scoped(
                    LocalContextUpdate::extend(Tenant("item-0".to_owned()))
                        .and_with(ItemTag("tag-0".to_owned())),
                )),
                // Item 1 clears inherited context.
                Some(LocalContextTree::scoped(LocalContextUpdate::clear())),
                // Item 2 inherits plain list context.
                None,
            ])
            .map(Box::new);
            Ok(ResolvedValue::with_local_updates(vals, tree))
        })
        .sync_resolver("Item", "info", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let l = ctx.local_opt::<Locale>().map_or("-", |l| l.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{t}:{l}:{tag}")))
        })
        .build()
        .expect("schema");

    let req = ExecutionRequest::new("{ items { info } }")
        .local(Tenant("req".to_owned()))
        .local(Locale("en".to_owned()))
        .instrumentation(Arc::new(OverrideTenantWrapper));
    let resp = block_on(execute(&schema, req));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"items":[{"info":"wrapper:en:tag-0"},{"info":"wrapper:-:-"},{"info":"wrapper:en:-"}]}"#
    );
}

// ---------------------------------------------------------------------------
// LC-4: LocalContextTree::wrap obeys outer-wraps-inner left-action law
// ---------------------------------------------------------------------------

#[test]
fn wrap_obeys_outer_wraps_inner_precedence_and_action_law() {
    let base = LocalContext::new()
        .with(Tenant("base".to_owned()))
        .with(Locale("base".to_owned()));

    // Wrapping a Scoped inner with an outer update: inner shadows outer,
    // matching how list items shadow list-level updates.
    let inner = Some(Box::new(LocalContextTree::scoped(
        LocalContextUpdate::extend(Tenant("inner".to_owned())),
    )));
    let wrapped = Some(Box::new(LocalContextTree::wrap(
        LocalContextUpdate::extend(Tenant("outer".to_owned())),
        inner,
    )));
    assert_eq!(
        eval_node(wrapped.as_deref(), &base).get::<Tenant>(),
        Some(&Tenant("inner".to_owned()))
    );

    // Left-action law: wrap(u1, wrap(u2, T)) == wrap(compose(u1, u2), T)
    let list_inner = LocalContextTree::list(vec![Some(LocalContextTree::scoped(
        LocalContextUpdate::extend(ItemTag("item".to_owned())),
    ))])
    .map(Box::new);
    let u1 = LocalContextUpdate::extend(Tenant("outer".to_owned()));
    let u2 = LocalContextUpdate::extend(Tenant("middle".to_owned()));

    let lhs = Some(Box::new(LocalContextTree::wrap(
        u1.clone(),
        Some(Box::new(LocalContextTree::wrap(
            u2.clone(),
            list_inner.clone(),
        ))),
    )));
    let rhs = Some(Box::new(LocalContextTree::wrap(
        LocalContextUpdate::compose(u1, u2),
        list_inner,
    )));
    assert_eq!(
        eval_node(lhs.as_deref(), &base).get::<Tenant>(),
        eval_node(rhs.as_deref(), &base).get::<Tenant>()
    );
    assert_eq!(
        eval_item(lhs.as_deref(), &base, 0).get::<Tenant>(),
        eval_item(rhs.as_deref(), &base, 0).get::<Tenant>()
    );
    assert_eq!(
        eval_node(lhs.as_deref(), &base).get::<Tenant>(),
        Some(&Tenant("middle".to_owned()))
    );
}

// ---------------------------------------------------------------------------
// LC-5: Canonical representation (no empty/1-entry ExtendMany, no all-None items)
// ---------------------------------------------------------------------------

#[test]
fn canonical_update_and_tree_representation() {
    // Empty ExtendMany + and_with -> ExtendOne (not 1-entry ExtendMany).
    let empty = LocalContextUpdate::ExtendMany(OrderedMap::new());
    assert!(matches!(
        empty.clone().and_with(Tenant("a".to_owned())),
        LocalContextUpdate::ExtendOne { .. }
    ));

    // compose(ExtendOne(A), ExtendMany(empty)) -> ExtendOne.
    let c1 = LocalContextUpdate::compose(
        LocalContextUpdate::extend(Tenant("a".to_owned())),
        empty.clone(),
    );
    assert!(matches!(c1, LocalContextUpdate::ExtendOne { .. }));

    // compose(ExtendMany(empty), ExtendOne(A)) -> ExtendOne.
    let c2 = LocalContextUpdate::compose(
        empty.clone(),
        LocalContextUpdate::extend(Tenant("a".to_owned())),
    );
    assert!(matches!(c2, LocalContextUpdate::ExtendOne { .. }));

    // compose(ExtendOne(A), ExtendMany({A: b})) -> ExtendOne.
    let mut single_map = OrderedMap::new();
    single_map.insert(
        std::any::TypeId::of::<Tenant>(),
        Arc::new(Tenant("b".to_owned())) as Arc<dyn std::any::Any + Send + Sync>,
    );
    let c3 = LocalContextUpdate::compose(
        LocalContextUpdate::extend(Tenant("a".to_owned())),
        LocalContextUpdate::ExtendMany(single_map),
    );
    assert!(matches!(c3, LocalContextUpdate::ExtendOne { .. }));

    // ResolvedValue::with_update(empty ExtendMany) must stay None (no heap Box).
    let rv = ResolvedValue::new(Value::Null).with_update(empty.clone());
    assert!(rv.local_updates.is_none());

    // LocalContextTree::list with only no-op Scoped(empty ExtendMany) must return None.
    let list_noop = LocalContextTree::list(vec![Some(LocalContextTree::scoped(empty)), None]);
    assert!(list_noop.is_none());

    // Wrapping a non-canonical List([None, None]) must drop all-None items.
    let wrapped_empty_list = LocalContextTree::wrap(
        LocalContextUpdate::extend(Tenant("a".to_owned())),
        Some(Box::new(LocalContextTree::List(Box::new([None, None])))),
    );
    assert!(matches!(
        wrapped_empty_list,
        LocalContextTree::Scoped { items: None, .. }
    ));
}

// ---------------------------------------------------------------------------
// Exhaustive algebraic & bimodule conformance tests (including 2D nested lists)
// ---------------------------------------------------------------------------

fn assert_canonical_update(u: &LocalContextUpdate) {
    if let LocalContextUpdate::ExtendMany(map) = u {
        assert!(
            map.len() >= 2,
            "non-canonical ExtendMany with {} entries",
            map.len()
        );
    }
}

fn assert_canonical_tree(tree: Option<&LocalContextTree>) {
    let Some(t) = tree else { return };
    match t {
        LocalContextTree::Scoped { update, items } => {
            assert_canonical_update(update);
            if let Some(its) = items {
                assert!(
                    its.iter().any(Option::is_some),
                    "Scoped::items must contain at least one Some"
                );
                for c in its.iter().flatten() {
                    assert_canonical_tree(Some(c));
                }
            }
        }
        LocalContextTree::List(its) => {
            assert!(
                its.iter().any(Option::is_some),
                "List must contain at least one Some"
            );
            for c in its.iter().flatten() {
                assert_canonical_tree(Some(c));
            }
        }
    }
}

fn snap(ctx: &LocalContext) -> (Option<&str>, Option<&str>, Option<&str>) {
    (
        ctx.get::<Tenant>().map(|t| t.0.as_str()),
        ctx.get::<Locale>().map(|l| l.0.as_str()),
        ctx.get::<ItemTag>().map(|x| x.0.as_str()),
    )
}

fn eval_cell(
    tree: Option<&LocalContextTree>,
    base: &LocalContext,
    row: usize,
    col: usize,
) -> LocalContext {
    let Some(root) = tree else {
        return base.clone();
    };
    let (root_ctx, rows) = root.split_for_value_ref(base);
    let Some(row_tree) = rows.and_then(|r| r.get(row)).and_then(Option::as_ref) else {
        return root_ctx;
    };
    let (row_ctx, cols) = row_tree.split_for_value_ref(&root_ctx);
    let Some(col_tree) = cols.and_then(|c| c.get(col)).and_then(Option::as_ref) else {
        return row_ctx;
    };
    col_tree.split_for_value_ref(&row_ctx).0
}

fn sample_updates() -> Vec<LocalContextUpdate> {
    let mut single_map = OrderedMap::new();
    single_map.insert(
        std::any::TypeId::of::<Tenant>(),
        Arc::new(Tenant("u-single".to_owned())) as Arc<dyn std::any::Any + Send + Sync>,
    );
    vec![
        LocalContextUpdate::ExtendMany(OrderedMap::new()),
        LocalContextUpdate::ExtendMany(single_map),
        LocalContextUpdate::extend(Tenant("u-t".to_owned())),
        LocalContextUpdate::extend(Locale("u-l".to_owned())),
        LocalContextUpdate::extend(Tenant("u-t2".to_owned())).and_with(Locale("u-l2".to_owned())),
        // `Arc<Tenant>` is keyed separately but also answers `get::<Tenant>()`,
        // so its order relative to a direct `Tenant` must survive composition.
        LocalContextUpdate::extend(Arc::new(Tenant("u-arc".to_owned()))),
        LocalContextUpdate::extend(Tenant("u-t3".to_owned()))
            .and_with(Arc::new(Tenant("u-arc3".to_owned()))),
        LocalContextUpdate::extend(Arc::new(Tenant("u-arc4".to_owned())))
            .and_with(Tenant("u-t4".to_owned())),
        LocalContextUpdate::clear(),
        LocalContextUpdate::replace(LocalContext::new().with(Locale("u-rep".to_owned()))),
    ]
}

#[test]
fn update_compose_is_associative_canonical_and_matches_sequential_apply() {
    let base = LocalContext::new()
        .with(Tenant("base-t".to_owned()))
        .with(Locale("base-l".to_owned()))
        .with(ItemTag("base-tag".to_owned()));
    let updates = sample_updates();

    for u1 in &updates {
        for u2 in &updates {
            let composed = LocalContextUpdate::compose(u1.clone(), u2.clone());
            assert_eq!(
                snap(&base.apply(composed.clone())),
                snap(&base.apply(u1.clone()).apply(u2.clone()))
            );
            if !u1.is_noop() || !u2.is_noop() {
                assert_canonical_update(&composed);
            }
            for u3 in &updates {
                let lhs = LocalContextUpdate::compose(
                    LocalContextUpdate::compose(u1.clone(), u2.clone()),
                    u3.clone(),
                );
                let rhs = LocalContextUpdate::compose(
                    u1.clone(),
                    LocalContextUpdate::compose(u2.clone(), u3.clone()),
                );
                assert_eq!(snap(&base.apply(lhs)), snap(&base.apply(rhs)));
            }
        }
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn tree_bimodule_laws_and_canonicality_hold_on_nested_lists() {
    let base = LocalContext::new()
        .with(Tenant("base-t".to_owned()))
        .with(Locale("base-l".to_owned()))
        .with(ItemTag("base-tag".to_owned()));

    // Build a 2D matrix tree with mixed ExtendOne, ExtendMany, Replace, and None cells.
    let row0 = LocalContextTree::list(vec![
        Some(LocalContextTree::scoped(
            LocalContextUpdate::extend(Tenant("c00-t".to_owned()))
                .and_with(ItemTag("c00-tag".to_owned())),
        )),
        Some(LocalContextTree::scoped(LocalContextUpdate::clear())),
    ]);
    let row1 = LocalContextTree::compose_outer(
        LocalContextUpdate::replace(LocalContext::new().with(Locale("r1-rep".to_owned()))),
        LocalContextTree::list(vec![
            Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                Tenant("c10-t".to_owned()),
            ))),
            None,
        ])
        .map(Box::new),
    )
    .map(|b| *b);
    let matrix = LocalContextTree::list(vec![row0, row1]).map(Box::new);

    let trees: Vec<Option<Box<LocalContextTree>>> = vec![
        None,
        Some(Box::new(LocalContextTree::scoped(
            LocalContextUpdate::extend(Tenant("obj-t".to_owned())),
        ))),
        LocalContextTree::list(vec![
            LocalContextTree::list(vec![
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    Arc::new(Tenant("a00-arc".to_owned())),
                ))),
                Some(LocalContextTree::scoped(
                    LocalContextUpdate::extend(Tenant("a01-t".to_owned()))
                        .and_with(ItemTag("a01-tag".to_owned())),
                )),
            ]),
            None,
        ])
        .map(Box::new),
        matrix,
    ];
    let updates = sample_updates();

    for t in &trees {
        for u1 in &updates {
            let outer_t = LocalContextTree::compose_outer(u1.clone(), t.clone());
            let after_t = LocalContextTree::apply_update(t.clone(), u1.clone());
            assert_canonical_tree(outer_t.as_deref());
            assert_canonical_tree(after_t.as_deref());

            // Semantic homomorphism at root and every 2D cell.
            let base_after_u1 = base.apply(u1.clone());
            assert_eq!(
                snap(&eval_node(outer_t.as_deref(), &base)),
                snap(&eval_node(t.as_deref(), &base_after_u1))
            );
            assert_eq!(
                snap(&eval_node(after_t.as_deref(), &base)),
                snap(&eval_node(t.as_deref(), &base).apply(u1.clone()))
            );
            for r in 0..2 {
                for c in 0..2 {
                    assert_eq!(
                        snap(&eval_cell(outer_t.as_deref(), &base, r, c)),
                        snap(&eval_cell(t.as_deref(), &base_after_u1, r, c))
                    );
                    assert_eq!(
                        snap(&eval_cell(after_t.as_deref(), &base, r, c)),
                        snap(&eval_cell(t.as_deref(), &base, r, c).apply(u1.clone()))
                    );
                }
            }

            // Bimodule associativity: (u1 . T) . u2 == u1 . (T . u2),
            // left action: u1 . (u2 . T) == compose(u1, u2) . T,
            // right action: (T . u1) . u2 == T . compose(u1, u2).
            for u2 in &updates {
                let bi_lhs = LocalContextTree::apply_update(outer_t.clone(), u2.clone());
                let bi_rhs = LocalContextTree::compose_outer(
                    u1.clone(),
                    LocalContextTree::apply_update(t.clone(), u2.clone()),
                );
                assert_canonical_tree(bi_lhs.as_deref());
                assert_canonical_tree(bi_rhs.as_deref());

                let left_lhs = LocalContextTree::compose_outer(
                    u1.clone(),
                    LocalContextTree::compose_outer(u2.clone(), t.clone()),
                );
                let left_rhs = LocalContextTree::compose_outer(
                    LocalContextUpdate::compose(u1.clone(), u2.clone()),
                    t.clone(),
                );
                assert_canonical_tree(left_lhs.as_deref());
                assert_canonical_tree(left_rhs.as_deref());

                let right_lhs = LocalContextTree::apply_update(after_t.clone(), u2.clone());
                let right_rhs = LocalContextTree::apply_update(
                    t.clone(),
                    LocalContextUpdate::compose(u1.clone(), u2.clone()),
                );
                assert_canonical_tree(right_lhs.as_deref());
                assert_canonical_tree(right_rhs.as_deref());

                for r in 0..2 {
                    for c in 0..2 {
                        assert_eq!(
                            snap(&eval_cell(bi_lhs.as_deref(), &base, r, c)),
                            snap(&eval_cell(bi_rhs.as_deref(), &base, r, c))
                        );
                        assert_eq!(
                            snap(&eval_cell(left_lhs.as_deref(), &base, r, c)),
                            snap(&eval_cell(left_rhs.as_deref(), &base, r, c))
                        );
                        assert_eq!(
                            snap(&eval_cell(right_lhs.as_deref(), &base, r, c)),
                            snap(&eval_cell(right_rhs.as_deref(), &base, r, c))
                        );
                    }
                }
            }
        }
    }
}
