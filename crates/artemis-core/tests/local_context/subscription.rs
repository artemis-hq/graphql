//! Integration tests for subscription event `LocalContext` routing
//! (`crates/artemis-core/src/subscription.rs` and `crates/artemis-core/src/executor.rs`),
//! model-checked by `crates/artemis-core/spec/SubscriptionEventLocal.tla`.

use std::any::Any;
use std::sync::{Arc, Mutex};

use artemis_core::subscription::{self, __private::SubscriptionPlanProbe, scoped_event_stream};
use artemis_core::{
    ExecuteAction, ExecuteContext, ExecutionRequest, FieldDef, FieldInstrumentationContext,
    FieldWrapContext, FieldWrapper, Instrumentation, InstrumentationPhases, LocalContext,
    LocalContextTree, LocalContextUpdate, NextExecute, NextField, ObjectType, ResolveFuture,
    ResolvedValue, SchemaBuilder, Value, subscribe,
};

use crate::{ItemTag, Tenant, block_on, empty_obj};

#[derive(Debug, Clone, PartialEq, Eq)]
struct Extra(String);

// ---------------------------------------------------------------------------
// Instrumentation helpers
// ---------------------------------------------------------------------------

struct RootFieldObserver {
    log: Arc<Mutex<Vec<String>>>,
    include_execute_phase: bool,
    wrap_root: bool,
}

impl FieldWrapper for RootFieldObserver {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        if ctx.resolve.parent_type.name == "Subscription" {
            let t = ctx
                .resolve
                .local_opt::<Tenant>()
                .map_or("-", |t| t.0.as_str());
            self.log.lock().unwrap().push(format!(
                "wrap:{}.{}:{t}",
                ctx.resolve.parent_type.name, ctx.resolve.field_def.name
            ));
        }
        next.resolve(ctx)
    }
}

impl Instrumentation for RootFieldObserver {
    fn phases(&self) -> InstrumentationPhases {
        let mut p = InstrumentationPhases::FIELD;
        if self.include_execute_phase {
            p = p.union(InstrumentationPhases::EXECUTE);
        }
        p
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        self.wrap_root.then_some(self)
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        ExecuteAction::Continue(ctx, next)
    }

    fn on_field_start(&self, ctx: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        if ctx.parent_type.name == "Subscription" {
            let t = ctx.local::<Tenant>().map_or("-", |t| t.0.as_str());
            self.log.lock().unwrap().push(format!(
                "start:{}.{}:{t}",
                ctx.parent_type.name, ctx.field_def.name
            ));
        }
        None
    }

    fn on_field_end(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
        _state: Option<Box<dyn Any + Send>>,
        _result: Result<&Value, &artemis_core::GraphQLError>,
    ) {
        if ctx.parent_type.name == "Subscription" {
            let t = ctx.local::<Tenant>().map_or("-", |t| t.0.as_str());
            self.log.lock().unwrap().push(format!(
                "end:{}.{}:{t}",
                ctx.parent_type.name, ctx.field_def.name
            ));
        }
    }
}

struct OuterScopeRootWrapper;

impl FieldWrapper for OuterScopeRootWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let is_root = ctx.resolve.parent_type.name == "Subscription";
        let fut = next.resolve(ctx);
        if is_root {
            fut.map(|res| {
                res.map(|rv| rv.wrap_update(LocalContextUpdate::extend(Tenant("wrapper".into()))))
            })
        } else {
            fut
        }
    }
}

impl Instrumentation for OuterScopeRootWrapper {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

struct FallbackOtherWrapper {
    /// `wraps_field` accepts only `Subscription.other`, so its sibling `items`
    /// takes the unwrapped default path of the same wrapped object.
    only_other: bool,
}

impl FieldWrapper for FallbackOtherWrapper {
    fn wraps_field(
        &self,
        _parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        !self.only_other || field_def.name == "other"
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let is_other =
            ctx.resolve.parent_type.name == "Subscription" && ctx.resolve.field_def.name == "other";
        let fut = next.resolve(ctx);
        if is_other {
            fut.map(|res| {
                res.map(|mut rv| {
                    if rv.value.is_null() {
                        rv.value = Value::List(vec![empty_obj()]);
                    }
                    rv
                })
            })
        } else {
            fut
        }
    }
}

impl Instrumentation for FallbackOtherWrapper {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn has_field_callbacks(&self) -> bool {
        false
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

// ---------------------------------------------------------------------------
// Phase 4 Reproduction #1: RootHookSeesEventNodeLocal
// (ScopedOnly vs ScopedList vs Clear+Items vs non-canonical Scoped([None, None]))
// ---------------------------------------------------------------------------

#[test]
#[allow(clippy::too_many_lines)]
fn root_field_hooks_and_wrapper_see_event_node_local_for_scoped_list() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ok: Boolean! }
            type Subscription {
                items: [Item!]!
            }
            type Item {
                detail: String!
            }
            ",
        )
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .sync_subscription("Subscription", "items", |_| {
            let two_items = || Value::List(vec![empty_obj(), empty_obj()]);
            let item0_tree = || {
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("i0".into()),
                )))
            };
            let events = vec![
                // Event 1: ScopedOnly (Extend)
                Ok(ResolvedValue::new(two_items()).with_local(Tenant("ev1".into()))),
                // Event 2: ScopedList (Extend + per-item local on item 0)
                Ok(ResolvedValue::with_local_updates(
                    two_items(),
                    Some(Box::new(LocalContextTree::Scoped {
                        update: LocalContextUpdate::extend(Tenant("ev2".into())),
                        items: Some(Box::new([item0_tree(), None])),
                    })),
                )),
                // Event 3: ScopedList (Clear + per-item local on item 0)
                Ok(ResolvedValue::with_local_updates(
                    two_items(),
                    Some(Box::new(LocalContextTree::Scoped {
                        update: LocalContextUpdate::clear(),
                        items: Some(Box::new([item0_tree(), None])),
                    })),
                )),
                // Event 4: non-canonical Scoped with all-None items
                Ok(ResolvedValue::with_local_updates(
                    two_items(),
                    Some(Box::new(LocalContextTree::Scoped {
                        update: LocalContextUpdate::extend(Tenant("ev4".into())),
                        items: Some(Box::new([None, None])),
                    })),
                )),
            ];
            Ok(scoped_event_stream(subscription::iter(events)))
        })
        .sync_resolver("Item", "detail", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{t}|{tag}")))
        })
        .build()
        .expect("schema");

    // Check across execute_event_direct vs execute_event_with_hooks, and with/without FieldWrapper.
    for (include_execute_phase, wrap_root) in
        [(false, false), (true, false), (false, true), (true, true)]
    {
        let log = Arc::new(Mutex::new(Vec::new()));
        let inst = Arc::new(RootFieldObserver {
            log: Arc::clone(&log),
            include_execute_phase,
            wrap_root,
        });

        let out: Vec<String> = block_on(async {
            let mut sub = subscribe(
                &schema,
                ExecutionRequest::new("subscription { items { detail } }")
                    .local(Tenant("req".into()))
                    .instrumentation(inst),
            )
            .await
            .expect("subscribe");
            let mut responses = Vec::new();
            while let Some(resp) = sub.next().await {
                assert!(resp.errors.is_empty(), "{:?}", resp.errors);
                responses.push(resp.data.unwrap().to_json_string());
            }
            responses
        });

        assert_eq!(
            out,
            vec![
                r#"{"items":[{"detail":"ev1|-"},{"detail":"ev1|-"}]}"#,
                r#"{"items":[{"detail":"ev2|i0"},{"detail":"ev2|-"}]}"#,
                r#"{"items":[{"detail":"-|i0"},{"detail":"-|-"}]}"#,
                r#"{"items":[{"detail":"ev4|-"},{"detail":"ev4|-"}]}"#,
            ],
            "child item values (execute_hooks={include_execute_phase}, wrap_root={wrap_root})"
        );

        let entries = log.lock().unwrap().clone();
        let expected = if wrap_root {
            vec![
                "start:Subscription.items:ev1",
                "wrap:Subscription.items:ev1",
                "end:Subscription.items:ev1",
                "start:Subscription.items:ev2",
                "wrap:Subscription.items:ev2",
                "end:Subscription.items:ev2",
                "start:Subscription.items:-",
                "wrap:Subscription.items:-",
                "end:Subscription.items:-",
                "start:Subscription.items:ev4",
                "wrap:Subscription.items:ev4",
                "end:Subscription.items:ev4",
            ]
        } else {
            vec![
                "start:Subscription.items:ev1",
                "end:Subscription.items:ev1",
                "start:Subscription.items:ev2",
                "end:Subscription.items:ev2",
                "start:Subscription.items:-",
                "end:Subscription.items:-",
                "start:Subscription.items:ev4",
                "end:Subscription.items:ev4",
            ]
        };
        assert_eq!(
            entries, expected,
            "root hook/wrapper local_context (execute_hooks={include_execute_phase}, wrap_root={wrap_root})"
        );
    }
}

// ---------------------------------------------------------------------------
// Phase 4 Reproduction #2: RootWrapperOuterScopeConsistent
// (`rv.wrap_local(W)` must produce consistent shadowing for ScopedOnly and ScopedList)
// ---------------------------------------------------------------------------

#[test]
fn root_field_wrapper_outer_scope_is_consistent_between_scoped_only_and_scoped_list() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ok: Boolean! }
            type Subscription {
                items: [Item!]!
            }
            type Item {
                detail: String!
            }
            ",
        )
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .sync_subscription("Subscription", "items", |_| {
            let two_items = || Value::List(vec![empty_obj(), empty_obj()]);
            let item0_tree = Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                ItemTag("i0".into()),
            )));
            let events = vec![
                // Event 1: ScopedOnly with Tenant("ev")
                Ok(ResolvedValue::new(two_items()).with_local(Tenant("ev".into()))),
                // Event 2: ScopedList with Tenant("ev") + item0 ItemTag("i0")
                Ok(ResolvedValue::with_local_updates(
                    two_items(),
                    Some(Box::new(LocalContextTree::Scoped {
                        update: LocalContextUpdate::extend(Tenant("ev".into())),
                        items: Some(Box::new([item0_tree, None])),
                    })),
                )),
            ];
            Ok(scoped_event_stream(subscription::iter(events)))
        })
        .sync_resolver("Item", "detail", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{t}|{tag}")))
        })
        .build()
        .expect("schema");

    let out: Vec<String> = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new("subscription { items { detail } }")
                .local(Tenant("req".into()))
                .instrumentation(Arc::new(OuterScopeRootWrapper)),
        )
        .await
        .expect("subscribe");
        let mut responses = Vec::new();
        while let Some(resp) = sub.next().await {
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);
            responses.push(resp.data.unwrap().to_json_string());
        }
        responses
    });

    assert_eq!(
        out,
        vec![
            r#"{"items":[{"detail":"wrapper|-"},{"detail":"wrapper|-"}]}"#,
            r#"{"items":[{"detail":"wrapper|i0"},{"detail":"wrapper|-"}]}"#,
        ]
    );
}

// ---------------------------------------------------------------------------
// Phase 4 Reproduction #3: CustomResolverNoRootFieldLocal + NoForeignRootFieldLeak
// (HybridCustomAndDefault & execute_field_step with event_is_value == false)
// ---------------------------------------------------------------------------

#[test]
fn custom_root_resolver_does_not_leak_event_item_locals_to_sibling_default_field() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ok: Boolean! }
            type Subscription {
                mapped: [Item!]!
                other: [Item!]!
            }
            type Item {
                detail: String!
            }
            ",
        )
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .sync_subscription("Subscription", "mapped", |_| {
            let payload = Value::object([("other", Value::List(vec![empty_obj()]))]);
            let tree = LocalContextTree::List(Box::new([Some(LocalContextTree::scoped(
                LocalContextUpdate::extend(ItemTag("leaked".into())),
            ))]));
            Ok(scoped_event_stream(subscription::iter([Ok(
                ResolvedValue::with_local_updates(payload, Some(Box::new(tree))),
            )])))
        })
        .sync_resolver("Subscription", "mapped", |_| {
            Ok(Value::List(vec![empty_obj()]))
        })
        .sync_resolver("Item", "detail", |ctx| {
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(tag))
        })
        .build()
        .expect("schema");

    // 1. Uninstrumented: hits `HybridCustomAndDefault` in executor.rs.
    let resp_hybrid = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new("subscription { mapped { detail } other { detail } }")
                .validate(false),
        )
        .await
        .expect("subscribe");
        sub.next().await.expect("event")
    });
    assert!(resp_hybrid.errors.is_empty(), "{:?}", resp_hybrid.errors);
    assert_eq!(
        resp_hybrid.data.unwrap().to_json_string(),
        r#"{"mapped":[{"detail":"-"}],"other":[{"detail":"-"}]}"#,
        "HybridCustomAndDefault must not leak mapped's event item locals into sibling `other`"
    );

    // 2. With field callback instrumentation: hits `execute_field_step` (`BorrowedOnly` / hooks).
    let log = Arc::new(Mutex::new(Vec::new()));
    let inst = Arc::new(RootFieldObserver {
        log,
        include_execute_phase: false,
        wrap_root: false,
    });
    let resp_step = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new("subscription { mapped { detail } other { detail } }")
                .validate(false)
                .instrumentation(inst),
        )
        .await
        .expect("subscribe");
        sub.next().await.expect("event")
    });
    assert!(resp_step.errors.is_empty(), "{:?}", resp_step.errors);
    assert_eq!(
        resp_step.data.unwrap().to_json_string(),
        r#"{"mapped":[{"detail":"-"}],"other":[{"detail":"-"}]}"#,
        "execute_field_step must not leak mapped's event item locals into sibling `other`"
    );
}

// ---------------------------------------------------------------------------
// Phase 4 Reproduction #4: NoForeignRootFieldLeak on WrappedFieldBase
// (event_is_value == true, sibling default field `other` with FieldWrapper)
// ---------------------------------------------------------------------------

#[test]
fn direct_root_field_does_not_leak_item_locals_to_wrapped_sibling_default_field() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ok: Boolean! }
            type Subscription {
                items: [Item!]!
                other: [Item!]!
            }
            type Item {
                detail: String!
            }
            ",
        )
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .sync_subscription("Subscription", "items", |_| {
            let tree = LocalContextTree::List(Box::new([Some(LocalContextTree::scoped(
                LocalContextUpdate::extend(ItemTag("only-for-items".into())),
            ))]));
            Ok(scoped_event_stream(subscription::iter([Ok(
                ResolvedValue::with_local_updates(
                    Value::List(vec![empty_obj()]),
                    Some(Box::new(tree)),
                ),
            )])))
        })
        .sync_resolver("Item", "detail", |ctx| {
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(tag))
        })
        .build()
        .expect("schema");

    for only_other in [false, true] {
        let resp = block_on(async {
            let mut sub = subscribe(
                &schema,
                ExecutionRequest::new("subscription { items { detail } other { detail } }")
                    .validate(false)
                    .instrumentation(Arc::new(FallbackOtherWrapper { only_other })),
            )
            .await
            .expect("subscribe");
            sub.next().await.expect("event")
        });
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            resp.data.unwrap().to_json_string(),
            r#"{"items":[{"detail":"only-for-items"}],"other":[{"detail":"-"}]}"#,
            "only_other={only_other}: `items` keeps its item locals (wrapped or not) \
             and never leaks them into sibling `other`"
        );
    }
}

// ---------------------------------------------------------------------------
// Compiled vs Dynamic equivalence & cross-event isolation
// ---------------------------------------------------------------------------

#[test]
fn compiled_and_dynamic_runners_are_equivalent_across_event_tree_shapes() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ok: Boolean! }
            type Subscription {
                items: [Item!]!
            }
            type Item {
                id: Int!
            }
            ",
        )
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .sync_subscription("Subscription", "items", |_| {
            let mk = |a: i64, b: i64| {
                Value::List(vec![
                    Value::object([("id", Value::Int(a))]),
                    Value::object([("id", Value::Int(b))]),
                ])
            };
            let item0 = || {
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("i0".into()),
                )))
            };
            let events = vec![
                Ok(ResolvedValue::new(mk(1, 2))),
                Ok(ResolvedValue::new(mk(3, 4)).with_local(Tenant("ev".into()))),
                Ok(ResolvedValue::with_local_updates(
                    mk(5, 6),
                    Some(Box::new(LocalContextTree::List(Box::new([item0(), None])))),
                )),
                Ok(ResolvedValue::with_local_updates(
                    mk(7, 8),
                    Some(Box::new(LocalContextTree::Scoped {
                        update: LocalContextUpdate::clear(),
                        items: Some(Box::new([item0(), None])),
                    })),
                )),
            ];
            Ok(scoped_event_stream(subscription::iter(events)))
        })
        .build()
        .expect("schema");

    let run = |force_dynamic: bool| {
        let probe = Arc::new(if force_dynamic {
            SubscriptionPlanProbe::force_dynamic()
        } else {
            SubscriptionPlanProbe::observe()
        });
        let mut req =
            ExecutionRequest::new("subscription { items { id } }").local(Tenant("req".into()));
        req.data.insert_arc(Arc::clone(&probe));
        let out: Vec<String> = block_on(async {
            let mut sub = subscribe(&schema, req).await.expect("subscribe");
            let mut responses = Vec::new();
            while let Some(resp) = sub.next().await {
                assert!(resp.errors.is_empty(), "{:?}", resp.errors);
                responses.push(resp.data.unwrap().to_json_string());
            }
            responses
        });
        (probe.compiled(), out)
    };

    let (compiled_flag, compiled_out) = run(false);
    let (dynamic_flag, dynamic_out) = run(true);
    assert_eq!(compiled_flag, Some(true), "should use CompiledSubPlan");
    assert_eq!(dynamic_flag, Some(false), "should force Dynamic executor");
    assert_eq!(compiled_out, dynamic_out);
}

#[test]
fn multi_event_routing_has_no_cross_event_leakage_across_all_shapes() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ok: Boolean! }
            type Subscription {
                items: [Item!]!
            }
            type Item {
                detail: String!
            }
            ",
        )
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .sync_subscription("Subscription", "items", |_| {
            let two_items = || Value::List(vec![empty_obj(), empty_obj()]);
            let events = vec![
                // Event 1: ScopedList with Replace + per-item local
                Ok(ResolvedValue::with_local_updates(
                    two_items(),
                    Some(Box::new(LocalContextTree::Scoped {
                        update: LocalContextUpdate::replace(
                            LocalContext::new().with(Extra("e1".into())),
                        ),
                        items: Some(Box::new([
                            Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                                ItemTag("e1-i0".into()),
                            ))),
                            None,
                        ])),
                    })),
                )),
                // Event 2: plain None (must see pristine subscription Tenant("req") only!)
                Ok(ResolvedValue::new(two_items())),
                // Event 3: ListOnly
                Ok(ResolvedValue::with_local_updates(
                    two_items(),
                    Some(Box::new(LocalContextTree::List(Box::new([
                        None,
                        Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                            ItemTag("e3-i1".into()),
                        ))),
                    ])))),
                )),
                // Event 4: plain None again
                Ok(ResolvedValue::new(two_items())),
            ];
            Ok(scoped_event_stream(subscription::iter(events)))
        })
        .sync_resolver("Item", "detail", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            let ex = ctx.local_opt::<Extra>().map_or("-", |e| e.0.as_str());
            Ok(Value::from(format!("{t}|{tag}|{ex}")))
        })
        .build()
        .expect("schema");

    let out: Vec<String> = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new("subscription { items { detail } }").local(Tenant("req".into())),
        )
        .await
        .expect("subscribe");
        let mut responses = Vec::new();
        while let Some(resp) = sub.next().await {
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);
            responses.push(resp.data.unwrap().to_json_string());
        }
        responses
    });

    assert_eq!(
        out,
        vec![
            r#"{"items":[{"detail":"-|e1-i0|e1"},{"detail":"-|-|e1"}]}"#,
            r#"{"items":[{"detail":"req|-|-"},{"detail":"req|-|-"}]}"#,
            r#"{"items":[{"detail":"req|-|-"},{"detail":"req|e3-i1|-"}]}"#,
            r#"{"items":[{"detail":"req|-|-"},{"detail":"req|-|-"}]}"#,
        ]
    );
}

// ---------------------------------------------------------------------------
// Additional edge-case coverage: aliases, depth-2 same-name field, all 4
// executor paths (AllDefaultWithTypename, FieldStep with args, Wrapped
// ApplyOnTop/Clear), nested lists, and abstract union/interface lists.
// ---------------------------------------------------------------------------

#[test]
fn aliased_root_and_same_name_depth2_field_route_correctly() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ok: Boolean! }
            type Subscription {
                items(limit: Int): [Item!]!
            }
            type Item {
                detail: String!
                items: [SubItem!]!
            }
            type SubItem {
                tag: String!
            }
            ",
        )
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .sync_subscription("Subscription", "items", |_| {
            let item0 = Value::object([("items", Value::List(vec![empty_obj(), empty_obj()]))]);
            let item1 = Value::object([("items", Value::List(vec![empty_obj(), empty_obj()]))]);
            let tree = LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(Tenant("ev".into())),
                items: Some(Box::new([
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("root-i0".into()),
                    ))),
                    None,
                ])),
            };
            Ok(scoped_event_stream(subscription::iter([Ok(
                ResolvedValue::with_local_updates(
                    Value::List(vec![item0, item1]),
                    Some(Box::new(tree)),
                ),
            )])))
        })
        .sync_resolver("Item", "detail", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{t}|{tag}")))
        })
        .sync_resolver("SubItem", "tag", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{t}|{tag}")))
        })
        .build()
        .expect("schema");

    // 1. Aliased root field + argument on root field (forces `execute_field_step`,
    //    NOT `AllDefault`) + depth-2 field also named `items`.
    //    Item 1's `items[0]` MUST NOT pick up `root-i0` from `root_field_local`!
    let resp = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new(
                "subscription { myItems: items(limit: 2) { detail items { tag } } }",
            )
            .local(Tenant("req".into())),
        )
        .await
        .expect("subscribe");
        sub.next().await.expect("event")
    });
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"myItems":[{"detail":"ev|root-i0","items":[{"tag":"ev|root-i0"},{"tag":"ev|root-i0"}]},{"detail":"ev|-","items":[{"tag":"ev|-"},{"tag":"ev|-"}]}]}"#
    );

    // 2. AllDefaultWithTypename (`validate(false)` with `__typename` at root).
    let resp_tn = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new("subscription { items { detail items { tag } } __typename }")
                .validate(false)
                .local(Tenant("req".into())),
        )
        .await
        .expect("subscribe");
        sub.next().await.expect("event")
    });
    assert!(resp_tn.errors.is_empty(), "{:?}", resp_tn.errors);
    assert_eq!(
        resp_tn.data.unwrap().to_json_string(),
        r#"{"items":[{"detail":"ev|root-i0","items":[{"tag":"ev|root-i0"},{"tag":"ev|root-i0"}]},{"detail":"ev|-","items":[{"tag":"ev|-"},{"tag":"ev|-"}]}],"__typename":"Subscription"}"#
    );
}

struct ApplyOnTopOrClearWrapper {
    clear: bool,
}

impl FieldWrapper for ApplyOnTopOrClearWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let is_root = ctx.resolve.parent_type.name == "Subscription";
        let clear = self.clear;
        let fut = next.resolve(ctx);
        if is_root {
            fut.map(move |res| {
                res.map(|rv| {
                    if clear {
                        rv.clear_local()
                    } else {
                        rv.with_local(Tenant("wrapper-top".into()))
                    }
                })
            })
        } else {
            fut
        }
    }
}

impl Instrumentation for ApplyOnTopOrClearWrapper {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

#[test]
fn root_field_wrapper_apply_on_top_and_clear_match_across_shapes() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ok: Boolean! }
            type Subscription {
                items: [Item!]!
            }
            type Item {
                detail: String!
            }
            ",
        )
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .sync_subscription("Subscription", "items", |_| {
            let two_items = || Value::List(vec![empty_obj(), empty_obj()]);
            let item0 = Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                ItemTag("i0".into()),
            )));
            let events = vec![
                Ok(ResolvedValue::new(two_items()).with_local(Tenant("ev".into()))),
                Ok(ResolvedValue::with_local_updates(
                    two_items(),
                    Some(Box::new(LocalContextTree::Scoped {
                        update: LocalContextUpdate::extend(Tenant("ev".into())),
                        items: Some(Box::new([item0, None])),
                    })),
                )),
            ];
            Ok(scoped_event_stream(subscription::iter(events)))
        })
        .sync_resolver("Item", "detail", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{t}|{tag}")))
        })
        .build()
        .expect("schema");

    // ApplyOnTop: wrapper overrides Tenant while preserving per-item ItemTag.
    let top_out: Vec<String> = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new("subscription { items { detail } }")
                .local(Tenant("req".into()))
                .instrumentation(Arc::new(ApplyOnTopOrClearWrapper { clear: false })),
        )
        .await
        .expect("subscribe");
        let mut responses = Vec::new();
        while let Some(resp) = sub.next().await {
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);
            responses.push(resp.data.unwrap().to_json_string());
        }
        responses
    });
    assert_eq!(
        top_out,
        vec![
            r#"{"items":[{"detail":"wrapper-top|-"},{"detail":"wrapper-top|-"}]}"#,
            r#"{"items":[{"detail":"wrapper-top|i0"},{"detail":"wrapper-top|-"}]}"#,
        ]
    );

    // Clear: wrapper clears BOTH node Tenant AND per-item ItemTag.
    let clear_out: Vec<String> = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new("subscription { items { detail } }")
                .local(Tenant("req".into()))
                .instrumentation(Arc::new(ApplyOnTopOrClearWrapper { clear: true })),
        )
        .await
        .expect("subscribe");
        let mut responses = Vec::new();
        while let Some(resp) = sub.next().await {
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);
            responses.push(resp.data.unwrap().to_json_string());
        }
        responses
    });
    assert_eq!(
        clear_out,
        vec![
            r#"{"items":[{"detail":"-|-"},{"detail":"-|-"}]}"#,
            r#"{"items":[{"detail":"-|-"},{"detail":"-|-"}]}"#,
        ]
    );
}

#[test]
fn nested_list_and_abstract_list_subscriptions_route_scoped_list_locals() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ok: Boolean! }
            interface Node {
                detail: String!
            }
            type Alpha implements Node {
                detail: String!
            }
            type Subscription {
                matrix: [[Alpha!]!]!
                nodes: [Node!]!
            }
            ",
        )
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .sync_subscription("Subscription", "matrix", |_| {
            let val = Value::List(vec![Value::List(vec![empty_obj(), empty_obj()])]);
            let inner = LocalContextTree::List(Box::new([
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("cell-0-0".into()),
                ))),
                None,
            ]));
            let tree = LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(Tenant("mat".into())),
                items: Some(Box::new([Some(inner)])),
            };
            Ok(scoped_event_stream(subscription::iter([Ok(
                ResolvedValue::with_local_updates(val, Some(Box::new(tree))),
            )])))
        })
        .sync_subscription("Subscription", "nodes", |_| {
            let val = Value::List(vec![
                Value::object([("__typename", Value::from("Alpha"))]),
                Value::object([("__typename", Value::from("Alpha"))]),
            ]);
            let tree = LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(Tenant("abs".into())),
                items: Some(Box::new([
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("node-0".into()),
                    ))),
                    None,
                ])),
            };
            Ok(scoped_event_stream(subscription::iter([Ok(
                ResolvedValue::with_local_updates(val, Some(Box::new(tree))),
            )])))
        })
        .sync_resolver("Alpha", "detail", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{t}|{tag}")))
        })
        .build()
        .expect("schema");

    let mat_resp = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new("subscription { matrix { detail } }").local(Tenant("req".into())),
        )
        .await
        .expect("subscribe");
        sub.next().await.expect("event")
    });
    assert!(mat_resp.errors.is_empty(), "{:?}", mat_resp.errors);
    assert_eq!(
        mat_resp.data.unwrap().to_json_string(),
        r#"{"matrix":[[{"detail":"mat|cell-0-0"},{"detail":"mat|-"}]]}"#
    );

    let abs_resp = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new("subscription { nodes { detail } }").local(Tenant("req".into())),
        )
        .await
        .expect("subscribe");
        sub.next().await.expect("event")
    });
    assert!(abs_resp.errors.is_empty(), "{:?}", abs_resp.errors);
    assert_eq!(
        abs_resp.data.unwrap().to_json_string(),
        r#"{"nodes":[{"detail":"abs|node-0"},{"detail":"abs|-"}]}"#
    );
}
