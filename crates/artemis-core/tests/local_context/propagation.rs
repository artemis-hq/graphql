//! Integration tests for subtree-scoped [`LocalContext`] across core
//! execution: root request local context, layered inheritance, shadowing,
//! sibling isolation (sync and async), replace/clear, default property fields,
//! lists (concrete, abstract interface/union, nested), `@defer`, `@stream`,
//! subscriptions, instrumentation, and field wrappers.

use std::any::Any;
use std::sync::{Arc, Mutex};

use artemis_core::incremental::{ListStreamResolver, scoped_item_stream};
use artemis_core::subscription::{self, scoped_event_stream};
use artemis_core::{
    ExecutionRequest, FieldError, FieldInstrumentationContext, FieldWrapContext, FieldWrapper,
    Instrumentation, LocalContext, LocalContextTree, LocalContextUpdate, NextField, RequestContext,
    ResolveContext, ResolveFuture, ResolvedValue, SchemaBuilder, Value, execute,
    execute_incremental, subscribe,
};

use crate::{ItemTag, Locale, Tenant, block_on, empty_obj};

#[test]
fn root_request_local_context_propagates_to_tree() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                root: String!
                branch: Branch!
            }
            type Branch {
                leaf: String!
            }
            ",
        )
        .sync_resolver("Query", "root", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("none", |t| t.0.as_str());
            Ok(Value::from(format!("root:{t}")))
        })
        .sync_resolver("Query", "branch", |_| Ok(empty_obj()))
        .sync_resolver("Branch", "leaf", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("none", |t| t.0.as_str());
            let l = ctx.local_opt::<Locale>().map_or("none", |l| l.0.as_str());
            Ok(Value::from(format!("leaf:{t}:{l}")))
        })
        .build()
        .expect("schema");

    let req = ExecutionRequest::new("{ root branch { leaf } }")
        .local(Tenant("acme".into()))
        .local(Locale("en-US".into()));
    let resp = block_on(execute(&schema, req));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"root":"root:acme","branch":{"leaf":"leaf:acme:en-US"}}"#
    );
}

#[test]
fn layered_inheritance_shadowing_and_concurrent_sibling_isolation() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                org(id: ID!): Org!
            }
            type Org {
                a: Child!
                b: Child!
                c: Child!
                direct: String!
            }
            type Child {
                info: String!
                grand: Grand!
            }
            type Grand {
                summary: String!
            }
            ",
        )
        .async_scoped_resolver("Query", "org", |ctx| {
            let id = ctx
                .arg_value("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            async move {
                tokio::task::yield_now().await;
                Ok(ResolvedValue::new(empty_obj()).with_local(Tenant(id)))
            }
        })
        .async_scoped_resolver("Org", "a", |_| async move {
            tokio::task::yield_now().await;
            // Layer Locale on top of inherited Tenant.
            Ok(ResolvedValue::new(empty_obj()).with_local(Locale("fr".into())))
        })
        .async_scoped_resolver("Org", "b", |_| async move {
            tokio::task::yield_now().await;
            // Shadow Tenant for subtree `b` only.
            Ok(ResolvedValue::new(empty_obj()).with_local(Tenant("shadowed".into())))
        })
        .async_resolver("Org", "c", |_| async move {
            tokio::task::yield_now().await;
            // Unmodified subtree.
            Ok(empty_obj())
        })
        .sync_resolver("Org", "direct", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let l = ctx.local_opt::<Locale>().map_or("-", |l| l.0.as_str());
            Ok(Value::from(format!("{t}/{l}")))
        })
        .async_resolver("Child", "info", |ctx| {
            let t = ctx
                .local_opt::<Tenant>()
                .map_or_else(|| "-".to_owned(), |t| t.0.clone());
            let l = ctx
                .local_opt::<Locale>()
                .map_or_else(|| "-".to_owned(), |l| l.0.clone());
            async move {
                tokio::task::yield_now().await;
                Ok(Value::from(format!("{t}/{l}")))
            }
        })
        .sync_resolver("Child", "grand", |_| Ok(empty_obj()))
        .sync_resolver("Grand", "summary", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let l = ctx.local_opt::<Locale>().map_or("-", |l| l.0.as_str());
            Ok(Value::from(format!("{t}/{l}")))
        })
        .build()
        .expect("schema");

    let query = r#"
        {
            eu: org(id: "eu") {
                direct
                a { info grand { summary } }
                b { info grand { summary } }
                c { info grand { summary } }
            }
            us: org(id: "us") {
                direct
                a { info }
                b { info }
                c { info }
            }
        }
    "#;
    let resp = block_on(execute(&schema, ExecutionRequest::new(query)));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        concat!(
            r#"{"eu":{"direct":"eu/-","#,
            r#""a":{"info":"eu/fr","grand":{"summary":"eu/fr"}},"#,
            r#""b":{"info":"shadowed/-","grand":{"summary":"shadowed/-"}},"#,
            r#""c":{"info":"eu/-","grand":{"summary":"eu/-"}}},"#,
            r#""us":{"direct":"us/-","a":{"info":"us/fr"},"b":{"info":"shadowed/-"},"c":{"info":"us/-"}}}"#
        )
    );
}

#[test]
fn replace_and_clear_local_context() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                parent: Node!
            }
            type Node {
                replaced: Node!
                cleared: Node!
                kept: Node!
                read: String!
            }
            ",
        )
        .sync_scoped_resolver("Query", "parent", |_| {
            let update =
                LocalContextUpdate::extend(Tenant("root".into())).and_with(Locale("en".into()));
            Ok(ResolvedValue::new(empty_obj()).with_update(update))
        })
        .sync_scoped_resolver("Node", "replaced", |_| {
            let fresh = LocalContext::new().with(Locale("ja".into()));
            Ok(ResolvedValue::new(empty_obj()).replace_local(fresh))
        })
        .sync_scoped_resolver("Node", "cleared", |_| {
            Ok(ResolvedValue::new(empty_obj()).clear_local())
        })
        .sync_resolver("Node", "kept", |_| Ok(empty_obj()))
        .sync_resolver("Node", "read", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let l = ctx.local_opt::<Locale>().map_or("-", |l| l.0.as_str());
            Ok(Value::from(format!("{t}:{l}")))
        })
        .build()
        .expect("schema");

    let resp = block_on(execute(
        &schema,
        ExecutionRequest::new(
            "{ parent { read replaced { read } cleared { read } kept { read } } }",
        ),
    ));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"parent":{"read":"root:en","replaced":{"read":"-:ja"},"cleared":{"read":"-:-"},"kept":{"read":"root:en"}}}"#
    );
}

#[test]
fn default_property_fields_preserve_local_context() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                org: Org!
            }
            type Org {
                name: String!
                billing: Billing!
            }
            type Billing {
                invoice: Invoice!
            }
            type Invoice {
                cents: Int!
                formatted: String!
            }
            ",
        )
        .sync_scoped_resolver("Query", "org", |_| {
            let org = Value::object([
                ("name", Value::from("Acme")),
                (
                    "billing",
                    Value::object([("invoice", Value::object([("cents", Value::Int(4250))]))]),
                ),
            ]);
            Ok(ResolvedValue::new(org).with_local(Locale("EUR".into())))
        })
        .sync_resolver("Invoice", "formatted", |ctx| {
            let cents = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("cents"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let cur = ctx.local_opt::<Locale>().map_or("?", |l| l.0.as_str());
            Ok(Value::from(format!(
                "{}.{:02} {cur}",
                cents / 100,
                cents % 100
            )))
        })
        .build()
        .expect("schema");

    let resp = block_on(execute(
        &schema,
        ExecutionRequest::new("{ org { name billing { invoice { cents formatted } } } }"),
    ));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"org":{"name":"Acme","billing":{"invoice":{"cents":4250,"formatted":"42.50 EUR"}}}}"#
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn list_and_per_item_local_context_concrete_abstract_and_nested() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                items: [Item!]!
                nodes: [Node!]!
                matrix: [[Item!]!]!
            }
            interface Node {
                label: String!
            }
            type Item implements Node {
                id: ID!
                label: String!
            }
            ",
        )
        .sync_scoped_resolver("Query", "items", |_| {
            let vals = Value::List(vec![
                Value::object([("id", Value::from("1"))]),
                Value::object([("id", Value::from("2"))]),
            ]);
            // Combine list-level Tenant with per-item ItemTag.
            let tree = LocalContextTree::wrap(
                LocalContextUpdate::extend(Tenant("list-tenant".into())),
                LocalContextTree::list(vec![
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("first".into()),
                    ))),
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("second".into()),
                    ))),
                ])
                .map(Box::new),
            );
            Ok(ResolvedValue::with_local_updates(
                vals,
                Some(Box::new(tree)),
            ))
        })
        .sync_scoped_resolver("Query", "nodes", |_| {
            let vals = Value::List(vec![
                Value::object([
                    ("__typename", Value::from("Item")),
                    ("id", Value::from("a")),
                ]),
                Value::object([
                    ("__typename", Value::from("Item")),
                    ("id", Value::from("b")),
                ]),
            ]);
            let tree = LocalContextTree::list(vec![
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("abs-a".into()),
                ))),
                Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                    ItemTag("abs-b".into()),
                ))),
            ])
            .unwrap();
            Ok(ResolvedValue::with_local_updates(
                vals,
                Some(Box::new(tree)),
            ))
        })
        .sync_scoped_resolver("Query", "matrix", |_| {
            let vals = Value::List(vec![
                Value::List(vec![Value::object([("id", Value::from("0-0"))])]),
                Value::List(vec![Value::object([("id", Value::from("1-0"))])]),
            ]);
            let row0 = LocalContextTree::list(vec![Some(LocalContextTree::scoped(
                LocalContextUpdate::extend(ItemTag("cell-0-0".into())),
            ))]);
            let row1 = LocalContextTree::list(vec![Some(LocalContextTree::scoped(
                LocalContextUpdate::extend(ItemTag("cell-1-0".into())),
            ))]);
            let tree = LocalContextTree::list(vec![row0, row1]).unwrap();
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
                .and_then(Value::as_str)
                .unwrap_or("");
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{id}:{t}:{tag}")))
        })
        .build()
        .expect("schema");

    let resp = block_on(execute(
        &schema,
        ExecutionRequest::new("{ items { label } nodes { label } matrix { label } }"),
    ));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        concat!(
            r#"{"items":[{"label":"1:list-tenant:first"},{"label":"2:list-tenant:second"}],"#,
            r#""nodes":[{"label":"a:-:abs-a"},{"label":"b:-:abs-b"}],"#,
            r#""matrix":[[{"label":"0-0:-:cell-0-0"}],[{"label":"1-0:-:cell-1-0"}]]}"#
        )
    );
}

#[test]
fn defer_inherits_ancestor_local_context() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                org: Org!
            }
            type Org {
                name: String!
                slowSecret: String!
                nested: Nested!
            }
            type Nested {
                tag: String!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_scoped_resolver("Query", "org", |_| {
            let v = Value::object([("name", Value::from("Acme")), ("nested", empty_obj())]);
            Ok(ResolvedValue::new(v).with_local(Tenant("acme-defer".into())))
        })
        .async_resolver("Org", "slowSecret", |ctx| {
            let t = ctx
                .local_opt::<Tenant>()
                .map_or_else(|| "-".to_owned(), |t| t.0.clone());
            async move {
                tokio::task::yield_now().await;
                Ok(Value::from(format!("secret:{t}")))
            }
        })
        .sync_resolver("Nested", "tag", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            Ok(Value::from(format!("nested:{t}")))
        })
        .build()
        .expect("schema");

    let query = r"
        {
            org {
                name
                ... @defer {
                    slowSecret
                    nested { tag }
                }
            }
        }
    ";
    let payloads: Vec<String> = block_on(async {
        let mut stream = execute_incremental(&schema, ExecutionRequest::new(query))
            .await
            .expect("incremental");
        let mut out = Vec::new();
        while let Some(p) = stream.next().await {
            out.push(p.to_json_string());
        }
        out
    });
    assert!(
        payloads.len() >= 2,
        "expected initial + deferred payload, got {payloads:?}"
    );
    let combined = payloads.join("\n");
    assert!(
        combined.contains(r#""slowSecret":"secret:acme-defer""#),
        "{combined}"
    );
    assert!(
        combined.contains(r#""tag":"nested:acme-defer""#),
        "{combined}"
    );
}

struct ScopedItemsStream;

impl ListStreamResolver for ScopedItemsStream {
    fn resolve_stream<'a>(
        &'a self,
        ctx: ResolveContext<'a>,
    ) -> artemis_core::incremental::ListStreamFuture<'a> {
        let tenant = ctx
            .local_opt::<Tenant>()
            .map_or_else(|| "none".to_owned(), |t| t.0.clone());
        let items: Vec<Result<ResolvedValue, FieldError>> = (1..=3)
            .map(|i| {
                Ok(ResolvedValue::new(Value::object([("id", Value::Int(i))]))
                    .with_local(ItemTag(format!("{tenant}-item-{i}"))))
            })
            .collect();
        artemis_core::incremental::ListStreamFuture::Ready(Ok(scoped_item_stream(
            subscription::iter(items),
        )))
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn stream_propagates_list_and_item_local_context_sync_and_async() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                syncItems: [Item!]!
                asyncItems: [Item!]!
            }
            type Item {
                id: Int!
                label: String!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_scoped_resolver("Query", "syncItems", |_| {
            let vals = Value::List(vec![
                Value::object([("id", Value::Int(1))]),
                Value::object([("id", Value::Int(2))]),
                Value::object([("id", Value::Int(3))]),
            ]);
            let tree = LocalContextTree::wrap(
                LocalContextUpdate::extend(Tenant("sync-list".into())),
                LocalContextTree::list(vec![
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("s1".into()),
                    ))),
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("s2".into()),
                    ))),
                    Some(LocalContextTree::scoped(LocalContextUpdate::extend(
                        ItemTag("s3".into()),
                    ))),
                ])
                .map(Box::new),
            );
            Ok(ResolvedValue::with_local_updates(
                vals,
                Some(Box::new(tree)),
            ))
        })
        .list_stream_impl("Query", "asyncItems", ScopedItemsStream)
        .sync_resolver("Item", "label", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{id}:{t}:{tag}")))
        })
        .build()
        .expect("schema");

    // 1. Without @stream: CollectListStream preserves per-item LocalContext.
    let non_stream = block_on(execute(
        &schema,
        ExecutionRequest::new("{ syncItems { label } asyncItems { label } }")
            .local(Tenant("req".into())),
    ));
    assert!(non_stream.errors.is_empty(), "{:?}", non_stream.errors);
    assert_eq!(
        non_stream.data.unwrap().to_json_string(),
        concat!(
            r#"{"syncItems":[{"label":"1:sync-list:s1"},{"label":"2:sync-list:s2"},{"label":"3:sync-list:s3"}],"#,
            r#""asyncItems":[{"label":"1:req:req-item-1"},{"label":"2:req:req-item-2"},{"label":"3:req:req-item-3"}]}"#
        )
    );

    // 2. With @stream(initialCount: 1) on both sync list and async ItemStream.
    let sync_payloads: Vec<String> = block_on(async {
        let mut stream = execute_incremental(
            &schema,
            ExecutionRequest::new("{ syncItems @stream(initialCount: 1) { label } }"),
        )
        .await
        .expect("incremental");
        let mut out = Vec::new();
        while let Some(p) = stream.next().await {
            out.push(p.to_json_string());
        }
        out
    });
    let sync_joined = sync_payloads.join("\n");
    assert!(sync_joined.contains("1:sync-list:s1"), "{sync_joined}");
    assert!(sync_joined.contains("2:sync-list:s2"), "{sync_joined}");
    assert!(sync_joined.contains("3:sync-list:s3"), "{sync_joined}");

    let async_payloads: Vec<String> = block_on(async {
        let mut stream = execute_incremental(
            &schema,
            ExecutionRequest::new("{ asyncItems @stream(initialCount: 1) { label } }")
                .local(Tenant("req".into())),
        )
        .await
        .expect("incremental");
        let mut out = Vec::new();
        while let Some(p) = stream.next().await {
            out.push(p.to_json_string());
        }
        out
    });
    let async_joined = async_payloads.join("\n");
    assert!(async_joined.contains("1:req:req-item-1"), "{async_joined}");
    assert!(async_joined.contains("2:req:req-item-2"), "{async_joined}");
    assert!(async_joined.contains("3:req:req-item-3"), "{async_joined}");
}

#[test]
fn subscription_request_and_per_event_local_context() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ok: Boolean! }
            type Subscription {
                direct: Event!
                mapped: Event!
            }
            type Event {
                seq: Int!
                detail: String!
            }
            ",
        )
        .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
        .sync_subscription("Subscription", "direct", |ctx| {
            let tenant = ctx
                .local_opt::<Tenant>()
                .map_or_else(|| "none".to_owned(), |t| t.0.clone());
            let events = vec![
                Ok(ResolvedValue::new(Value::object([("seq", Value::Int(1))]))
                    .with_local(ItemTag(format!("{tenant}-ev1")))),
                Ok(ResolvedValue::new(Value::object([("seq", Value::Int(2))]))
                    .with_local(ItemTag(format!("{tenant}-ev2")))),
            ];
            Ok(scoped_event_stream(subscription::iter(events)))
        })
        .sync_subscription("Subscription", "mapped", |ctx| {
            let tenant = ctx
                .local_opt::<Tenant>()
                .map_or_else(|| "none".to_owned(), |t| t.0.clone());
            let events = vec![
                Ok(ResolvedValue::new(Value::object([("seq", Value::Int(10))]))
                    .with_local(ItemTag(format!("{tenant}-m1")))),
                Ok(ResolvedValue::new(Value::object([("seq", Value::Int(20))]))
                    .with_local(ItemTag(format!("{tenant}-m2")))),
            ];
            Ok(scoped_event_stream(subscription::iter(events)))
        })
        .sync_scoped_resolver("Subscription", "mapped", |ctx| {
            // Root field resolver sees both request Tenant and per-event ItemTag,
            // and layers Locale on top.
            let tag = ctx
                .local_opt::<ItemTag>()
                .map_or_else(|| "-".to_owned(), |t| t.0.clone());
            Ok(ResolvedValue::new(ctx.parent.clone()).with_local(Locale(format!("mapped:{tag}"))))
        })
        .sync_resolver("Event", "detail", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            let loc = ctx.local_opt::<Locale>().map_or("-", |l| l.0.as_str());
            Ok(Value::from(format!("{t}|{tag}|{loc}")))
        })
        .build()
        .expect("schema");

    // 1. Direct event (no root field resolver).
    let direct_events: Vec<String> = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new("subscription { direct { seq detail } }")
                .local(Tenant("sub-t".into())),
        )
        .await
        .expect("subscribe");
        let mut out = Vec::new();
        while let Some(resp) = sub.next().await {
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);
            out.push(resp.data.unwrap().to_json_string());
        }
        out
    });
    assert_eq!(
        direct_events,
        vec![
            r#"{"direct":{"seq":1,"detail":"sub-t|sub-t-ev1|-"}}"#,
            r#"{"direct":{"seq":2,"detail":"sub-t|sub-t-ev2|-"}}"#,
        ]
    );

    // 2. Mapped event (with custom root field resolver).
    let mapped_events: Vec<String> = block_on(async {
        let mut sub = subscribe(
            &schema,
            ExecutionRequest::new("subscription { mapped { seq detail } }")
                .local(Tenant("sub-t".into())),
        )
        .await
        .expect("subscribe");
        let mut out = Vec::new();
        while let Some(resp) = sub.next().await {
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);
            out.push(resp.data.unwrap().to_json_string());
        }
        out
    });
    assert_eq!(
        mapped_events,
        vec![
            r#"{"mapped":{"seq":10,"detail":"sub-t|sub-t-m1|mapped:sub-t-m1"}}"#,
            r#"{"mapped":{"seq":20,"detail":"sub-t|sub-t-m2|mapped:sub-t-m2"}}"#,
        ]
    );
}

struct LocalObserverAndWrapper {
    seen: Arc<Mutex<Vec<String>>>,
}

impl FieldWrapper for LocalObserverAndWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let is_parent = ctx.resolve.field_def.name == "parent";
        let fut = next.resolve(ctx);
        if is_parent {
            fut.map(|res| res.map(|rv| rv.with_local(Locale("from-wrapper".into()))))
        } else {
            fut
        }
    }
}

impl Instrumentation for LocalObserverAndWrapper {
    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }

    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> artemis_core::RequestAction {
        ctx.local_context_mut().insert(Tenant("from-hook".into()));
        artemis_core::RequestAction::Continue
    }

    fn on_field_start(&self, ctx: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        let t = ctx.local::<Tenant>().map_or("-", |t| t.0.as_str());
        let l = ctx.local::<Locale>().map_or("-", |l| l.0.as_str());
        self.seen.lock().unwrap().push(format!(
            "{}.{}:{t}:{l}",
            ctx.parent_type.name, ctx.field_def.name
        ));
        None
    }
}

#[test]
fn instrumentation_and_field_wrapper_see_and_modify_local_context() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                parent: Child!
            }
            type Child {
                value: String!
            }
            ",
        )
        .sync_scoped_resolver("Query", "parent", |_| {
            Ok(ResolvedValue::new(empty_obj()).with_local(ItemTag("from-resolver".into())))
        })
        .sync_resolver("Child", "value", |ctx| {
            let t = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
            let l = ctx.local_opt::<Locale>().map_or("-", |l| l.0.as_str());
            let tag = ctx.local_opt::<ItemTag>().map_or("-", |x| x.0.as_str());
            Ok(Value::from(format!("{t}|{l}|{tag}")))
        })
        .build()
        .expect("schema");

    let inst = Arc::new(LocalObserverAndWrapper {
        seen: Arc::clone(&seen),
    });
    let resp = block_on(execute(
        &schema,
        ExecutionRequest::new("{ parent { value } }").instrumentation(inst),
    ));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"parent":{"value":"from-hook|from-wrapper|from-resolver"}}"#
    );

    let log = seen.lock().unwrap().clone();
    assert_eq!(
        log,
        vec![
            "Query.parent:from-hook:-".to_owned(),
            "Child.value:from-hook:from-wrapper".to_owned(),
        ]
    );
}

#[test]
fn request_local_arc_and_mixed_shadowing_across_layers() {
    let root_tenant = Arc::new(Tenant("root-arc".into()));
    let child_b_tenant = Arc::new(Tenant("child-b-arc".into()));
    let root_check = Arc::clone(&root_tenant);
    let b_check = Arc::clone(&child_b_tenant);
    let b_for_resolver = Arc::clone(&child_b_tenant);

    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                a: Leaf!
                b: Leaf!
                c: Leaf!
            }
            type Leaf {
                tenant: String!
            }
            ",
        )
        .sync_scoped_resolver("Query", "a", |_| {
            Ok(ResolvedValue::new(empty_obj()).with_local(Tenant("a-direct".into())))
        })
        .sync_scoped_resolver("Query", "b", move |_| {
            Ok(ResolvedValue::new(empty_obj()).with_local(Arc::clone(&b_for_resolver)))
        })
        .sync_resolver("Query", "c", |_| Ok(empty_obj()))
        .sync_resolver("Leaf", "tenant", move |ctx| {
            let t = ctx.local_opt::<Tenant>().expect("tenant");
            let t_arc = ctx.local_arc::<Tenant>().expect("tenant arc");
            assert!(ctx.local_context.contains::<Tenant>());
            match t.0.as_str() {
                "root-arc" => assert!(Arc::ptr_eq(&t_arc, &root_check)),
                "child-b-arc" => assert!(Arc::ptr_eq(&t_arc, &b_check)),
                "a-direct" => assert_eq!(t_arc.0, "a-direct"),
                other => panic!("unexpected tenant: {other}"),
            }
            Ok(Value::from(t.0.as_str()))
        })
        .build()
        .expect("schema");

    let resp = block_on(execute(
        &schema,
        ExecutionRequest::new("{ a { tenant } b { tenant } c { tenant } }").local(root_tenant),
    ));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"a":{"tenant":"a-direct"},"b":{"tenant":"child-b-arc"},"c":{"tenant":"root-arc"}}"#
    );
}
