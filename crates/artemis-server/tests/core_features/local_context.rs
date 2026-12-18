//! Integration tests for [`WithLocal`], [`LocalContext`], `Ctx::local*`,
//! `EntityCtx::local*`, directives, federation entities, subscriptions, and
//! `@stream` async lists in `artemis-server`.

use std::collections::HashMap;
use std::future::{Future, ready};
use std::sync::Arc;

use artemis_dataloader::BatchLoader;
use artemis_server::stream::iter;
use artemis_server::{LocalContext, MapResult, OrderedMap, Request, Server, Value, WithLocal};

use crate::common::block_on;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Org(String);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Currency(&'static str);

#[derive(Clone, Debug, PartialEq, Eq)]
struct RowNote(String);

#[test]
#[allow(clippy::too_many_lines)]
fn with_local_builders_and_containers() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                single(currency: String): Node!
                maybe(present: Boolean!): Node
                list: [Node!]!
                optList(present: Boolean!): [Node!]
                listOpt: [Node]!
                combined: [Node!]!
                replaced: Node!
                cleared: Node!
                missing: String!
            }
            type Node {
                id: ID!
                summary: String!
            }
            ",
        )
        .query("single", |ctx| {
            let cur: Option<String> = ctx.arg("currency")?;
            let w = WithLocal::new(
                Value::object([("id", Value::from("s1"))]),
                Org("acme".into()),
            )
            .with_if_some(cur.map(RowNote));
            Ok(w)
        })
        .query("maybe", |ctx| {
            let present: bool = ctx.arg("present")?;
            Ok(present.then(|| {
                WithLocal::empty(Value::object([("id", Value::from("m1"))]))
                    .with(Org("opt-org".into()))
                    .with_arc(Arc::new(Currency("GBP")))
            }))
        })
        .query("list", |_ctx| {
            Ok(vec![
                WithLocal::new(
                    Value::object([("id", Value::from("1"))]),
                    RowNote("r1".into()),
                ),
                WithLocal::new(
                    Value::object([("id", Value::from("2"))]),
                    RowNote("r2".into()),
                ),
            ])
        })
        .query("optList", |ctx| {
            let present: bool = ctx.arg("present")?;
            Ok(present.then(|| {
                vec![WithLocal::new(
                    Value::object([("id", Value::from("ol1"))]),
                    RowNote("opt-item".into()),
                )]
            }))
        })
        .query("listOpt", |_ctx| {
            Ok(vec![
                Some(WithLocal::new(
                    Value::object([("id", Value::from("lo1"))]),
                    RowNote("present".into()),
                )),
                None,
            ])
        })
        .query("combined", |_ctx| {
            // Outer WithLocal sets Org for the whole list; inner WithLocal sets RowNote per item.
            let items = vec![
                WithLocal::new(
                    Value::object([("id", Value::from("c1"))]),
                    RowNote("n1".into()),
                ),
                WithLocal::new(
                    Value::object([("id", Value::from("c2"))]),
                    RowNote("n2".into()),
                ),
            ];
            Ok(WithLocal::new(items, Org("combo".into())).with(Currency("JPY")))
        })
        .query("replaced", |_ctx| {
            Ok(WithLocal::replace_with(
                Value::object([("id", Value::from("rep"))]),
                Currency("CHF"),
            ))
        })
        .query("cleared", |_ctx| {
            Ok(WithLocal::clear(Value::object([(
                "id",
                Value::from("clr"),
            )])))
        })
        .query("missing", |ctx| {
            let org = ctx.local::<Org>()?;
            Ok(org.0.clone())
        })
        .resolver("Node", "summary", |ctx| {
            let org = ctx.local_opt::<Org>().map_or("-", |o| o.0.as_str());
            let cur = ctx
                .local_context()
                .get_arc::<Currency>()
                .map_or("-", |c| c.0);
            let note = ctx.local_opt::<RowNote>().map_or("-", |n| n.0.as_str());
            Ok(format!("{org}|{cur}|{note}"))
        })
        .build()
        .expect("server");

    let req = Request::new(
        r#"
        {
            s1: single(currency: "EUR") { summary }
            s2: single { summary }
            m1: maybe(present: true) { summary }
            m2: maybe(present: false) { summary }
            list { summary }
            ol1: optList(present: true) { summary }
            ol2: optList(present: false) { summary }
            listOpt { summary }
            combined { summary }
            replaced { summary }
            cleared { summary }
        }
        "#,
    )
    .local(Org("req-org".into()))
    .local_arc(Arc::new(Currency("USD")));

    let resp = block_on(server.execute(req));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        concat!(
            r#"{"s1":{"summary":"acme|USD|EUR"},"#,
            r#""s2":{"summary":"acme|USD|-"},"#,
            r#""m1":{"summary":"opt-org|GBP|-"},"#,
            r#""m2":null,"#,
            r#""list":[{"summary":"req-org|USD|r1"},{"summary":"req-org|USD|r2"}],"#,
            r#""ol1":[{"summary":"req-org|USD|opt-item"}],"#,
            r#""ol2":null,"#,
            r#""listOpt":[{"summary":"req-org|USD|present"},null],"#,
            r#""combined":[{"summary":"combo|JPY|n1"},{"summary":"combo|JPY|n2"}],"#,
            r#""replaced":{"summary":"-|CHF|-"},"#,
            r#""cleared":{"summary":"-|-|-"}}"#
        )
    );

    // Missing required local context yields an internal error (masked by default).
    let err_resp = block_on(server.execute(Request::new("{ missing }")));
    assert_eq!(err_resp.errors.len(), 1);
    assert_eq!(
        err_resp.errors[0].extensions.get("code"),
        Some(&Value::from("INTERNAL_SERVER_ERROR"))
    );
}

#[test]
fn map_result_directive_preserves_local_context() {
    let server = Server::builder()
        .sdl(
            r"
            directive @passthru on FIELD_DEFINITION
            type Query {
                org: Org! @passthru
            }
            type Org {
                label: String!
            }
            ",
        )
        .directive(
            "passthru",
            |_site: &artemis_server::DirectiveSite<'_>, inner| {
                Ok(Arc::new(MapResult::new(inner, |r| r)) as Arc<dyn artemis_core::FieldResolver>)
            },
        )
        .query("org", |_ctx| {
            Ok(WithLocal::new(
                Value::Object(OrderedMap::new()),
                Org("kept-through-directive".into()),
            ))
        })
        .resolver("Org", "label", |ctx| {
            let org = ctx.local::<Org>()?;
            Ok(org.0.clone())
        })
        .build()
        .expect("server");

    let resp = block_on(server.execute(Request::new("{ org { label } }")));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"org":{"label":"kept-through-directive"}}"#
    );
}

#[derive(Clone)]
struct ItemLoader;

impl BatchLoader for ItemLoader {
    type Key = String;
    type Value = WithLocal<Value>;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Self::Value>, Self::Error>> + Send {
        let mut out = HashMap::new();
        for k in keys {
            out.insert(
                k.clone(),
                WithLocal::new(
                    Value::object([("id", Value::from(k.as_str()))]),
                    RowNote(format!("loaded:{k}")),
                ),
            );
        }
        ready(Ok(out))
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn federation_entities_propagate_per_entity_local_context() {
    let sdl = r#"
        extend schema
          @link(url: "https://specs.apollo.dev/federation/v2.7", import: ["@key"])

        type Query { ok: Boolean! }

        type Single @key(fields: "id") {
            id: ID!
            info: String!
        }

        type Batched @key(fields: "id") {
            id: ID!
            info: String!
        }

        type Loaded @key(fields: "id") {
            id: ID!
            info: String!
        }
    "#;

    let server = Server::builder()
        .sdl(sdl)
        .query("ok", |_| Ok(true))
        .loader(ItemLoader)
        .entity("Single", |ctx, rep| {
            let id = rep
                .fields()
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let req_org = ctx
                .local_opt::<Org>()
                .map_or_else(|| "none".to_owned(), |o| o.0.clone());
            Ok(WithLocal::new(
                Value::object([("id", Value::from(id.as_str()))]),
                RowNote(format!("single:{req_org}:{id}")),
            ))
        })
        .entity_batch("Batched", |ctx, reps| {
            let req_org = ctx
                .local_opt::<Org>()
                .map_or_else(|| "none".to_owned(), |o| o.0.clone());
            async move {
                let items = reps
                    .into_iter()
                    .map(|rep| {
                        let id = rep
                            .fields()
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                        Ok(WithLocal::new(
                            Value::object([("id", Value::from(id.as_str()))]),
                            RowNote(format!("batch:{req_org}:{id}")),
                        ))
                    })
                    .collect();
                Ok(items)
            }
        })
        .entity_loader::<ItemLoader>("Loaded", "id")
        .resolver("Single", "info", |ctx| {
            let org = ctx.local_opt::<Org>().map_or("-", |o| o.0.as_str());
            let note = ctx.local::<RowNote>()?;
            Ok(format!("{org}/{}", note.0))
        })
        .resolver("Batched", "info", |ctx| {
            let org = ctx.local_opt::<Org>().map_or("-", |o| o.0.as_str());
            let note = ctx.local::<RowNote>()?;
            Ok(format!("{org}/{}", note.0))
        })
        .resolver("Loaded", "info", |ctx| {
            let org = ctx.local_opt::<Org>().map_or("-", |o| o.0.as_str());
            let note = ctx.local::<RowNote>()?;
            Ok(format!("{org}/{}", note.0))
        })
        .build()
        .expect("federated server");

    let query = r"
        query($reps: [_Any!]!) {
            _entities(representations: $reps) {
                ... on Single { id info }
                ... on Batched { id info }
                ... on Loaded { id info }
            }
        }
    ";
    let reps = Value::List(vec![
        Value::object([
            ("__typename", Value::from("Single")),
            ("id", Value::from("s1")),
        ]),
        Value::object([
            ("__typename", Value::from("Batched")),
            ("id", Value::from("b1")),
        ]),
        Value::object([
            ("__typename", Value::from("Batched")),
            ("id", Value::from("b2")),
        ]),
        Value::object([
            ("__typename", Value::from("Loaded")),
            ("id", Value::from("l1")),
        ]),
    ]);

    let mut vars = OrderedMap::new();
    vars.insert("reps".to_owned(), reps);
    let req = Request::new(query)
        .variables(vars)
        .local_context(LocalContext::new().with(Org("fed".into())));

    let resp = block_on(server.execute(req));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        concat!(
            r#"{"_entities":["#,
            r#"{"id":"s1","info":"fed/single:fed:s1"},"#,
            r#"{"id":"b1","info":"fed/batch:fed:b1"},"#,
            r#"{"id":"b2","info":"fed/batch:fed:b2"},"#,
            r#"{"id":"l1","info":"fed/loaded:l1"}"#,
            r#"]}"#
        )
    );
}

#[test]
fn subscription_and_list_stream_with_local() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                items: [Item!]!
            }
            type Subscription {
                feed: Item!
            }
            type Item {
                id: Int!
                note: String!
            }
            ",
        )
        .incremental_delivery(true)
        .query("items", |ctx| {
            let org = ctx
                .local_opt::<Org>()
                .map_or_else(|| "none".to_owned(), |o| o.0.clone());
            Ok(iter((1..=2).map(move |i| {
                WithLocal::new(
                    Value::object([("id", Value::Int(i))]),
                    RowNote(format!("{org}-s{i}")),
                )
            })))
        })
        .subscription("feed", |ctx| {
            let org = ctx
                .local_opt::<Org>()
                .map_or_else(|| "none".to_owned(), |o| o.0.clone());
            Ok(iter((1..=2).map(move |i| {
                WithLocal::new(
                    Value::object([("id", Value::Int(i))]),
                    RowNote(format!("{org}-ev{i}")),
                )
            })))
        })
        .resolver("Item", "note", |ctx| {
            let note = ctx.local::<RowNote>()?;
            Ok(note.0.clone())
        })
        .build()
        .expect("server");

    // 1. Collected list_stream.
    let list_resp =
        block_on(server.execute(Request::new("{ items { id note } }").local(Org("ls".into()))));
    assert!(list_resp.errors.is_empty(), "{:?}", list_resp.errors);
    assert_eq!(
        list_resp.data.unwrap().to_json_string(),
        r#"{"items":[{"id":1,"note":"ls-s1"},{"id":2,"note":"ls-s2"}]}"#
    );

    // 2. Subscription yielding WithLocal events.
    let events: Vec<String> = block_on(async {
        let mut sub = server
            .subscribe(Request::new("subscription { feed { id note } }").local(Org("sub".into())))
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
        events,
        vec![
            r#"{"feed":{"id":1,"note":"sub-ev1"}}"#,
            r#"{"feed":{"id":2,"note":"sub-ev2"}}"#,
        ]
    );
}
