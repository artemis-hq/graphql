//! Tests for `WithLocal` nesting consistency (`WithLocal<WithLocal<T>>` vs
//! `WithLocal<Vec<WithLocal<T>>>`) and canonical `WithLocal::with_update`.

use artemis_server::{LocalContextUpdate, OrderedMap, Request, Server, Value, WithLocal};

use crate::common::block_on;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Org(&'static str);

#[derive(Clone, Debug, PartialEq, Eq)]
struct RowNote(&'static str);

#[test]
fn nested_with_local_matches_list_with_local_precedence_and_clear_semantics() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                nestedShadowObj: Node!
                nestedShadowList: [Node!]!
                clearOuterObj: Node!
                clearOuterList: [Node!]!
                clearInnerObj: Node!
                clearInnerList: [Node!]!
            }
            type Node {
                summary: String!
            }
            ",
        )
        // Outer sets Org("outer"), inner sets Org("inner") -> inner wins in BOTH.
        .query("nestedShadowObj", |_ctx| {
            let inner = WithLocal::new(Value::Object(OrderedMap::new()), Org("inner"));
            Ok(WithLocal::new(inner, Org("outer")))
        })
        .query("nestedShadowList", |_ctx| {
            let inner = vec![WithLocal::new(
                Value::Object(OrderedMap::new()),
                Org("inner"),
            )];
            Ok(WithLocal::new(inner, Org("outer")))
        })
        // Outer clears inherited context, inner attaches RowNote("inner") -> inner survives in BOTH.
        .query("clearOuterObj", |_ctx| {
            let inner = WithLocal::new(Value::Object(OrderedMap::new()), RowNote("inner"));
            Ok(WithLocal::clear(inner))
        })
        .query("clearOuterList", |_ctx| {
            let inner = vec![WithLocal::new(
                Value::Object(OrderedMap::new()),
                RowNote("inner"),
            )];
            Ok(WithLocal::clear(inner))
        })
        // Outer sets Org("outer"), inner clears -> cleared in BOTH.
        .query("clearInnerObj", |_ctx| {
            let inner = WithLocal::clear(Value::Object(OrderedMap::new()));
            Ok(WithLocal::new(inner, Org("outer")))
        })
        .query("clearInnerList", |_ctx| {
            let inner = vec![WithLocal::clear(Value::Object(OrderedMap::new()))];
            Ok(WithLocal::new(inner, Org("outer")))
        })
        .resolver("Node", "summary", |ctx| {
            let org = ctx.local_opt::<Org>().map_or("-", |o| o.0);
            let note = ctx.local_opt::<RowNote>().map_or("-", |n| n.0);
            Ok(format!("{org}|{note}"))
        })
        .build()
        .expect("server");

    let req = Request::new(
        "{
            nestedShadowObj { summary }
            nestedShadowList { summary }
            clearOuterObj { summary }
            clearOuterList { summary }
            clearInnerObj { summary }
            clearInnerList { summary }
        }",
    )
    .local(Org("req"));

    let resp = block_on(server.execute(req));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        concat!(
            r#"{"nestedShadowObj":{"summary":"inner|-"},"#,
            r#""nestedShadowList":[{"summary":"inner|-"}],"#,
            r#""clearOuterObj":{"summary":"-|inner"},"#,
            r#""clearOuterList":[{"summary":"-|inner"}],"#,
            r#""clearInnerObj":{"summary":"-|-"},"#,
            r#""clearInnerList":[{"summary":"-|-"}]}"#
        )
    );
}

#[test]
fn with_local_empty_with_noop_update_stays_none() {
    use artemis_server::IntoResolvedValue;

    let rv = WithLocal::empty(Value::Null)
        .with_update(LocalContextUpdate::ExtendMany(OrderedMap::new()))
        .into_resolved_value();
    assert!(rv.local_updates.is_none());
}

#[test]
fn collect_list_outputs_canonicalizes_noop_and_single_entry_trees() {
    use std::any::TypeId;
    use std::sync::Arc;

    use artemis_core::{LocalContext, LocalContextTree, ResolvedValue};
    use artemis_server::IntoResolvedValue;

    let noop = LocalContextTree::Scoped {
        update: LocalContextUpdate::ExtendMany(OrderedMap::new()),
        items: None,
    };

    // All-noop / empty items collapse to local_context == None.
    let all_noop = vec![
        WithLocal::empty(ResolvedValue::new(Value::Int(0))),
        WithLocal::empty(ResolvedValue::with_local_updates(
            Value::Int(1),
            Some(Box::new(noop.clone())),
        )),
    ]
    .into_resolved_value();
    assert_eq!(
        all_noop.value,
        Value::List(vec![Value::Int(0), Value::Int(1)])
    );
    assert!(all_noop.local_updates.is_none());

    // Mixed plain, noop, and non-canonical 1-entry ExtendMany stays aligned and canonical.
    let mut single_map = OrderedMap::new();
    single_map.insert(
        TypeId::of::<RowNote>(),
        Arc::new(RowNote("single")) as Arc<dyn std::any::Any + Send + Sync>,
    );
    let single_tree = LocalContextTree::Scoped {
        update: LocalContextUpdate::ExtendMany(single_map),
        items: None,
    };
    let mixed = vec![
        None,
        Some(WithLocal::empty(ResolvedValue::with_local_updates(
            Value::Int(1),
            Some(Box::new(noop)),
        ))),
        Some(WithLocal::empty(ResolvedValue::with_local_updates(
            Value::Int(2),
            Some(Box::new(single_tree)),
        ))),
        Some(WithLocal::new(
            ResolvedValue::new(Value::Int(3)),
            RowNote("three"),
        )),
    ]
    .into_resolved_value();
    assert_eq!(
        mixed.value,
        Value::List(vec![
            Value::Null,
            Value::Int(1),
            Value::Int(2),
            Value::Int(3),
        ])
    );
    let tree = mixed.local_updates.expect("expected List tree");
    let (_, items) = tree.split_for_value(&LocalContext::new());
    let items = items.expect("list items");
    assert_eq!(items.len(), 4);
    assert!(items[0].is_none());
    assert!(items[1].is_none());
    assert!(matches!(
        items[2],
        Some(LocalContextTree::Scoped {
            update: LocalContextUpdate::ExtendOne { .. },
            items: None,
        })
    ));
    assert_eq!(
        items[2]
            .as_ref()
            .unwrap()
            .split_for_value_ref(&LocalContext::new())
            .0
            .get::<RowNote>(),
        Some(&RowNote("single"))
    );
    assert_eq!(
        items[3]
            .as_ref()
            .unwrap()
            .split_for_value_ref(&LocalContext::new())
            .0
            .get::<RowNote>(),
        Some(&RowNote("three"))
    );
}
