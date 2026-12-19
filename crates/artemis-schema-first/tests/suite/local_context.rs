//! Integration tests for `#[local]`, `LocalContext`, and `WithLocal<T>` in
//! `artemis-schema-first` macros (resolvers, async resolvers, subscriptions,
//! list streams, entities, and compile-time SDL checking).

#![allow(clippy::unnecessary_wraps)]

use std::sync::Arc;

use artemis_schema_first::resolvers;
use artemis_server::stream::{Stream, iter};
use artemis_server::{Ctx, Error, LocalContext, OrderedMap, Request, Server, Value, WithLocal};

use crate::block_on;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Tenant(String);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Locale(String);

struct Api;

#[resolvers]
impl Api {
    #[query]
    fn org(id: String) -> WithLocal<Value> {
        let org = Value::object([("id", Value::from(id.as_str()))]);
        WithLocal::new(org, Tenant(id)).with(Locale("en".into()))
    }

    #[query]
    async fn maybe_org(found: bool) -> Option<WithLocal<Value>> {
        tokio::task::yield_now().await;
        found.then(|| {
            WithLocal::new(
                Value::object([("id", Value::from("m"))]),
                Tenant("opt".into()),
            )
        })
    }

    #[query]
    fn orgs() -> Vec<WithLocal<Value>> {
        vec![
            WithLocal::new(
                Value::object([("id", Value::from("1"))]),
                Tenant("t1".into()),
            ),
            WithLocal::new(
                Value::object([("id", Value::from("2"))]),
                Tenant("t2".into()),
            ),
        ]
    }

    #[query(stream)]
    fn stream_orgs(
        #[local] base: Option<&Tenant>,
    ) -> impl Stream<Item = WithLocal<Value>> + Send + use<> {
        let prefix = base.map_or_else(|| "root".to_owned(), |t| t.0.clone());
        iter((1..=2).map(move |i| {
            WithLocal::new(
                Value::object([("id", Value::from(format!("s{i}")))]),
                Tenant(format!("{prefix}-{i}")),
            )
        }))
    }

    #[query(stream)]
    async fn async_stream_orgs(
        #[local] base: Option<Arc<Tenant>>,
        lc: LocalContext,
    ) -> impl Stream<Item = WithLocal<Value>> + Send + 'static {
        tokio::task::yield_now().await;
        let prefix = base
            .as_deref()
            .or_else(|| lc.get::<Tenant>())
            .map_or_else(|| "root".to_owned(), |t| t.0.clone());
        iter((1..=2).map(move |i| {
            WithLocal::new(
                Value::object([("id", Value::from(format!("as{i}")))]),
                Tenant(format!("{prefix}-a{i}")),
            )
        }))
    }

    #[subscription]
    fn org_events(local: LocalContext) -> impl Stream<Item = WithLocal<Value>> + Send + 'static {
        let prefix = local
            .get::<Tenant>()
            .map_or_else(|| "sub".to_owned(), |t| t.0.clone());
        iter((1..=2).map(move |i| {
            WithLocal::new(
                Value::object([("id", Value::from(format!("e{i}")))]),
                Tenant(format!("{prefix}-e{i}")),
            )
        }))
    }

    #[subscription]
    async fn async_org_events(
        #[local] tenant: Arc<Tenant>,
        local: LocalContext,
    ) -> impl Stream<Item = WithLocal<Value>> + Send + 'static {
        tokio::task::yield_now().await;
        let suffix = local
            .get::<Locale>()
            .map_or_else(|| "none".to_owned(), |l| l.0.clone());
        let prefix = format!("{}:{suffix}", tenant.0);
        iter((1..=2).map(move |i| {
            WithLocal::new(
                Value::object([("id", Value::from(format!("ae{i}")))]),
                Tenant(format!("{prefix}-ae{i}")),
            )
        }))
    }

    // Moving `Ctx<'_>` by value alongside `&LocalContext` and `#[local] &T`
    // (verifies `emit_pre` binds local extractions before moving `ctx`).
    #[resolver(Org)]
    fn with_moved_ctx(ctx: Ctx<'_>, lc: &LocalContext, #[local] tenant: &Tenant) -> String {
        let from_ctx = ctx.local_opt::<Tenant>().map_or("-", |t| t.0.as_str());
        let from_lc = lc.get::<Tenant>().map_or("-", |t| t.0.as_str());
        format!("{from_ctx}|{from_lc}|{}", tenant.0)
    }

    // Exercise all 6 #[local] forms + &LocalContext / LocalContext (with and without #[local]).
    #[resolver(Org)]
    #[allow(clippy::too_many_arguments)]
    fn all_sync(
        #[local] req_ref: &Tenant,
        #[local] opt_ref: Option<&Locale>,
        #[local] arc_val: Arc<Tenant>,
        #[local] opt_arc: Option<Arc<Locale>>,
        #[local] owned: Tenant,
        #[local] opt_owned: Option<Locale>,
        lc_ref: &LocalContext,
        #[local] lc_owned: LocalContext,
    ) -> String {
        let v_ref = req_ref.0.as_str();
        let v_opt_ref = opt_ref.map_or("-", |l| l.0.as_str());
        let v_arc = arc_val.0.as_str();
        let v_opt_arc = opt_arc.as_deref().map_or("-", |l| l.0.as_str());
        let v_owned = owned.0.as_str();
        let v_opt_owned = opt_owned.as_ref().map_or("-", |l| l.0.as_str());
        let v_lc_ref = lc_ref.get::<Tenant>().map_or("-", |t| t.0.as_str());
        let v_lc_owned = lc_owned.get::<Locale>().map_or("-", |l| l.0.as_str());
        format!(
            "{v_ref}|{v_opt_ref}|{v_arc}|{v_opt_arc}|{v_owned}|{v_opt_owned}|{v_lc_ref}|{v_lc_owned}"
        )
    }

    #[resolver(Org)]
    async fn all_async(
        #[local] arc_val: Arc<Tenant>,
        #[local] opt_arc: Option<Arc<Locale>>,
        #[local] owned: Tenant,
        #[local] opt_owned: Option<Locale>,
        lc_owned: LocalContext,
    ) -> Result<String, Error> {
        tokio::task::yield_now().await;
        let b = opt_arc.as_deref().map_or("-", |l| l.0.as_str());
        let d = opt_owned.as_ref().map_or("-", |l| l.0.as_str());
        let e = lc_owned.get::<Tenant>().map_or("-", |t| t.0.as_str());
        Ok(format!("{}|{b}|{}|{d}|{e}", arc_val.0, owned.0))
    }

    #[entity(Org)]
    async fn resolve_org(id: String, #[local] base: Option<Tenant>) -> WithLocal<Value> {
        tokio::task::yield_now().await;
        let tag = match base {
            Some(t) => format!("{}:{id}", t.0),
            None => id.clone(),
        };
        WithLocal::new(Value::object([("id", Value::from(id))]), Tenant(tag))
    }
}

fn build_api_server() -> Server {
    let sdl = r#"
        extend schema
          @link(url: "https://specs.apollo.dev/federation/v2.7", import: ["@key"])

        type Query {
            org(id: ID!): Org!
            maybeOrg(found: Boolean!): Org
            orgs: [Org!]!
            streamOrgs: [Org!]!
            asyncStreamOrgs: [Org!]!
        }

        type Subscription {
            orgEvents: Org!
            asyncOrgEvents: Org!
        }

        type Org @key(fields: "id") {
            id: ID!
            allSync: String!
            allAsync: String!
            withMovedCtx: String!
        }
    "#;

    Server::builder()
        .sdl(sdl)
        .incremental_delivery(true)
        .register(Api)
        .build()
        .expect("server")
}

#[test]
fn schema_first_macros_local_context_end_to_end() {
    let server = build_api_server();

    let resp = block_on(
        server.execute(
            Request::new(
                r#"
            {
                org(id: "acme") { allSync allAsync withMovedCtx }
                m1: maybeOrg(found: true) { allSync allAsync }
                m2: maybeOrg(found: false) { allSync }
                orgs { allAsync }
                streamOrgs { allAsync }
                asyncStreamOrgs { allAsync }
            }
            "#,
            )
            .local(Tenant("req".into())),
        ),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        concat!(
            r#"{"org":{"allSync":"acme|en|acme|en|acme|en|acme|en","allAsync":"acme|en|acme|en|acme","withMovedCtx":"acme|acme|acme"},"#,
            r#""m1":{"allSync":"opt|-|opt|-|opt|-|opt|-","allAsync":"opt|-|opt|-|opt"},"#,
            r#""m2":null,"#,
            r#""orgs":[{"allAsync":"t1|-|t1|-|t1"},{"allAsync":"t2|-|t2|-|t2"}],"#,
            r#""streamOrgs":[{"allAsync":"req-1|-|req-1|-|req-1"},{"allAsync":"req-2|-|req-2|-|req-2"}],"#,
            r#""asyncStreamOrgs":[{"allAsync":"req-a1|-|req-a1|-|req-a1"},{"allAsync":"req-a2|-|req-a2|-|req-a2"}]}"#
        )
    );

    // Subscription with LocalContext parameter and WithLocal events.
    let sub_events: Vec<String> = block_on(async {
        let mut sub = server
            .subscribe(
                Request::new("subscription { orgEvents { id allAsync } }")
                    .local(Tenant("s".into())),
            )
            .await
            .expect("subscribe");
        let mut out = Vec::new();
        while let Some(r) = sub.next().await {
            assert!(r.errors.is_empty(), "{:?}", r.errors);
            out.push(r.data.unwrap().to_json_string());
        }
        out
    });
    assert_eq!(
        sub_events,
        vec![
            r#"{"orgEvents":{"id":"e1","allAsync":"s-e1|-|s-e1|-|s-e1"}}"#,
            r#"{"orgEvents":{"id":"e2","allAsync":"s-e2|-|s-e2|-|s-e2"}}"#,
        ]
    );

    // Federation _entities with #[entity] returning WithLocal and reading #[local].
    let mut vars = OrderedMap::new();
    vars.insert(
        "reps".to_owned(),
        Value::List(vec![Value::object([
            ("__typename", Value::from("Org")),
            ("id", Value::from("e42")),
        ])]),
    );
    let ent_resp = block_on(server.execute(
        Request::new(
            r"query($reps: [_Any!]!) { _entities(representations: $reps) { ... on Org { id allAsync } } }",
        )
        .variables(vars)
        .local(Tenant("gw".into())),
    ));
    assert!(ent_resp.errors.is_empty(), "{:?}", ent_resp.errors);
    assert_eq!(
        ent_resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"id":"e42","allAsync":"gw:e42|-|gw:e42|-|gw:e42"}]}"#
    );
}

#[test]
fn async_subscription_with_local_context() {
    let server = build_api_server();

    let async_sub_events: Vec<String> = block_on(async {
        let mut sub = server
            .subscribe(
                Request::new("subscription { asyncOrgEvents { id allAsync } }")
                    .local(Tenant("asub".into()))
                    .local(Locale("fr".into())),
            )
            .await
            .expect("subscribe");
        let mut out = Vec::new();
        while let Some(r) = sub.next().await {
            assert!(r.errors.is_empty(), "{:?}", r.errors);
            out.push(r.data.unwrap().to_json_string());
        }
        out
    });
    assert_eq!(
        async_sub_events,
        vec![
            r#"{"asyncOrgEvents":{"id":"ae1","allAsync":"asub:fr-ae1|fr|asub:fr-ae1|fr|asub:fr-ae1"}}"#,
            r#"{"asyncOrgEvents":{"id":"ae2","allAsync":"asub:fr-ae2|fr|asub:fr-ae2|fr|asub:fr-ae2"}}"#,
        ]
    );
}

// Compile-time SDL-checked resolvers returning `WithLocal` and taking `#[local]`.
struct CheckedLibrary;

#[resolvers(schema = "tests/fixtures/library.graphql")]
impl CheckedLibrary {
    #[query]
    fn book(id: String) -> Option<WithLocal<Value>> {
        Some(WithLocal::new(
            Value::object([
                ("id", Value::from(id.as_str())),
                ("title", Value::from("Dune")),
                ("genre", Value::from("SCIENCE_FICTION")),
                ("authorId", Value::from("a1")),
            ]),
            Tenant(format!("book:{id}")),
        ))
    }

    #[query]
    fn books(first: Option<i64>) -> Vec<WithLocal<Value>> {
        let count = first.unwrap_or(1);
        (1..=count)
            .map(|i| {
                WithLocal::new(
                    Value::object([
                        ("id", Value::from(format!("b{i}"))),
                        ("title", Value::from(format!("Book {i}"))),
                        ("genre", Value::from("SCIENCE_FICTION")),
                        ("authorId", Value::from("a1")),
                    ]),
                    Tenant(format!("book:b{i}")),
                )
            })
            .collect()
    }

    #[resolver(Book.author)]
    fn book_author(#[local] scope: Option<&Tenant>) -> Value {
        let name = scope.map_or("Unknown", |t| t.0.as_str());
        Value::object([("id", Value::from("a1")), ("name", Value::from(name))])
    }
}

#[test]
fn sdl_checked_with_local_compiles_and_runs() {
    let server = Server::builder()
        .sdl(include_str!("../fixtures/library.graphql"))
        .requirements(artemis_server::Requirements::none())
        .register(CheckedLibrary)
        .build()
        .expect("server");

    let resp = block_on(server.execute(Request::new(
        r#"{ book(id: "7") { title author { name } } books(first: 2) { title author { name } } }"#,
    )));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        concat!(
            r#"{"book":{"title":"Dune","author":{"name":"book:7"}},"#,
            r#""books":[{"title":"Book 1","author":{"name":"book:b1"}},{"title":"Book 2","author":{"name":"book:b2"}}]}"#
        )
    );
}

// Batch entity resolvers (sync with &LocalContext / #[local] &T, and async
// with LocalContext / #[local] Arc<T>).
struct BatchEntities;

#[resolvers]
impl BatchEntities {
    #[entity(SyncItem, batch)]
    fn resolve_sync(
        #[field("id")] ids: Vec<String>,
        #[local] tenant: &Tenant,
        lc: &LocalContext,
    ) -> Vec<WithLocal<Value>> {
        let loc = lc.get::<Locale>().map_or("-", |l| l.0.as_str());
        ids.into_iter()
            .map(|id| {
                let tag = format!("{}:{loc}:{id}", tenant.0);
                WithLocal::new(Value::object([("id", Value::from(id))]), Tenant(tag))
            })
            .collect()
    }

    #[entity(AsyncItem, batch)]
    async fn resolve_async(
        #[field("id")] ids: Vec<String>,
        #[local] tenant: Arc<Tenant>,
        lc: LocalContext,
    ) -> Vec<WithLocal<Value>> {
        tokio::task::yield_now().await;
        let loc = lc.get::<Locale>().map_or("-", |l| l.0.as_str());
        ids.into_iter()
            .map(|id| {
                let tag = format!("{}:{loc}:{id}", tenant.0);
                WithLocal::new(Value::object([("id", Value::from(id))]), Tenant(tag))
            })
            .collect()
    }

    #[resolver(SyncItem.tag)]
    fn sync_tag(#[local] tenant: &Tenant) -> String {
        tenant.0.clone()
    }

    #[resolver(AsyncItem.tag)]
    fn async_tag(#[local] tenant: &Tenant) -> String {
        tenant.0.clone()
    }
}

#[test]
fn batch_entities_with_local_context_sync_and_async() {
    let sdl = r#"
        extend schema
          @link(url: "https://specs.apollo.dev/federation/v2.7", import: ["@key"])

        type Query {
            _empty: String
        }

        type SyncItem @key(fields: "id") {
            id: ID!
            tag: String!
        }

        type AsyncItem @key(fields: "id") {
            id: ID!
            tag: String!
        }
    "#;

    let server = Server::builder()
        .sdl(sdl)
        .requirements(artemis_server::Requirements::none())
        .register(BatchEntities)
        .build()
        .expect("server");

    let mut vars = OrderedMap::new();
    vars.insert(
        "reps".to_owned(),
        Value::List(vec![
            Value::object([
                ("__typename", Value::from("SyncItem")),
                ("id", Value::from("s1")),
            ]),
            Value::object([
                ("__typename", Value::from("AsyncItem")),
                ("id", Value::from("a1")),
            ]),
        ]),
    );
    let resp = block_on(
        server.execute(
            Request::new(
                r"query($reps: [_Any!]!) { _entities(representations: $reps) { ... on SyncItem { id tag } ... on AsyncItem { id tag } } }",
            )
            .variables(vars)
            .local(Tenant("t".into()))
            .local(Locale("de".into())),
        ),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"id":"s1","tag":"t:de:s1"},{"id":"a1","tag":"t:de:a1"}]}"#
    );
}
