//! The registration API used by `artemis-schema-first`: `ServerBuilder::register`
//! with functions, tuples, options and custom `Registration` types; the
//! input-object and enum helpers; and async per-representation entity
//! resolvers.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::common::{build_err, data, run};
use artemis_dataloader::BatchLoader;
use artemis_server::{
    Error, FromValue, Registration, Request, Server, ServerBuilder, Value, enum_value, input_field,
    input_field_or_else, input_object, unknown_enum_value,
};

fn hello(builder: ServerBuilder) -> ServerBuilder {
    builder.query("hello", |_ctx| Ok("hi"))
}

struct Answer(i64);

impl Registration for Answer {
    fn register(self, builder: ServerBuilder) -> ServerBuilder {
        builder.query("answer", move |_ctx| Ok(self.0))
    }
}

#[test]
fn registers_functions_tuples_options_and_types() {
    let server = Server::builder()
        .sdl("type Query { hello: String! answer: Int! extra: Int }")
        .register((
            hello,
            Answer(42),
            Some(|b: ServerBuilder| b.query("extra", |_| Ok(1))),
        ))
        .register(None::<Answer>)
        .build()
        .unwrap();
    assert_eq!(
        data(&server, Request::new("{ hello answer extra }")),
        r#"{"hello":"hi","answer":42,"extra":1}"#
    );
}

#[test]
fn registration_problems_are_still_verified() {
    let err = build_err(
        Server::builder()
            .sdl("type Query { hello: String! }")
            .register((hello, Answer(1))),
    );
    assert!(err.to_string().contains("answer"), "{err}");
}

/// `Registration` is a fold over the builder (tuples in order, nested
/// tuples depth first): applying the same registrations twice registers
/// everything twice, which `build` reports like any other duplicate.
#[test]
fn a_registration_applied_twice_is_a_duplicate() {
    let err = build_err(
        Server::builder()
            .sdl("type Query { hello: String! answer: Int! }")
            .register(((hello,), Answer(1)))
            .register(Answer(2)),
    );
    assert!(err.to_string().contains("DUPLICATE"), "{err}");
    assert!(err.to_string().contains("answer"), "{err}");
}

#[derive(Debug, PartialEq)]
enum Unit {
    Kg,
    Lb,
}

impl FromValue for Unit {
    fn from_value(value: &Value) -> Result<Self, Error> {
        match enum_value(value, "Unit")? {
            "KG" => Ok(Self::Kg),
            "LB" => Ok(Self::Lb),
            other => Err(unknown_enum_value("Unit", other)),
        }
    }
}

#[derive(Debug, PartialEq)]
struct Weight {
    amount: f64,
    unit: Unit,
    note: Option<String>,
    precision: i64,
}

impl FromValue for Weight {
    fn from_value(value: &Value) -> Result<Self, Error> {
        let object = input_object(value, "WeightInput")?;
        Ok(Self {
            amount: input_field(object, "WeightInput", "amount")?,
            unit: input_field(object, "WeightInput", "unit")?,
            note: input_field(object, "WeightInput", "note")?,
            precision: input_field_or_else(object, "WeightInput", "precision", || 2)?,
        })
    }
}

#[test]
fn input_helpers_read_coerced_arguments() {
    let server = Server::builder()
        .sdl(
            "enum Unit { KG LB }
             input WeightInput { amount: Float! unit: Unit! note: String precision: Int }
             type Query { describe(weight: WeightInput!): String! }",
        )
        .query("describe", |ctx| {
            let w: Weight = ctx.arg("weight")?;
            Ok(format!(
                "{} {:?} {:?} {}",
                w.amount, w.unit, w.note, w.precision
            ))
        })
        .build()
        .unwrap();
    assert_eq!(
        data(
            &server,
            Request::new(r#"{ describe(weight: { amount: 1.5, unit: LB, note: "x" }) }"#)
        ),
        r#"{"describe":"1.5 Lb Some(\"x\") 2"}"#
    );
}

const SUBGRAPH: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
    type Query { ping: Boolean }
    type User @key(fields: "id") { id: ID! name: String! }
"#;

#[derive(Clone)]
struct NameLoader(Arc<AtomicUsize>);

impl BatchLoader for NameLoader {
    type Key = String;
    type Value = String;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        ids: &[String],
    ) -> impl Future<Output = Result<HashMap<String, String>, Self::Error>> + Send {
        self.0.fetch_add(1, Ordering::SeqCst);
        let found = ids
            .iter()
            .filter(|id| id.as_str() != "missing")
            .map(|id| (id.clone(), format!("User {id}")))
            .collect();
        std::future::ready(Ok(found))
    }
}

#[test]
fn async_entities_run_concurrently_and_share_one_batch() {
    let batches = Arc::new(AtomicUsize::new(0));
    let server = Server::builder()
        .sdl(SUBGRAPH)
        .loader(NameLoader(Arc::clone(&batches)))
        .query("ping", |_| Ok(true))
        .entity("User", |ctx, rep| {
            let loader = ctx.loader::<NameLoader>()?;
            let id = input_field::<String>(rep.fields(), "User", "id")?;
            Ok(async move {
                if id == "boom" {
                    return Err(Error::new("boom"));
                }
                let name = loader.load(id.clone()).await?;
                Ok(name.map(|name| {
                    Value::object([
                        ("id", Value::from(id.as_str())),
                        ("name", Value::from(name)),
                    ])
                }))
            })
        })
        .build()
        .unwrap();
    let response = run(
        &server,
        Request::new(
            r#"{ _entities(representations: [
                { __typename: "User", id: "1" }, { __typename: "User", id: "missing" },
                { __typename: "User", id: "2" }, { __typename: "User", id: "boom" }
            ]) { ... on User { id name } } }"#,
        ),
    );
    assert_eq!(
        response.data.unwrap().to_json_string(),
        r#"{"_entities":[{"id":"1","name":"User 1"},null,{"id":"2","name":"User 2"},null]}"#
    );
    assert_eq!(response.errors.len(), 1, "{:?}", response.errors);
    assert_eq!(response.errors[0].message, "boom");
    assert_eq!(batches.load(Ordering::SeqCst), 1);
}

#[test]
#[allow(clippy::unused_async)]
fn try_async_resolvers_short_circuit_setup_errors_and_map_future_errors() {
    async fn lookup(
        id: String,
        loader: artemis_dataloader::DataLoader<NameLoader>,
    ) -> Result<Option<Value>, Error> {
        if id == "boom" {
            return Err(Error::new("boom"));
        }
        Ok(loader.load(id.clone()).await?.map(|name| {
            Value::object([
                ("id", Value::from(id.as_str())),
                ("name", Value::from(name)),
            ])
        }))
    }

    async fn shout(name: String) -> Result<String, std::num::TryFromIntError> {
        let len = u8::try_from(name.len())?;
        Ok(format!("{} ({len})", name.to_uppercase()))
    }

    async fn touch(v: i64) -> Result<i64, Error> {
        Ok(v + 1)
    }

    let batches = Arc::new(AtomicUsize::new(0));
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { user(id: ID!): User missingData: String }
            type Mutation { touch(v: Int!): Int! }
            type User @key(fields: "id") { id: ID! name: String! shout: String! }
            "#,
        )
        .loader(NameLoader(Arc::clone(&batches)))
        .query("user", |ctx| {
            Ok(lookup(ctx.arg("id")?, ctx.loader::<NameLoader>()?))
        })
        .query("missingData", |ctx| {
            let _: Arc<u64> = ctx.data_arc()?;
            Ok(std::future::ready(Ok("never")))
        })
        .mutation("touch", |ctx| Ok(touch(ctx.arg("v")?)))
        .resolver("User", "shout", |ctx| {
            let name = ctx.parent_field::<String>("name")?;
            Ok(async move { Ok(shout(name).await?) })
        })
        .entity("User", |ctx, rep| {
            let id = input_field::<String>(rep.fields(), "User", "id")?;
            let loader = ctx.loader::<NameLoader>()?;
            Ok(lookup(id, loader))
        })
        .build()
        .unwrap();

    // Query + field resolver + setup error (missingData) all work.
    let resp = run(
        &server,
        Request::new(r#"{ user(id: "1") { id name shout } missingData }"#),
    );
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"user":{"id":"1","name":"User 1","shout":"USER 1 (6)"},"missingData":null}"#
    );
    assert_eq!(resp.errors.len(), 1);

    // Mutation works.
    assert_eq!(
        data(&server, Request::new("mutation { touch(v: 41) }")),
        r#"{"touch":42}"#
    );

    // Entity batch: missing key short-circuits without boxing, while valid
    // representations still share one dataloader wave.
    let before = batches.load(Ordering::SeqCst);
    let resp = run(
        &server,
        Request::new(
            r#"{ _entities(representations: [
                { __typename: "User", id: "1" },
                { __typename: "User" },
                { __typename: "User", id: "2" },
                { __typename: "User", id: "boom" }
            ]) { ... on User { id name } } }"#,
        ),
    );
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"id":"1","name":"User 1"},null,{"id":"2","name":"User 2"},null]}"#
    );
    assert_eq!(resp.errors.len(), 2, "{:?}", resp.errors);
    assert!(resp.errors[0].message.contains("User.id is missing"));
    assert_eq!(resp.errors[1].message, "boom");
    assert_eq!(batches.load(Ordering::SeqCst) - before, 1);
}

#[test]
fn sdl_ast_builds_standalone_and_merges_with_sdl_strings() {
    let base = artemis_parser::parse_type_system("type Query { hello: String! }")
        .into_result()
        .unwrap();
    let ext = artemis_parser::parse_type_system("extend type Query { extra: Int! }")
        .into_result()
        .unwrap();

    // Standalone AST document.
    let standalone = Server::builder()
        .sdl_document(base.clone())
        .query("hello", |_| Ok("from-ast"))
        .build()
        .unwrap();
    assert_eq!(
        data(&standalone, Request::new("{ hello }")),
        r#"{"hello":"from-ast"}"#
    );

    // Hybrid: SDL string merged with an AST extension.
    let hybrid = Server::builder()
        .sdl("type Query { hello: String! }")
        .sdl_document(ext)
        .query("hello", |_| Ok("from-sdl"))
        .query("extra", |_| Ok(42_i64))
        .build()
        .unwrap();
    assert_eq!(
        data(&hybrid, Request::new("{ hello extra }")),
        r#"{"hello":"from-sdl","extra":42}"#
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn async_trait_handlers_borrow_self_and_context_across_await() {
    use artemis_server::{
        AsyncEntityResolver, AsyncFieldResolver, AsyncStreamResolver, Ctx, DetachedFieldResolver,
        EntityCtx, IntoEvent, Representation, stream,
    };

    struct Prefix(String);

    struct RootItem {
        tag: String,
    }

    impl AsyncFieldResolver for RootItem {
        type Output = Value;

        async fn resolve(&self, ctx: &Ctx<'_>) -> Result<Value, Error> {
            let id: String = ctx.arg("id")?;
            tokio::task::yield_now().await;
            let prefix = ctx.data::<Prefix>()?;
            Ok(Value::object([
                ("id", Value::from(format!("{}:{}:{id}", self.tag, prefix.0))),
                ("raw", Value::from(id)),
            ]))
        }
    }

    struct ItemLabel {
        suffix: String,
    }

    impl DetachedFieldResolver for ItemLabel {
        type Output = String;

        fn resolve<'a>(
            &'a self,
            ctx: &Ctx<'_>,
        ) -> Result<impl Future<Output = Result<String, Error>> + Send + use<'a>, Error> {
            let raw: String = ctx.parent_field("raw")?;
            Ok(async move {
                tokio::task::yield_now().await;
                Ok(format!("{raw}-{}", self.suffix))
            })
        }
    }

    struct ItemEntity {
        tag: String,
    }

    impl AsyncEntityResolver for ItemEntity {
        type Output = Option<Value>;

        async fn resolve(
            &self,
            ctx: &EntityCtx<'_>,
            representation: Representation,
        ) -> Result<Option<Value>, Error> {
            let id = representation
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::new("missing id"))?
                .to_owned();
            tokio::task::yield_now().await;
            let prefix = ctx.data::<Prefix>()?;
            if id == "missing" {
                return Ok(None);
            }
            Ok(Some(Value::object([
                ("id", Value::from(format!("{}:{}:{id}", self.tag, prefix.0))),
                ("raw", Value::from(id)),
            ])))
        }
    }

    struct NumberStream {
        offset: i64,
    }

    impl AsyncStreamResolver for NumberStream {
        async fn resolve(
            &self,
            ctx: &Ctx<'_>,
        ) -> Result<impl stream::Stream<Item: IntoEvent> + Send + use<>, Error> {
            let count: i64 = ctx.arg("count")?;
            tokio::task::yield_now().await;
            let prefix = ctx.data::<Prefix>()?;
            let extra = i64::try_from(prefix.0.len()).unwrap_or(0);
            let offset = self.offset + extra;
            Ok(stream::iter((0..count).map(move |i| i + offset)))
        }
    }

    struct EventStep {
        tag: String,
    }

    impl AsyncFieldResolver for EventStep {
        type Output = String;

        async fn resolve(&self, ctx: &Ctx<'_>) -> Result<String, Error> {
            let n = ctx.parent_value().as_i64().unwrap_or(0);
            tokio::task::yield_now().await;
            let prefix = ctx.data::<Prefix>()?;
            Ok(format!("{}:{}:{n}", self.tag, prefix.0))
        }
    }

    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query {
            item(id: ID!): Item!
            numbers(count: Int!): [Int!]!
        }
        type Mutation {
            touch(id: ID!): Item!
        }
        type Subscription {
            ticks(count: Int!): String!
        }
        type Item @key(fields: "id") {
            id: ID!
            label: String!
        }
    "#;

    let server = Server::builder()
        .sdl(sdl)
        .app_data(Prefix("app".into()))
        .query_impl("item", RootItem { tag: "q".into() })
        .mutation_impl("touch", RootItem { tag: "m".into() })
        .resolver_impl(
            "Item",
            "label",
            ItemLabel {
                suffix: "ok".into(),
            },
        )
        .list_stream_impl("Query", "numbers", NumberStream { offset: 10 })
        .subscription_impl("ticks", NumberStream { offset: 1 })
        .subscription_event_impl("ticks", EventStep { tag: "ev".into() })
        .entity_impl("Item", ItemEntity { tag: "e".into() })
        .build()
        .unwrap();

    // Query + detached non-root field + list stream
    assert_eq!(
        data(
            &server,
            Request::new(r#"{ item(id: "7") { id label } numbers(count: 3) }"#)
        ),
        r#"{"item":{"id":"q:app:7","label":"7-ok"},"numbers":[13,14,15]}"#
    );

    // Mutation via mutation_impl
    assert_eq!(
        data(
            &server,
            Request::new(r#"mutation { touch(id: "9") { id label } }"#)
        ),
        r#"{"touch":{"id":"m:app:9","label":"9-ok"}}"#
    );

    // Single entity (len == 1 fast path)
    assert_eq!(
        data(
            &server,
            Request::new(
                r#"{ _entities(representations: [{ __typename: "Item", id: "1" }]) { ... on Item { id label } } }"#
            )
        ),
        r#"{"_entities":[{"id":"e:app:1","label":"1-ok"}]}"#
    );

    // Multi-entity batch (len > 1 concurrent JoinAll path + missing + error)
    let resp = run(
        &server,
        Request::new(
            r#"{ _entities(representations: [
                { __typename: "Item", id: "1" },
                { __typename: "Item", id: "missing" },
                { __typename: "Item" }
            ]) { ... on Item { id label } } }"#,
        ),
    );
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"id":"e:app:1","label":"1-ok"},null,null]}"#
    );
    assert_eq!(resp.errors.len(), 1);
    assert_eq!(resp.errors[0].message, "missing id");

    // Async subscription + async subscription event
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let events: Vec<String> = rt.block_on(async {
        let mut s = server
            .subscribe(Request::new("subscription { ticks(count: 2) }"))
            .await
            .expect("stream");
        let mut out = Vec::new();
        while let Some(resp) = s.next().await {
            out.push(resp.to_json_string());
        }
        out
    });
    assert_eq!(
        events,
        vec![
            r#"{"data":{"ticks":"ev:app:4"}}"#,
            r#"{"data":{"ticks":"ev:app:5"}}"#,
        ]
    );
}

#[test]
fn unified_closure_inference_fields_and_streams() {
    use artemis_server::stream;

    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query {
            syncVal(x: Int!): Int!
            asyncVal(x: Int!): Int!
            tryAsyncVal(x: Int!): Int!
            syncStream(n: Int!): [Int!]!
            asyncStream(n: Int!): [Int!]!
            tryAsyncStream(n: Int!): [Int!]!
            item: Item!
        }
        type Mutation {
            mSync(x: Int!): Int!
            mAsync(x: Int!): Int!
            mTryAsync(x: Int!): Int!
            mStream(n: Int!): [Int!]!
        }
        type Item @key(fields: "id") {
            id: ID!
            rSync: String!
            rAsync: String!
            rTryAsync: String!
            rStream: [Int!]!
        }
    "#;

    let server = Server::builder()
        .sdl(sdl)
        .query("syncVal", |ctx| Ok(ctx.arg::<i64>("x")? + 1))
        .query("asyncVal", |ctx| {
            let x = ctx.arg::<i64>("x");
            async move { Ok(x? + 2) }
        })
        .query("tryAsyncVal", |ctx| {
            let x: i64 = ctx.arg("x")?;
            Ok(async move { Ok(x + 3) })
        })
        .query("syncStream", |ctx| {
            Ok(stream::iter(1..=ctx.arg::<i64>("n")?))
        })
        .query("asyncStream", |ctx| {
            let n = ctx.arg::<i64>("n");
            async move { Ok(stream::iter(1..=n?)) }
        })
        .query("tryAsyncStream", |ctx| {
            let n: i64 = ctx.arg("n")?;
            Ok(async move { Ok(stream::iter(1..=n)) })
        })
        .query("item", |_| Ok(Value::object([("id", Value::from("7"))])))
        .mutation("mSync", |ctx| Ok(ctx.arg::<i64>("x")? * 2))
        .mutation("mAsync", |ctx| {
            let x = ctx.arg::<i64>("x");
            async move { Ok(x? * 3) }
        })
        .mutation("mTryAsync", |ctx| {
            let x: i64 = ctx.arg("x")?;
            Ok(async move { Ok(x * 4) })
        })
        .mutation("mStream", |ctx| Ok(stream::iter(1..=ctx.arg::<i64>("n")?)))
        .resolver("Item", "rSync", |ctx| {
            Ok(format!("s:{}", ctx.parent_field::<String>("id")?))
        })
        .resolver("Item", "rAsync", |ctx| {
            let id = ctx.parent_field::<String>("id");
            async move { Ok(format!("a:{}", id?)) }
        })
        .resolver("Item", "rTryAsync", |ctx| {
            let id: String = ctx.parent_field("id")?;
            Ok(async move { Ok(format!("t:{id}")) })
        })
        .resolver("Item", "rStream", |ctx| {
            let id: String = ctx.parent_field("id")?;
            Ok(async move { Ok(stream::iter(vec![i64::try_from(id.len())?])) })
        })
        .entity("Item", |_ctx, rep| Ok(rep.into_value()))
        .build()
        .unwrap();

    assert_eq!(
        data(
            &server,
            Request::new(
                "{ syncVal(x: 1) asyncVal(x: 1) tryAsyncVal(x: 1) syncStream(n: 2) asyncStream(n: 2) tryAsyncStream(n: 2) item { id rSync rAsync rTryAsync rStream } }"
            )
        ),
        r#"{"syncVal":2,"asyncVal":3,"tryAsyncVal":4,"syncStream":[1,2],"asyncStream":[1,2],"tryAsyncStream":[1,2],"item":{"id":"7","rSync":"s:7","rAsync":"a:7","rTryAsync":"t:7","rStream":[1]}}"#
    );
    assert_eq!(
        data(
            &server,
            Request::new("mutation { mSync(x: 2) mAsync(x: 2) mTryAsync(x: 2) mStream(n: 2) }")
        ),
        r#"{"mSync":4,"mAsync":6,"mTryAsync":8,"mStream":[1,2]}"#
    );
}

#[test]
fn unified_closure_inference_subscriptions() {
    use artemis_server::stream;

    let sdl = "
        type Query { ok: Boolean! }
        type Subscription {
            sSync(n: Int!): String!
            sAsync(n: Int!): String!
            sTryAsync(n: Int!): String!
        }
    ";
    let server = Server::builder()
        .sdl(sdl)
        .query("ok", |_| Ok(true))
        .subscription("sSync", |ctx| Ok(stream::iter(0..ctx.arg::<i64>("n")?)))
        .subscription_event("sSync", |ctx| {
            Ok(format!("s:{}", ctx.parent_value().as_i64().unwrap_or(0)))
        })
        .subscription("sAsync", |ctx| {
            let n = ctx.arg::<i64>("n");
            async move { Ok(stream::iter(0..n?)) }
        })
        .subscription_event("sAsync", |ctx| {
            let n = ctx.parent_value().as_i64().unwrap_or(0);
            async move { Ok(format!("a:{n}")) }
        })
        .subscription("sTryAsync", |ctx| {
            let n: i64 = ctx.arg("n")?;
            Ok(async move { Ok(stream::iter(0..n)) })
        })
        .subscription_event("sTryAsync", |ctx| {
            let n = ctx
                .parent_value()
                .as_i64()
                .ok_or_else(|| Error::new("not int"))?;
            Ok(async move { Ok(format!("t:{n}")) })
        })
        .build()
        .unwrap();

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for (field, expected) in [("sSync", "s:0"), ("sAsync", "a:0"), ("sTryAsync", "t:0")] {
        let ev = rt.block_on(async {
            let mut s = server
                .subscribe(Request::new(format!("subscription {{ {field}(n: 1) }}")))
                .await
                .unwrap();
            s.next().await.unwrap().to_json_string()
        });
        assert_eq!(ev, format!(r#"{{"data":{{"{field}":"{expected}"}}}}"#));
    }
}

mod async_fn_helpers {
    use artemis_dataloader::BatchLoader;
    use artemis_server::{
        Ctx, EntityCtx, Error, EventStream, Representation, Value, WithLocal, input_field, stream,
    };

    use super::NameLoader;

    pub(super) struct Prefix(pub(super) &'static str);
    pub(super) struct Tenant(pub(super) &'static str);

    pub(super) struct Helpers;
    impl Helpers {
        pub(super) async fn shout(ctx: &Ctx<'_>) -> Result<String, Error> {
            let prefix = ctx.data::<Prefix>()?;
            let tenant = ctx.local::<Tenant>()?;
            let name = ctx.parent_field_ref::<&str>("name")?;
            std::future::ready(()).await;
            Ok(format!("{}:{}:{}", tenant.0, prefix.0, name.to_uppercase()))
        }
    }

    pub(super) async fn query_user(ctx: &Ctx<'_>) -> Result<WithLocal<Option<Value>>, Error> {
        let id = ctx.arg_ref::<&str>("id")?;
        let loader = ctx.loader::<NameLoader>()?;
        let name = loader.load(id.to_owned()).await?;
        let prefix = ctx.data::<Prefix>()?;
        Ok(WithLocal::new(
            name.map(|name| {
                Value::object([
                    ("id", Value::from(id)),
                    ("name", Value::from(format!("{}{name}", prefix.0))),
                ])
            }),
            Tenant("acme"),
        ))
    }

    pub(super) async fn same_lifetime<'a>(ctx: &'a Ctx<'a>) -> Result<String, Error> {
        let v = ctx.arg_ref::<&str>("v")?;
        std::future::ready(()).await;
        Ok(format!("same:{v}"))
    }

    #[allow(clippy::elidable_lifetime_names)]
    pub(super) async fn distinct_lifetimes<'a, 'b>(ctx: &'a Ctx<'b>) -> Result<String, Error> {
        let v = ctx.arg_ref::<&str>("v")?;
        std::future::ready(()).await;
        Ok(format!("distinct:{v}"))
    }

    pub(super) async fn generic_load<L>(ctx: &Ctx<'_>) -> Result<Option<String>, Error>
    where
        L: BatchLoader<Key = String, Value = String, Error = std::convert::Infallible> + 'static,
    {
        let key = ctx.arg_ref::<&str>("id")?;
        let loader = ctx.loader::<L>()?;
        Ok(loader.load(key.to_owned()).await?)
    }

    pub(super) async fn numbers(
        ctx: &Ctx<'_>,
    ) -> Result<stream::Iter<std::ops::RangeInclusive<i64>>, Error> {
        let to: i64 = ctx.arg("to")?;
        std::future::ready(()).await;
        Ok(stream::iter(1..=to))
    }

    pub(super) async fn impl_stream_numbers(
        ctx: &Ctx<'_>,
    ) -> Result<impl stream::Stream<Item = i64> + Send + use<>, Error> {
        let to: i64 = ctx.arg("to")?;
        let prefix = ctx.data::<Prefix>()?;
        std::future::ready(()).await;
        let offset = i64::try_from(prefix.0.len()).unwrap_or(0);
        Ok(stream::iter((1..=to).map(move |n| n + offset)))
    }

    pub(super) async fn user_tags(ctx: &Ctx<'_>) -> Result<EventStream<String>, Error> {
        let id = ctx.parent_field_ref::<&str>("id")?;
        let prefix = ctx.data::<Prefix>()?;
        std::future::ready(()).await;
        let tags = vec![Ok(format!("{}{id}", prefix.0)), Ok(format!("tag:{id}"))];
        Ok(Box::pin(stream::iter(tags)))
    }

    pub(super) async fn mutate_echo(ctx: &Ctx<'_>) -> Result<String, Error> {
        let msg = ctx.arg_ref::<&str>("msg")?;
        let prefix = ctx.data::<Prefix>()?;
        std::future::ready(()).await;
        Ok(format!("{}{msg}", prefix.0))
    }

    pub(super) async fn mutate_stream(
        ctx: &Ctx<'_>,
    ) -> Result<stream::Iter<std::ops::RangeInclusive<i64>>, Error> {
        let to: i64 = ctx.arg("to")?;
        std::future::ready(()).await;
        Ok(stream::iter(1..=to))
    }

    pub(super) async fn subscribe_ticks(
        ctx: &Ctx<'_>,
    ) -> Result<impl stream::Stream<Item = i64> + Send + use<>, Error> {
        let count: i64 = ctx.arg("count")?;
        let _prefix = ctx.data::<Prefix>()?;
        std::future::ready(()).await;
        Ok(stream::iter(0..count))
    }

    pub(super) async fn tick_event(ctx: &Ctx<'_>) -> Result<String, Error> {
        let n = ctx
            .parent_value()
            .as_i64()
            .ok_or_else(|| Error::new("expected int"))?;
        let prefix = ctx.data::<Prefix>()?;
        let loader = ctx.loader::<NameLoader>()?;
        let name = loader.load(n.to_string()).await?.unwrap_or_default();
        Ok(format!("{}{name}", prefix.0))
    }

    pub(super) async fn resolve_user_entity(
        ctx: &EntityCtx<'_>,
        rep: Representation,
    ) -> Result<Option<Value>, Error> {
        let ty = ctx.type_name();
        let id = input_field::<String>(rep.fields(), ty, "id")?;
        if id == "boom" {
            return Err(Error::new("entity boom"));
        }
        let loader = ctx.loader::<NameLoader>()?;
        let name = loader.load(id.clone()).await?;
        let prefix = ctx.data::<Prefix>()?;
        Ok(name.map(|name| {
            Value::object([
                ("id", Value::from(id.as_str())),
                ("name", Value::from(format!("{}{name}", prefix.0))),
            ])
        }))
    }

    pub(super) async fn resolve_tag_batch(
        ctx: &EntityCtx<'_>,
        reps: Vec<Representation>,
    ) -> Result<Vec<Result<Value, Error>>, Error> {
        let prefix = ctx.data::<Prefix>()?;
        std::future::ready(()).await;
        Ok(reps
            .into_iter()
            .map(|rep| {
                let code = input_field::<String>(rep.fields(), ctx.type_name(), "code")?;
                Ok(Value::object([
                    ("code", Value::from(code.as_str())),
                    ("label", Value::from(format!("{}{code}", prefix.0))),
                ]))
            })
            .collect())
    }
}

#[test]
fn async_fn_resolvers_cover_fields_streams_lifetimes_and_generics() {
    use async_fn_helpers::{
        Helpers, Prefix, distinct_lifetimes, generic_load, impl_stream_numbers, mutate_echo,
        mutate_stream, numbers, query_user, same_lifetime, user_tags,
    };

    let batches = Arc::new(AtomicUsize::new(0));
    let server = Server::builder()
        .sdl(
            "
            type Query {
                user(id: ID!): User
                same(v: String!): String!
                distinct(v: String!): String!
                generic(id: ID!): String
                numbers(to: Int!): [Int!]!
                offsetNumbers(to: Int!): [Int!]!
            }
            type Mutation {
                echo(msg: String!): String!
                streamEcho(to: Int!): [Int!]!
            }
            type User {
                id: ID!
                name: String!
                shout: String!
                tags: [String!]!
            }
            ",
        )
        .incremental_delivery(true)
        .app_data(Prefix("p:"))
        .loader(NameLoader(Arc::clone(&batches)))
        .query_async_fn("user", query_user)
        .query_async_fn("same", same_lifetime)
        .query_async_fn("distinct", distinct_lifetimes)
        .query_async_fn("generic", generic_load::<NameLoader>)
        .query_async_fn("numbers", numbers)
        .query_async_fn("offsetNumbers", impl_stream_numbers)
        .mutation_async_fn("echo", mutate_echo)
        .mutation_async_fn("streamEcho", mutate_stream)
        .resolver_async_fn("User", "shout", Helpers::shout)
        .resolver_async_fn("User", "tags", user_tags)
        .build()
        .unwrap();

    assert_eq!(
        data(
            &server,
            Request::new(
                r#"{
                    user(id: "1") { id name shout tags }
                    same(v: "a")
                    distinct(v: "b")
                    generic(id: "2")
                    numbers(to: 3)
                    offsetNumbers(to: 2)
                }"#
            )
        ),
        r#"{"user":{"id":"1","name":"p:User 1","shout":"acme:p::P:USER 1","tags":["p:1","tag:1"]},"same":"same:a","distinct":"distinct:b","generic":"User 2","numbers":[1,2,3],"offsetNumbers":[3,4]}"#
    );

    assert_eq!(
        data(
            &server,
            Request::new(r#"mutation { echo(msg: "hi") streamEcho(to: 2) }"#)
        ),
        r#"{"echo":"p:hi","streamEcho":[1,2]}"#
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let streamed = rt.block_on(async {
        let mut s = server
            .execute_incremental(Request::new("{ numbers(to: 3) @stream(initialCount: 1) }"))
            .await
            .unwrap();
        let mut payloads = Vec::new();
        while let Some(p) = s.next().await {
            payloads.push(p.to_json_string());
        }
        payloads
    });
    assert_eq!(streamed.len(), 4, "{streamed:?}");
    assert!(streamed[0].contains(r#""numbers":[1]"#), "{}", streamed[0]);
    assert!(
        streamed[3].contains(r#""hasNext":false"#),
        "{}",
        streamed[3]
    );
}

#[test]
fn async_fn_resolvers_cover_subscriptions_and_entities() {
    use async_fn_helpers::{
        Prefix, resolve_tag_batch, resolve_user_entity, subscribe_ticks, tick_event,
    };

    let batches = Arc::new(AtomicUsize::new(0));
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ok: Boolean! }
            type Subscription { ticks(count: Int!): String! }
            type User @key(fields: "id") { id: ID! name: String! }
            type Tag @key(fields: "code") { code: ID! label: String! }
            "#,
        )
        .app_data(Prefix("p:"))
        .loader(NameLoader(Arc::clone(&batches)))
        .query("ok", |_| Ok(true))
        .subscription_async_fn("ticks", subscribe_ticks)
        .subscription_event_async_fn("ticks", tick_event)
        .entity_async_fn("User", resolve_user_entity)
        .entity_batch_async_fn("Tag", resolve_tag_batch)
        .build()
        .unwrap();

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let events = rt.block_on(async {
        let mut s = server
            .subscribe(Request::new("subscription { ticks(count: 2) }"))
            .await
            .unwrap();
        let mut out = Vec::new();
        while let Some(ev) = s.next().await {
            out.push(ev.to_json_string());
        }
        out
    });
    assert_eq!(
        events,
        [
            r#"{"data":{"ticks":"p:User 0"}}"#,
            r#"{"data":{"ticks":"p:User 1"}}"#,
        ]
    );

    let before = batches.load(Ordering::SeqCst);
    let resp = run(
        &server,
        Request::new(
            r#"{ _entities(representations: [
                { __typename: "User", id: "1" },
                { __typename: "User", id: "missing" },
                { __typename: "User", id: "2" },
                { __typename: "User", id: "boom" },
                { __typename: "Tag", code: "x" },
                { __typename: "Tag", code: "y" }
            ]) {
                ... on User { id name }
                ... on Tag { code label }
            } }"#,
        ),
    );
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"id":"1","name":"p:User 1"},null,{"id":"2","name":"p:User 2"},null,{"code":"x","label":"p:x"},{"code":"y","label":"p:y"}]}"#
    );
    assert_eq!(resp.errors.len(), 1, "{:?}", resp.errors);
    assert_eq!(resp.errors[0].message, "entity boom");
    assert_eq!(batches.load(Ordering::SeqCst) - before, 1);
}

#[test]
fn async_fn_verification_detects_duplicates_and_non_list_streams() {
    use artemis_server::{Ctx, stream};

    async fn ok_int(_ctx: &Ctx<'_>) -> Result<i32, Error> {
        Ok(1)
    }

    async fn ok_stream(_ctx: &Ctx<'_>) -> Result<stream::Iter<std::ops::Range<i32>>, Error> {
        Ok(stream::iter(0..2))
    }

    // Duplicate against closure form
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int }")
            .query("a", |_| Ok(1))
            .query_async_fn("a", ok_int),
    );
    assert!(err.to_string().contains("DUPLICATE"), "{err}");

    // Stream-returning `async fn` on a non-list field fails startup verification
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int }")
            .query_async_fn("a", ok_stream),
    );
    assert!(err.to_string().contains("list"), "{err}");
}

mod sync_resolver_helpers {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use artemis_core::{FieldError, ResolveContext};
    use artemis_server::{SyncFieldResolver, Value};

    pub(super) struct ItemLabelResolver {
        pub(super) prefix: String,
        pub(super) calls: AtomicUsize,
    }

    impl SyncFieldResolver for ItemLabelResolver {
        fn resolve_sync(&self, ctx: ResolveContext<'_>) -> Result<Value, FieldError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if ctx.field_def.name == "failSync" {
                return Err(FieldError::new("sync trait failure"));
            }
            let suffix = ctx
                .arg_value("suffix")
                .and_then(Value::as_str)
                .unwrap_or("");
            if let Some(id) = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_str)
            {
                return Ok(Value::String(format!("{}{id}{suffix}", self.prefix)));
            }
            Ok(Value::String(format!("{}root{suffix}", self.prefix)))
        }
    }

    #[derive(Debug)]
    pub(super) struct DomainErr(pub(super) &'static str);
    impl std::fmt::Display for DomainErr {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }
    impl std::error::Error for DomainErr {}

    pub(super) struct AppPrefix(pub(super) &'static str);
}

#[test]
fn sync_resolver_and_sync_resolver_impl_execute_and_satisfy_requirements() {
    use artemis_core::FieldError;
    use artemis_server::Requirements;
    use sync_resolver_helpers::{AppPrefix, DomainErr, ItemLabelResolver};

    let shared_sync = Arc::new(ItemLabelResolver {
        prefix: "sync:".to_owned(),
        calls: AtomicUsize::new(0),
    });

    let server = Server::builder()
        .sdl(
            "
            type Query {
                rootSync(suffix: String!): String!
                items: [Item!]!
                greet(name: String!): String!
                failSync: String
                failClosure: String
            }
            type Item {
                id: ID!
                label(suffix: String = \"\"): String!
                shout: String!
            }
            ",
        )
        .requirements(Requirements::default())
        .app_data(AppPrefix("app:"))
        .map_error(|e: &DomainErr| FieldError::new(format!("mapped:{}", e.0)))
        .sync_resolver_impl("Query", "rootSync", Arc::clone(&shared_sync))
        .sync_resolver_impl("Query", "failSync", Arc::clone(&shared_sync))
        .sync_resolver("Query", "items", |_ctx| {
            Ok(vec![
                Value::object([("id", Value::from("1"))]),
                Value::object([("id", Value::from("2"))]),
                Value::object([("id", Value::from("3"))]),
                Value::object([("id", Value::from("4"))]),
            ])
        })
        .sync_resolver("Query", "greet", |ctx| {
            let prefix = ctx.data::<AppPrefix>()?;
            let name: String = ctx.arg("name")?;
            Ok(format!("{}{name}", prefix.0))
        })
        .sync_resolver("Query", "failClosure", |_ctx| -> Result<String, Error> {
            Err(Error::internal(DomainErr("bad input")))
        })
        .sync_resolver_impl("Item", "label", Arc::clone(&shared_sync))
        .sync_resolver("Item", "shout", |ctx| {
            let id = ctx.parent_field_ref::<&str>("id")?;
            let prefix = ctx.data::<AppPrefix>()?;
            Ok(format!("{}ITEM_{id}", prefix.0))
        })
        .build()
        .expect("sync_resolver and sync_resolver_impl satisfy Requirements::default()");

    let resp = run(
        &server,
        Request::new(
            r##"{
                rootSync(suffix: "!")
                greet(name: "Ada")
                items { id label(suffix: "#") shout }
                failSync
                failClosure
            }"##,
        ),
    );
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"rootSync":"sync:root!","greet":"app:Ada","items":[{"id":"1","label":"sync:1#","shout":"app:ITEM_1"},{"id":"2","label":"sync:2#","shout":"app:ITEM_2"},{"id":"3","label":"sync:3#","shout":"app:ITEM_3"},{"id":"4","label":"sync:4#","shout":"app:ITEM_4"}],"failSync":null,"failClosure":null}"#
    );
    assert_eq!(resp.errors.len(), 2, "{:?}", resp.errors);
    assert_eq!(resp.errors[0].message, "sync trait failure");
    assert_eq!(resp.errors[1].message, "mapped:bad input");
    // rootSync (1) + 4 list items (4) + failSync (1) = 6 invocations on shared Arc.
    assert_eq!(shared_sync.calls.load(Ordering::SeqCst), 6);
}

#[test]
fn sync_resolver_and_sync_resolver_impl_verification_parity() {
    use artemis_core::{FieldError, ResolveContext};
    use artemis_server::{Requirements, SyncFieldResolver};

    struct ConstSync(i64);
    impl SyncFieldResolver for ConstSync {
        fn resolve_sync(&self, _ctx: ResolveContext<'_>) -> Result<Value, FieldError> {
            Ok(Value::Int(self.0))
        }
    }

    // Duplicate between `sync_resolver` and `resolver`.
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int }")
            .resolver("Query", "a", |_| Ok(1))
            .sync_resolver("Query", "a", |_| Ok(2)),
    );
    assert!(err.to_string().contains("DUPLICATE_RESOLVER"), "{err}");

    // Duplicate between `sync_resolver_impl` and `sync_resolver`.
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int }")
            .sync_resolver("Query", "a", |_| Ok(1))
            .sync_resolver_impl("Query", "a", ConstSync(2)),
    );
    assert!(err.to_string().contains("DUPLICATE_RESOLVER"), "{err}");

    // Duplicate between `sync_resolver_impl` and `property_field`.
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int }")
            .sync_resolver_impl("Query", "a", ConstSync(1))
            .property_field("Query", "a"),
    );
    assert!(err.to_string().contains("DUPLICATE_RESOLVER"), "{err}");

    // Unknown field is rejected.
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int }")
            .sync_resolver_impl("Query", "a", ConstSync(1))
            .sync_resolver_impl("Query", "missing", ConstSync(2)),
    );
    assert!(err.to_string().contains("UNKNOWN_FIELD"), "{err}");

    // Root subscription field is rejected.
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int } type Subscription { ticks: Int }")
            .sync_resolver("Query", "a", |_| Ok(1))
            .sync_resolver_impl("Subscription", "ticks", ConstSync(1)),
    );
    assert!(
        err.to_string().contains("RESOLVER_ON_SUBSCRIPTION_FIELD"),
        "{err}"
    );

    // FilteredRequirements works identically with `sync_resolver` / `sync_resolver_impl`.
    let server = Server::builder()
        .sdl("type Query { owned: Int ignored(x: Int): Int }")
        .requirements(Requirements::default().ignore_field_when(|_, f| f.name == "ignored"))
        .sync_resolver_impl("Query", "owned", ConstSync(7))
        .build()
        .expect("filtered requirements satisfied");
    assert_eq!(data(&server, Request::new("{ owned }")), r#"{"owned":7}"#);
}

mod detached_resolver_helpers {
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Verify `DetachedCoreFieldResolver` can be implemented using only
    // `artemis_server` re-exports (no direct `artemis_core` import needed).
    use artemis_server::{
        DetachedCoreFieldResolver, FieldError, ResolveContext, ResolveFuture, Value,
    };

    pub(super) struct CacheOrAsyncResolver {
        pub(super) prefix: String,
        pub(super) calls: AtomicUsize,
    }

    impl DetachedCoreFieldResolver for CacheOrAsyncResolver {
        fn resolve_detached<'a>(&'a self, ctx: ResolveContext<'_>) -> ResolveFuture<'a> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let name = ctx.field_def.name.as_str();
            if name == "failSync" {
                return ResolveFuture::ready_value(Err(FieldError::new("detached sync error")));
            }
            if name == "failAsync" {
                return ResolveFuture::pending_value(async move {
                    tokio::task::yield_now().await;
                    Err(FieldError::new(format!("{}async error", self.prefix)))
                });
            }
            let key = ctx
                .arg_value("key")
                .and_then(Value::as_str)
                .or_else(|| {
                    ctx.parent
                        .as_object()
                        .and_then(|o| o.get("id"))
                        .and_then(Value::as_str)
                })
                .unwrap_or("root")
                .to_owned();
            if key == "1" || key == "cached" {
                return ResolveFuture::ready_value(Ok(Value::String(format!(
                    "{}ready:{key}",
                    self.prefix
                ))));
            }
            // Borrow `&self` across `.await`.
            ResolveFuture::pending_value(async move {
                tokio::task::yield_now().await;
                Ok(Value::String(format!("{}pending:{key}", self.prefix)))
            })
        }
    }
}

#[test]
fn detached_resolver_impl_executes_sync_and_async_and_satisfies_requirements() {
    use artemis_server::{
        DetachedCoreFieldResolver, DetachedCoreFieldResolverAdapter, Requirements, Value,
    };
    use detached_resolver_helpers::CacheOrAsyncResolver;

    let shared = Arc::new(CacheOrAsyncResolver {
        prefix: "d:".to_owned(),
        calls: AtomicUsize::new(0),
    });
    let dyn_shared: Arc<dyn DetachedCoreFieldResolver> = Arc::clone(&shared) as _;

    let server = Server::builder()
        .sdl(
            "
            type Query {
                rootReady(key: String!): String!
                rootPending(key: String!): String!
                viaAdapter(key: String!): String!
                items: [Item!]!
                failSync: String
                failAsync: String
            }
            type Item {
                id: ID!
                label: String!
            }
            ",
        )
        .requirements(Requirements::default())
        .detached_resolver_impl("Query", "rootReady", Arc::clone(&shared))
        .detached_resolver_impl("Query", "rootPending", Arc::clone(&dyn_shared))
        .resolver_impl(
            "Query",
            "viaAdapter",
            DetachedCoreFieldResolverAdapter(Arc::clone(&shared)),
        )
        .sync_resolver("Query", "items", |_| {
            Ok(vec![
                Value::object([("id", Value::from("1"))]),
                Value::object([("id", Value::from("2"))]),
                Value::object([("id", Value::from("3"))]),
            ])
        })
        .detached_resolver_impl("Item", "label", Arc::clone(&shared))
        .detached_resolver_impl("Query", "failSync", Arc::clone(&shared))
        .detached_resolver_impl(
            "Query",
            "failAsync",
            CacheOrAsyncResolver {
                prefix: "owned:".to_owned(),
                calls: AtomicUsize::new(0),
            },
        )
        .build()
        .expect("detached_resolver_impl satisfies Requirements::default()");

    let resp = run(
        &server,
        Request::new(
            r#"{
                rootReady(key: "cached")
                rootPending(key: "slow")
                viaAdapter(key: "adapted")
                items { id label }
                failSync
                failAsync
            }"#,
        ),
    );
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"rootReady":"d:ready:cached","rootPending":"d:pending:slow","viaAdapter":"d:pending:adapted","items":[{"id":"1","label":"d:ready:1"},{"id":"2","label":"d:pending:2"},{"id":"3","label":"d:pending:3"}],"failSync":null,"failAsync":null}"#
    );
    let msgs: Vec<&str> = resp.errors.iter().map(|e| e.message.as_str()).collect();
    assert_eq!(msgs, vec!["detached sync error", "owned:async error"]);
    // rootReady (1) + rootPending (1) + viaAdapter (1) + 3 items (3) + failSync (1) = 7.
    assert_eq!(shared.calls.load(Ordering::SeqCst), 7);
}

#[test]
fn detached_resolver_impl_verification_parity() {
    use artemis_server::{
        DetachedCoreFieldResolver, Requirements, ResolveContext, ResolveFuture, SyncFieldResolver,
    };

    struct ConstDetached(i64);
    impl DetachedCoreFieldResolver for ConstDetached {
        fn resolve_detached<'a>(&'a self, _ctx: ResolveContext<'_>) -> ResolveFuture<'a> {
            ResolveFuture::ready_value(Ok(Value::Int(self.0)))
        }
    }

    struct ConstSync(i64);
    impl SyncFieldResolver for ConstSync {
        fn resolve_sync(
            &self,
            _ctx: ResolveContext<'_>,
        ) -> Result<Value, artemis_server::FieldError> {
            Ok(Value::Int(self.0))
        }
    }

    // Duplicate between `detached_resolver_impl` and `resolver`.
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int }")
            .resolver("Query", "a", |_| Ok(1))
            .detached_resolver_impl("Query", "a", ConstDetached(2)),
    );
    assert!(err.to_string().contains("DUPLICATE_RESOLVER"), "{err}");

    // Duplicate between `detached_resolver_impl` and `sync_resolver_impl`.
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int }")
            .sync_resolver_impl("Query", "a", ConstSync(1))
            .detached_resolver_impl("Query", "a", ConstDetached(2)),
    );
    assert!(err.to_string().contains("DUPLICATE_RESOLVER"), "{err}");

    // Duplicate between `detached_resolver_impl` and `property_field`.
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int }")
            .detached_resolver_impl("Query", "a", ConstDetached(1))
            .property_field("Query", "a"),
    );
    assert!(err.to_string().contains("DUPLICATE_RESOLVER"), "{err}");

    // Unknown field is rejected.
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int }")
            .detached_resolver_impl("Query", "a", ConstDetached(1))
            .detached_resolver_impl("Query", "missing", ConstDetached(2)),
    );
    assert!(err.to_string().contains("UNKNOWN_FIELD"), "{err}");

    // Root subscription field is rejected.
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int } type Subscription { ticks: Int }")
            .detached_resolver_impl("Query", "a", ConstDetached(1))
            .detached_resolver_impl("Subscription", "ticks", ConstDetached(1)),
    );
    assert!(
        err.to_string().contains("RESOLVER_ON_SUBSCRIPTION_FIELD"),
        "{err}"
    );

    // FilteredRequirements works identically with `detached_resolver_impl`.
    let server = Server::builder()
        .sdl("type Query { owned: Int ignored(x: Int): Int }")
        .requirements(Requirements::default().ignore_field_when(|_, f| f.name == "ignored"))
        .detached_resolver_impl("Query", "owned", ConstDetached(9))
        .build()
        .expect("filtered requirements satisfied");
    assert_eq!(data(&server, Request::new("{ owned }")), r#"{"owned":9}"#);
}
