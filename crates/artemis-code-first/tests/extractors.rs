//! Integration tests for `#[extract]` (`FromCtx` / `FromEntityCtx`) and
//! `ContextData` parameters in `artemis-code-first` (`#[object]`,
//! `#[object(complex)]` with a `&self` parent receiver, `#[object(subscription)]`,
//! `#[graphql(stream)]`, and `#[entity]`).

use artemis_code_first::{
    ContextData, FederationVersion, FromCtx, FromEntityCtx, Id, Schema, SimpleObject, object,
};
use artemis_server::stream::{Stream, iter};
use artemis_server::{Ctx, EntityCtx, Error, OrderedMap, Request, Server, Value};

fn block_on<F: std::future::Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(fut)
}

/// Request-scoped input the extractor reads.
struct Market(&'static str);

/// Owned domain context produced by the extractor.
#[derive(Clone, Debug)]
struct MarketCtx(String);

impl MarketCtx {
    fn from_data(market: Option<&Market>) -> Result<Self, Error> {
        market
            .map(|m| Self(m.0.to_owned()))
            .ok_or_else(|| Error::new("missing market"))
    }
}

impl FromCtx for MarketCtx {
    fn from_ctx(ctx: &Ctx<'_>) -> Result<Self, Error> {
        Self::from_data(ctx.data_opt::<Market>())
    }
}

impl FromEntityCtx for MarketCtx {
    fn from_entity_ctx(ctx: &EntityCtx<'_>) -> Result<Self, Error> {
        Self::from_data(ctx.data_opt::<Market>())
    }
}

#[derive(SimpleObject, Clone)]
#[graphql(complex, key = "id")]
struct Product {
    id: Id,
}

#[object(complex)]
impl Product {
    fn label(&self, #[extract] market: MarketCtx) -> String {
        format!("{}@{}", self.id.as_str(), market.0)
    }

    async fn async_label(&self, #[extract] market: Option<MarketCtx>, data: ContextData) -> String {
        tokio::task::yield_now().await;
        let fallback = data.data_opt::<Market>().map_or("?", |m| m.0);
        let market = market.map_or_else(|| "none".to_owned(), |m| m.0);
        format!("{}@{market}/{fallback}", self.id.as_str())
    }

    #[entity]
    async fn resolve_product(id: Id, #[extract] market: MarketCtx) -> Product {
        tokio::task::yield_now().await;
        Product {
            id: Id::from(format!("{}-{}", id.as_str(), market.0)),
        }
    }
}

struct Query;

#[object]
impl Query {
    fn product(id: Id) -> Product {
        Product { id }
    }

    async fn market(#[extract] market: MarketCtx) -> String {
        tokio::task::yield_now().await;
        market.0
    }

    async fn maybe_market(#[extract] market: Option<MarketCtx>) -> Option<String> {
        tokio::task::yield_now().await;
        market.map(|m| m.0)
    }

    fn data_market(#[data] data: ContextData) -> Option<String> {
        data.data_opt::<Market>().map(|m| m.0.to_owned())
    }

    #[graphql(stream)]
    fn markets(#[extract] market: MarketCtx) -> impl Stream<Item = String> + Send + 'static {
        iter([format!("{}-1", market.0), format!("{}-2", market.0)])
    }
}

struct Subscription;

#[object(subscription)]
impl Subscription {
    fn market_ticks(#[extract] market: MarketCtx) -> impl Stream<Item = String> + Send + 'static {
        iter([format!("{}:tick", market.0)])
    }
}

fn server() -> Server {
    let schema = Schema::builder()
        .federation(FederationVersion::V2_7)
        .query(Query)
        .subscription(Subscription)
        .build();
    let sdl = schema.to_sdl();
    // Extractor and `ContextData` parameters never become GraphQL arguments.
    assert!(!sdl.contains("MarketCtx"), "{sdl}");
    assert!(!sdl.contains("ContextData"), "{sdl}");
    assert!(sdl.contains("market: String!"), "{sdl}");
    assert!(sdl.contains("label: String!"), "{sdl}");
    Server::builder()
        .incremental_delivery(true)
        .register(schema)
        .build()
        .expect("server")
}

#[test]
fn code_first_extractors_in_objects_complex_fields_streams_and_entities() {
    let server = server();
    let resp = block_on(
        server.execute(
            Request::new(
                r#"{
                    market
                    maybeMarket
                    dataMarket
                    markets
                    product(id: "p") { label asyncLabel }
                }"#,
            )
            .data(Market("EU")),
        ),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"market":"EU","maybeMarket":"EU","dataMarket":"EU","markets":["EU-1","EU-2"],"product":{"label":"p@EU","asyncLabel":"p@EU/EU"}}"#
    );

    // Without the request data the required extractor fails, the optional one
    // yields `None`.
    let resp = block_on(server.execute(Request::new(
        r#"{ maybeMarket dataMarket product(id: "p") { asyncLabel } }"#,
    )));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"maybeMarket":null,"dataMarket":null,"product":{"asyncLabel":"p@none/?"}}"#
    );
    let resp = block_on(server.execute(Request::new("{ market }")));
    assert_eq!(resp.errors.len(), 1, "{:?}", resp.errors);
    assert_eq!(resp.errors[0].message, "missing market");
}

#[test]
fn code_first_extractors_in_subscriptions_and_entities() {
    let server = server();
    let events: Vec<String> = block_on(async {
        let mut sub = server
            .subscribe(Request::new("subscription { marketTicks }").data(Market("JP")))
            .await
            .expect("subscribe");
        let mut out = Vec::new();
        while let Some(r) = sub.next().await {
            assert!(r.errors.is_empty(), "{:?}", r.errors);
            out.push(r.data.unwrap().to_json_string());
        }
        out
    });
    assert_eq!(events, [r#"{"marketTicks":"JP:tick"}"#]);

    let mut vars = OrderedMap::new();
    vars.insert(
        "reps".to_owned(),
        Value::List(vec![Value::object([
            ("__typename", Value::from("Product")),
            ("id", Value::from("p")),
        ])]),
    );
    let resp = block_on(
        server.execute(
            Request::new(
                "query($reps: [_Any!]!) { _entities(representations: $reps) { ... on Product { id } } }",
            )
            .variables(vars)
            .data(Market("UK")),
        ),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"id":"p-UK"}]}"#
    );
}
