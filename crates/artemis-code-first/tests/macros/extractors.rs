//! Focused code-first integration tests for `#[extract]` and `ContextData`:
//! verifies that extractor parameters never leak into generated SDL (checked via
//! parsed AST) and work across code-first `#[object]`, `#[object(complex)]`
//! with a `&self` receiver, `#[graphql(stream)]`, `#[object(subscription)]`,
//! and `#[entity]` / `#[entity(batch)]`.
//!
//! Exhaustive `#[extract]` / `FromRequestCtx` / error-mapping matrices live in
//! `artemis-schema-first/tests/suite/extractors.rs`.

use artemis_code_first::{
    ContextData, FederationVersion, FromRequestCtx, Id, RequestCtx, Schema, SimpleObject,
    impl_from_request_ctx, object,
};
use artemis_server::stream::{Stream, iter};
use artemis_server::{Error, OrderedMap, Request, Server, Value};
use artemis_test::block_on;

use crate::{assert_field_sig, defined_type_names, parse_sdl};

struct Market(&'static str);

/// Unified extractor implementing `FromRequestCtx` directly (no bridge macro).
#[derive(Clone, Debug)]
struct MarketCtx(String);

impl FromRequestCtx for MarketCtx {
    fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
        ctx.data_opt::<Market>()
            .map(|m| Self(m.0.to_owned()))
            .ok_or_else(|| Error::new("missing market"))
    }
}

/// Bridged extractor verifying `impl_from_request_ctx!` re-export works here.
#[derive(Clone, Debug)]
struct RegionTag(&'static str);

impl FromRequestCtx for RegionTag {
    fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
        Ok(Self(ctx.data::<Market>()?.0))
    }
}
impl_from_request_ctx!(RegionTag);

#[derive(SimpleObject, Clone)]
#[graphql(complex, key = "id")]
struct Product {
    id: Id,
}

#[object(complex)]
impl Product {
    fn label(&self, #[extract] market: MarketCtx, #[extract] tag: RegionTag) -> String {
        format!("{}@{}:{}", self.id.as_str(), market.0, tag.0)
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

#[derive(SimpleObject, Clone)]
#[graphql(complex, key = "id")]
struct BatchProduct {
    id: Id,
}

#[object(complex)]
impl BatchProduct {
    #[entity(batch)]
    async fn resolve_batch(
        #[field("id")] ids: Vec<Id>,
        #[extract] market: Option<MarketCtx>,
    ) -> Vec<BatchProduct> {
        tokio::task::yield_now().await;
        let suffix = market.map_or("none".to_owned(), |m| m.0);
        ids.into_iter()
            .map(|id| BatchProduct {
                id: Id::from(format!("{}-{suffix}", id.as_str())),
            })
            .collect()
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

#[test]
fn code_first_extractors_never_leak_into_sdl_and_execute_across_all_sites() {
    let schema = Schema::builder()
        .federation(FederationVersion::V2_7)
        .query(Query)
        .subscription(Subscription)
        .register_type::<BatchProduct>()
        .build();

    let doc = parse_sdl(&schema.to_sdl());
    let types = defined_type_names(&doc);
    for forbidden in ["MarketCtx", "RegionTag", "ContextData"] {
        assert!(
            !types.contains(&forbidden),
            "leaked type `{forbidden}`: {types:?}"
        );
    }
    assert_field_sig(&doc, "Query", "product", &[("id", "ID!")], "Product!");
    assert_field_sig(&doc, "Query", "market", &[], "String!");
    assert_field_sig(&doc, "Query", "dataMarket", &[], "String");
    assert_field_sig(&doc, "Query", "markets", &[], "[String!]!");
    assert_field_sig(&doc, "Product", "label", &[], "String!");
    assert_field_sig(&doc, "Product", "asyncLabel", &[], "String!");
    assert_field_sig(&doc, "Subscription", "marketTicks", &[], "String!");

    let server = Server::builder()
        .incremental_delivery(true)
        .register(schema)
        .build()
        .expect("server");

    let mut vars = OrderedMap::new();
    vars.insert(
        "reps".to_owned(),
        Value::List(vec![
            Value::object([
                ("__typename", Value::from("Product")),
                ("id", Value::from("p")),
            ]),
            Value::object([
                ("__typename", Value::from("BatchProduct")),
                ("id", Value::from("b")),
            ]),
        ]),
    );
    let resp = block_on(
        server.execute(
            Request::new(
                r#"query($reps: [_Any!]!) {
                    market
                    dataMarket
                    markets
                    product(id: "p") { label asyncLabel }
                    _entities(representations: $reps) {
                        ... on Product { id }
                        ... on BatchProduct { id }
                    }
                }"#,
            )
            .variables(vars)
            .data(Market("EU")),
        ),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"market":"EU","dataMarket":"EU","markets":["EU-1","EU-2"],"product":{"label":"p@EU:EU","asyncLabel":"p@EU/EU"},"_entities":[{"id":"p-EU"},{"id":"b-EU"}]}"#
    );

    // Without request data: optional extractor & ContextData fall back; required fails.
    let missing = block_on(server.execute(Request::new(
        r#"{ dataMarket product(id: "p") { asyncLabel } }"#,
    )));
    assert!(missing.errors.is_empty(), "{:?}", missing.errors);
    assert_eq!(
        missing.data.unwrap().to_json_string(),
        r#"{"dataMarket":null,"product":{"asyncLabel":"p@none/?"}}"#
    );
    let err = block_on(server.execute(Request::new("{ market }")));
    assert_eq!(err.errors.len(), 1, "{:?}", err.errors);
    assert_eq!(err.errors[0].message, "missing market");

    // Subscription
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
}
