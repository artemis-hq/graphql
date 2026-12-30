//! Integration tests for `#[extract]` (`FromCtx` / `FromEntityCtx`) and
//! `ContextData` parameters in `artemis-code-first` (`#[object]`,
//! `#[object(complex)]` with a `&self` parent receiver, `#[object(subscription)]`,
//! `#[graphql(stream)]`, and `#[entity]`).

use artemis_code_first::{
    ContextData, FederationVersion, FromCtx, FromEntityCtx, Id, Schema, SimpleObject, object,
};
use artemis_server::stream::{Stream, iter};
use artemis_server::{Ctx, EntityCtx, Error, OrderedMap, Request, Server, Value};

use artemis_test::block_on;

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

#[test]
#[allow(clippy::too_many_lines)]
fn code_first_from_request_ctx_without_bridge_macro_and_custom_opt() {
    use artemis_code_first::{FromRequestCtx, RequestCtx, impl_from_request_ctx};
    use artemis_server::{FieldError, codes};

    struct RawToken(&'static str);

    #[derive(Debug)]
    struct InvalidToken;

    impl std::fmt::Display for InvalidToken {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("invalid token")
        }
    }

    impl std::error::Error for InvalidToken {}

    /// Unified extractor implementing only `FromRequestCtx` (no bridge macro).
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct ReqAuth(String);

    impl FromRequestCtx for ReqAuth {
        fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
            Self::from_request_ctx_opt(ctx)?
                .ok_or_else(|| Error::new("auth required").with_code(codes::UNAUTHENTICATED))
        }

        fn from_request_ctx_opt(ctx: &impl RequestCtx) -> Result<Option<Self>, Error> {
            let Some(tok) = ctx.data_opt::<RawToken>() else {
                return Ok(None);
            };
            let Some(user) = tok.0.strip_prefix("ok:") else {
                return Err(InvalidToken.into());
            };
            Ok(Some(Self(user.to_owned())))
        }
    }

    /// Bridged type confirming `impl_from_request_ctx!` re-export works in
    /// `artemis-code-first` without ambiguity.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct ReqLabel(&'static str);

    impl FromRequestCtx for ReqLabel {
        fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
            Ok(Self(ctx.data::<Market>()?.0))
        }
    }
    impl_from_request_ctx!(ReqLabel);

    #[derive(SimpleObject, Clone)]
    #[graphql(complex, key = "id")]
    struct Item {
        id: Id,
    }

    #[object(complex)]
    impl Item {
        fn tag(&self, #[extract] auth: ReqAuth, #[extract] label: ReqLabel) -> String {
            format!("{}:{}:{}", self.id.as_str(), auth.0, label.0)
        }

        async fn opt_tag(&self, #[extract] auth: Option<ReqAuth>) -> String {
            tokio::task::yield_now().await;
            format!(
                "{}:{}",
                self.id.as_str(),
                auth.map_or("anon".to_owned(), |a| a.0)
            )
        }

        #[entity]
        async fn resolve_item(
            id: Id,
            #[extract] auth: Option<ReqAuth>,
            #[extract] label: ReqLabel,
        ) -> Item {
            tokio::task::yield_now().await;
            let who = auth.map_or("anon".to_owned(), |a| a.0);
            Item {
                id: Id::from(format!("{}:{who}:{}", id.as_str(), label.0)),
            }
        }
    }

    #[derive(SimpleObject, Clone)]
    #[graphql(complex, key = "id")]
    struct BatchItem {
        id: Id,
    }

    #[object(complex)]
    impl BatchItem {
        #[entity(batch)]
        async fn resolve_batch(
            #[field("id")] ids: Vec<Id>,
            #[extract] auth: Option<ReqAuth>,
            #[extract] label: ReqLabel,
        ) -> Vec<BatchItem> {
            tokio::task::yield_now().await;
            let who = auth.map_or("anon".to_owned(), |a| a.0);
            ids.into_iter()
                .map(|id| BatchItem {
                    id: Id::from(format!("{}:{who}:{}", id.as_str(), label.0)),
                })
                .collect()
        }
    }

    struct Q;

    #[object]
    impl Q {
        fn item(id: Id) -> Item {
            Item { id }
        }

        async fn who(#[extract] auth: ReqAuth) -> String {
            tokio::task::yield_now().await;
            auth.0
        }

        async fn maybe_who(#[extract] auth: Option<ReqAuth>) -> Option<String> {
            tokio::task::yield_now().await;
            auth.map(|a| a.0)
        }
    }

    struct Sub;

    #[object(subscription)]
    impl Sub {
        fn auth_ticks(
            #[extract] auth: ReqAuth,
            #[extract] label: ReqLabel,
        ) -> impl Stream<Item = String> + Send + 'static {
            iter([format!("{}:{}", auth.0, label.0)])
        }
    }

    let schema = Schema::builder()
        .federation(FederationVersion::V2_7)
        .query(Q)
        .subscription(Sub)
        .register_type::<BatchItem>()
        .build();
    let server = Server::builder()
        .map_error(|e: &InvalidToken| {
            FieldError::new(e.to_string())
                .with_extension("code", Value::from(codes::UNAUTHENTICATED))
        })
        .register(schema)
        .build()
        .expect("server");

    let mut vars = OrderedMap::new();
    vars.insert(
        "reps".to_owned(),
        Value::List(vec![
            Value::object([
                ("__typename", Value::from("Item")),
                ("id", Value::from("i1")),
            ]),
            Value::object([
                ("__typename", Value::from("BatchItem")),
                ("id", Value::from("b1")),
            ]),
        ]),
    );
    let q = r#"query($reps: [_Any!]!) {
        who
        maybeWho
        item(id: "x") { tag optTag }
        _entities(representations: $reps) {
            ... on Item { id }
            ... on BatchItem { id }
        }
    }"#;

    let ok = block_on(
        server.execute(
            Request::new(q)
                .variables(vars.clone())
                .data(Market("US"))
                .data(RawToken("ok:ada")),
        ),
    );
    assert!(ok.errors.is_empty(), "{:?}", ok.errors);
    assert_eq!(
        ok.data.unwrap().to_json_string(),
        r#"{"who":"ada","maybeWho":"ada","item":{"tag":"x:ada:US","optTag":"x:ada"},"_entities":[{"id":"i1:ada:US"},{"id":"b1:ada:US"}]}"#
    );

    // Malformed token propagates custom from_request_ctx_opt error across
    // query, complex field, single entity, and batch entity.
    let bad = block_on(
        server.execute(
            Request::new(
                r#"query($reps: [_Any!]!) {
                    maybeWho
                    item(id: "x") { optTag }
                    _entities(representations: $reps) {
                        ... on Item { id }
                        ... on BatchItem { id }
                    }
                }"#,
            )
            .variables(vars)
            .data(Market("US"))
            .data(RawToken("nope")),
        ),
    );
    assert_eq!(bad.errors.len(), 4, "{:?}", bad.errors);
    for err in &bad.errors {
        assert_eq!(err.message, "invalid token");
        assert_eq!(
            err.extensions.get("code"),
            Some(&Value::from(codes::UNAUTHENTICATED))
        );
    }

    // Subscription
    let events: Vec<String> = block_on(async {
        let mut sub = server
            .subscribe(
                Request::new("subscription { authTicks }")
                    .data(Market("DE"))
                    .data(RawToken("ok:lin")),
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
    assert_eq!(events, [r#"{"authTicks":"lin:DE"}"#]);
}
