//! Integration tests for `#[extract]` (`FromCtx`, `FromEntityCtx`) and
//! `ContextData` in `artemis-schema-first` macros: sync and `async fn`
//! resolvers, `&self` methods, `Result` error propagation and short-circuiting,
//! `Option<T>` default & custom `from_ctx_opt` handling, subscriptions, list
//! streams, federation entities, and `ContextData` request/app data access.

#![allow(clippy::unnecessary_wraps)]

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_schema_first::resolvers;
use artemis_server::stream::{Stream, iter};
use artemis_server::{
    ContextData, Ctx, EntityCtx, Error, FieldError, FromCtx, FromEntityCtx, OrderedMap, Request,
    Server, Value, codes,
};

fn block_on<F: std::future::Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(fut)
}

#[derive(Clone, Debug)]
struct AppTag(&'static str);

#[derive(Clone, Debug)]
struct RequestHeaders {
    market: Option<String>,
    token: Option<String>,
}

/// Simple extractor using the default `from_ctx_opt` (any error -> `Ok(None)`).
#[derive(Clone, Debug, PartialEq, Eq)]
struct MarketContext {
    market: String,
    app: &'static str,
}

impl FromCtx for MarketContext {
    fn from_ctx(ctx: &Ctx<'_>) -> Result<Self, Error> {
        let app = ctx.data::<AppTag>()?.0;
        let market = ctx
            .data_opt::<RequestHeaders>()
            .and_then(|h| h.market.clone())
            .ok_or_else(|| {
                Error::new("missing x-market header").with_code(codes::BAD_USER_INPUT)
            })?;
        Ok(Self { market, app })
    }
}

impl FromEntityCtx for MarketContext {
    fn from_entity_ctx(ctx: &EntityCtx<'_>) -> Result<Self, Error> {
        let app = ctx.data::<AppTag>()?.0;
        let market = ctx
            .data_opt::<RequestHeaders>()
            .and_then(|h| h.market.clone())
            .ok_or_else(|| {
                Error::new("missing x-market header").with_code(codes::BAD_USER_INPUT)
            })?;
        Ok(Self { market, app })
    }
}

/// Custom domain error mapped via `ServerBuilder::map_error`.
#[derive(Debug)]
struct InvalidTokenError;

impl fmt::Display for InvalidTokenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid bearer token")
    }
}

impl std::error::Error for InvalidTokenError {}

/// Extractor that overrides `from_ctx_opt` so absence yields `Ok(None)` while a
/// malformed token still surfaces `Err(InvalidTokenError)`!
#[derive(Clone, Debug, PartialEq, Eq)]
struct AuthUser {
    name: String,
}

impl AuthUser {
    fn parse(headers: Option<&RequestHeaders>) -> Result<Option<Self>, Error> {
        let Some(token) = headers.and_then(|h| h.token.as_deref()) else {
            return Ok(None);
        };
        let Some(name) = token.strip_prefix("valid:") else {
            return Err(InvalidTokenError.into());
        };
        Ok(Some(Self {
            name: name.to_owned(),
        }))
    }
}

impl FromCtx for AuthUser {
    fn from_ctx(ctx: &Ctx<'_>) -> Result<Self, Error> {
        Self::from_ctx_opt(ctx)?
            .ok_or_else(|| Error::new("authentication required").with_code(codes::UNAUTHENTICATED))
    }

    fn from_ctx_opt(ctx: &Ctx<'_>) -> Result<Option<Self>, Error> {
        Self::parse(ctx.data_opt::<RequestHeaders>())
    }
}

impl FromEntityCtx for AuthUser {
    fn from_entity_ctx(ctx: &EntityCtx<'_>) -> Result<Self, Error> {
        Self::from_entity_ctx_opt(ctx)?
            .ok_or_else(|| Error::new("authentication required").with_code(codes::UNAUTHENTICATED))
    }

    fn from_entity_ctx_opt(ctx: &EntityCtx<'_>) -> Result<Option<Self>, Error> {
        Self::parse(ctx.data_opt::<RequestHeaders>())
    }
}

fn format_from_data(data: &ContextData) -> String {
    let app = data.data_arc_opt::<AppTag>().map_or("-", |t| t.0);
    let market = data
        .data_opt::<RequestHeaders>()
        .and_then(|h| h.market.as_deref())
        .unwrap_or("none");
    let trace = data
        .request_extensions()
        .and_then(|e| e.get("trace"))
        .and_then(Value::as_str)
        .unwrap_or("-");
    format!("{app}:{market}:{trace}")
}

struct Api {
    async_body_calls: Arc<AtomicUsize>,
}

#[resolvers]
impl Api {
    #[query]
    fn sync_market(#[extract] market: MarketContext) -> String {
        format!("{}:{}", market.app, market.market)
    }

    #[query]
    async fn async_market(&self, #[extract] market: MarketContext) -> String {
        self.async_body_calls.fetch_add(1, Ordering::SeqCst);
        tokio::task::yield_now().await;
        format!("{}:{}", market.app, market.market)
    }

    #[query]
    async fn async_free_market(#[extract] market: MarketContext, suffix: String) -> String {
        tokio::task::yield_now().await;
        format!("{}:{}:{suffix}", market.app, market.market)
    }

    #[query]
    fn sync_opt_market(#[extract] market: Option<MarketContext>) -> Option<String> {
        market.map(|m| m.market)
    }

    #[query]
    async fn async_opt_market(#[extract] market: Option<MarketContext>) -> Option<String> {
        tokio::task::yield_now().await;
        market.map(|m| m.market)
    }

    #[query]
    async fn auth_required(#[extract] user: AuthUser) -> String {
        tokio::task::yield_now().await;
        user.name
    }

    #[query]
    async fn auth_optional(#[extract] user: Option<AuthUser>) -> Option<String> {
        tokio::task::yield_now().await;
        user.map(|u| u.name)
    }

    #[query]
    fn sync_with_moved_ctx(ctx: Ctx<'_>, #[extract] market: MarketContext) -> String {
        let app = ctx.data_opt::<AppTag>().map_or("-", |t| t.0);
        format!("{app}:{}", market.market)
    }

    #[query]
    async fn data_bare(data: ContextData) -> String {
        tokio::task::yield_now().await;
        format_from_data(&data)
    }

    #[query]
    async fn data_attr(#[data] data: ContextData) -> String {
        tokio::task::yield_now().await;
        format_from_data(&data)
    }

    #[query]
    async fn data_extracted(#[extract] data: ContextData) -> String {
        tokio::task::yield_now().await;
        format_from_data(&data)
    }

    #[query(stream)]
    async fn market_stream(
        #[extract] market: MarketContext,
    ) -> impl Stream<Item = String> + Send + 'static {
        tokio::task::yield_now().await;
        iter([
            format!("{}-1", market.market),
            format!("{}-2", market.market),
        ])
    }

    #[subscription]
    async fn market_events(
        #[extract] market: MarketContext,
        data: ContextData,
    ) -> impl Stream<Item = String> + Send + 'static {
        tokio::task::yield_now().await;
        let app = data.data_opt::<AppTag>().map_or("-", |t| t.0);
        iter([format!("{app}:{}:ev", market.market)])
    }

    #[entity(Item)]
    async fn resolve_item(
        id: String,
        #[extract] market: MarketContext,
        #[extract] user: Option<AuthUser>,
    ) -> Value {
        tokio::task::yield_now().await;
        let who = user.map_or_else(|| "anon".to_owned(), |u| u.name);
        Value::object([
            ("id", Value::from(id)),
            ("info", Value::from(format!("{}:{who}", market.market))),
        ])
    }

    #[entity(BatchItem, batch)]
    async fn resolve_batch(
        #[field("id")] ids: Vec<String>,
        #[extract] market: MarketContext,
        data: ContextData,
    ) -> Vec<Value> {
        tokio::task::yield_now().await;
        let app = data.data_opt::<AppTag>().map_or("-", |t| t.0);
        ids.into_iter()
            .map(|id| {
                Value::object([
                    ("id", Value::from(id)),
                    ("info", Value::from(format!("{app}:{}", market.market))),
                ])
            })
            .collect()
    }
}

const SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
    type Query {
        syncMarket: String
        asyncMarket: String
        asyncFreeMarket(suffix: String!): String
        syncOptMarket: String
        asyncOptMarket: String
        authRequired: String
        authOptional: String
        syncWithMovedCtx: String
        dataBare: String!
        dataAttr: String!
        dataExtracted: String!
        marketStream: [String!]!
    }
    type Subscription {
        marketEvents: String!
    }
    type Item @key(fields: "id") {
        id: ID!
        info: String!
    }
    type BatchItem @key(fields: "id") {
        id: ID!
        info: String!
    }
"#;

fn build_server() -> (Server, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = Server::builder()
        .sdl(SDL)
        .app_data(AppTag("prod"))
        .map_error(|e: &InvalidTokenError| {
            FieldError::new(e.to_string())
                .with_extension("code", Value::from(codes::UNAUTHENTICATED))
        })
        .register(Api {
            async_body_calls: Arc::clone(&calls),
        })
        .build()
        .expect("server builds");
    (server, calls)
}

#[test]
fn extractors_work_identically_in_sync_and_async_resolvers() {
    let (server, calls) = build_server();
    let req = Request::new(
        r#"{
            syncMarket
            asyncMarket
            asyncFreeMarket(suffix: "ok")
            syncOptMarket
            asyncOptMarket
            syncWithMovedCtx
            marketStream
        }"#,
    )
    .data(RequestHeaders {
        market: Some("EU".into()),
        token: None,
    });
    let resp = block_on(server.execute(req));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"syncMarket":"prod:EU","asyncMarket":"prod:EU","asyncFreeMarket":"prod:EU:ok","syncOptMarket":"EU","asyncOptMarket":"EU","syncWithMovedCtx":"prod:EU","marketStream":["EU-1","EU-2"]}"#
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn extractor_errors_propagate_and_short_circuit_async_body() {
    let (server, calls) = build_server();

    // Missing RequestHeaders: `MarketContext::from_ctx` returns Err(BAD_USER_INPUT),
    // short-circuiting BEFORE `asyncMarket` body executes!
    let resp = block_on(server.execute(Request::new(
        "{ syncMarket asyncMarket syncOptMarket asyncOptMarket }",
    )));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(resp.errors.len(), 2);
    for err in &resp.errors {
        assert_eq!(err.message, "missing x-market header");
        assert_eq!(
            err.extensions.get("code"),
            Some(&Value::from(codes::BAD_USER_INPUT))
        );
    }
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"syncMarket":null,"asyncMarket":null,"syncOptMarket":null,"asyncOptMarket":null}"#
    );
}

#[test]
fn custom_from_ctx_opt_distinguishes_absent_from_invalid() {
    let (server, _) = build_server();

    // 1. No token: `authOptional` succeeds with `null`, `authRequired` fails with UNAUTHENTICATED.
    let no_token = block_on(server.execute(Request::new("{ authRequired authOptional }")));
    assert_eq!(no_token.errors.len(), 1);
    assert_eq!(no_token.errors[0].message, "authentication required");
    assert_eq!(
        no_token.errors[0].extensions.get("code"),
        Some(&Value::from(codes::UNAUTHENTICATED))
    );
    assert_eq!(
        no_token.data.unwrap().to_json_string(),
        r#"{"authRequired":null,"authOptional":null}"#
    );

    // 2. Malformed token: BOTH `authRequired` and `authOptional` fail with mapped `InvalidTokenError`.
    let bad_token = block_on(
        server.execute(
            Request::new("{ authRequired authOptional }").data(RequestHeaders {
                market: None,
                token: Some("garbage".into()),
            }),
        ),
    );
    assert_eq!(bad_token.errors.len(), 2);
    for err in &bad_token.errors {
        assert_eq!(err.message, "invalid bearer token");
        assert_eq!(
            err.extensions.get("code"),
            Some(&Value::from(codes::UNAUTHENTICATED))
        );
    }

    // 3. Valid token: both resolve cleanly.
    let ok = block_on(
        server.execute(
            Request::new("{ authRequired authOptional }").data(RequestHeaders {
                market: None,
                token: Some("valid:ada".into()),
            }),
        ),
    );
    assert!(ok.errors.is_empty(), "{:?}", ok.errors);
    assert_eq!(
        ok.data.unwrap().to_json_string(),
        r#"{"authRequired":"ada","authOptional":"ada"}"#
    );
}

#[test]
fn context_data_works_bare_with_data_attr_and_with_extract_attr() {
    let (server, _) = build_server();
    let mut exts = OrderedMap::new();
    exts.insert("trace".to_owned(), Value::from("t-42"));
    let req = Request::new("{ dataBare dataAttr dataExtracted }")
        .data(RequestHeaders {
            market: Some("JP".into()),
            token: None,
        })
        .extensions(exts);
    let resp = block_on(server.execute(req));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"dataBare":"prod:JP:t-42","dataAttr":"prod:JP:t-42","dataExtracted":"prod:JP:t-42"}"#
    );
}

#[test]
fn extractors_work_in_subscriptions_and_entities() {
    let (server, _) = build_server();

    // Subscription
    let sub_events: Vec<String> = block_on(async {
        let mut stream = server
            .subscribe(
                Request::new("subscription { marketEvents }").data(RequestHeaders {
                    market: Some("CA".into()),
                    token: None,
                }),
            )
            .await
            .expect("subscribed");
        let mut out = Vec::new();
        while let Some(resp) = stream.next().await {
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);
            out.push(resp.data.unwrap().to_json_string());
        }
        out
    });
    assert_eq!(sub_events, [r#"{"marketEvents":"prod:CA:ev"}"#]);

    // Single + batch entities
    let entities_query = r#"{
        _entities(representations: [
            { __typename: "Item", id: "1" },
            { __typename: "BatchItem", id: "2" },
            { __typename: "BatchItem", id: "3" }
        ]) {
            ... on Item { id info }
            ... on BatchItem { id info }
        }
    }"#;
    let resp = block_on(
        server.execute(Request::new(entities_query).data(RequestHeaders {
            market: Some("UK".into()),
            token: Some("valid:grace".into()),
        })),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"id":"1","info":"UK:grace"},{"id":"2","info":"prod:UK"},{"id":"3","info":"prod:UK"}]}"#
    );

    // Missing headers propagate entity extractor errors cleanly.
    let err_resp = block_on(server.execute(Request::new(
        r#"{ _entities(representations: [{ __typename: "Item", id: "1" }]) { ... on Item { id info } } }"#,
    )));
    assert_eq!(err_resp.errors.len(), 1);
    assert_eq!(err_resp.errors[0].message, "missing x-market header");
}
