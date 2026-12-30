//! GraphQL-over-HTTP transport for Artemis on [axum].
//!
//! Serves an [`artemis_server::Server`] following the [GraphQL-over-HTTP]
//! specification draft:
//!
//! - **POST** with an `application/json` body
//!   (`{"query", "operationName", "variables", "extensions"}`) and **GET**
//!   (or **HEAD**, answered as GET without content) with the same
//!   parameters in the query string (`variables` and `extensions`
//!   JSON-encoded). Mutations over GET are refused with
//!   `405 Method Not Allowed`.
//! - **Content negotiation** between `application/graphql-response+json`
//!   and legacy `application/json` ([`ResponseFormat`]), plus
//!   `text/event-stream` (feature `sse`, see [Subscriptions](#subscriptions))
//!   and `multipart/mixed` (see [`GraphQL`]'s incremental delivery
//!   section). A response with
//!   `data` is `200` in the negotiated type; a request error (unparsable or
//!   invalid document, unknown operation, variables that fail coercion —
//!   the response has no `data`) is `400` under both, labelled
//!   `application/graphql-response+json` (the draft answers legacy clients
//!   in `application/json` only for 2xx responses).
//! - **Well-formed errors** for requests that never reach execution
//!   ([`GraphQLRejection`]): malformed JSON, a missing `query`, ill-typed
//!   parameters (`400`), unsupported methods (`405`), unacceptable `Accept`
//!   (`406`), oversized bodies (`413`, configurable), unsupported
//!   `Content-Type` (`415`).
//!
//! Each request goes through one explicit lifecycle (negotiation, method,
//! parameters, context hook, execution), whose transition and reply tables
//! are model-checked (`spec/` in this crate's sources); the order of those
//! steps decides which failure is reported when several apply.
//!
//! Request bodies are decoded with `artemis-core`'s JSON decoder
//! ([`artemis_core::json`]) and responses encoded with its serializer; there
//! is no serde in the stack.
//!
//! # Two ways in
//!
//! [`GraphQL`] is a ready-made [`tower::Service`] you mount at any path
//! with [`axum::Router::route_service`]; a [context hook](GraphQL::context)
//! builds per-request data (auth, headers, tenant) from the HTTP request
//! parts, so `artemis-server` never learns about HTTP. Layers compose:
//! [`GraphQL::and_context`] appends hooks that borrow the parts and
//! [`GraphQL::and_on_response`] appends outbound response hooks, each run in
//! registration order:
//!
//! ```
//! use artemis_axum::GraphQL;
//! use artemis_server::Server;
//! use axum::Router;
//! use tower::ServiceExt;
//!
//! struct Locale(String);
//!
//! let server = Server::builder()
//!     .sdl("type Query { greeting: String! }")
//!     .query("greeting", |ctx| {
//!         Ok(match ctx.data_opt::<Locale>().map(|l| l.0.as_str()) {
//!             Some("fr") => "Bonjour",
//!             _ => "Hello",
//!         })
//!     })
//!     .build()
//!     .expect("valid server");
//!
//! let graphql = GraphQL::new(server).context(|parts, request| {
//!     let locale = parts.headers.get("accept-language").and_then(|v| v.to_str().ok());
//!     Ok(request.data(Locale(locale.unwrap_or("en").to_owned())))
//! });
//! let app: Router = Router::new().route_service("/graphql", graphql);
//!
//! // Serve it with `axum::serve(listener, app)`; here, call it in process.
//! let request = axum::http::Request::post("/graphql")
//!     .header("content-type", "application/json")
//!     .header("accept", "application/graphql-response+json")
//!     .header("accept-language", "fr")
//!     .body(axum::body::Body::from(r#"{"query":"{ greeting }"}"#))
//!     .unwrap();
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! let response = rt.block_on(app.oneshot(request)).unwrap();
//! assert_eq!(response.status(), 200);
//! assert_eq!(
//!     response.headers()["content-type"],
//!     "application/graphql-response+json; charset=utf-8"
//! );
//! ```
//!
//! For full control — axum extractors for auth or state, custom routing —
//! write your own handler with the [`GraphQLRequest`] extractor and return a
//! [`GraphQLResponse`] (see [`GraphQLRequest`] for an example).
//!
//! # The `GraphiQL` IDE
//!
//! With the `graphiql` cargo feature (off by default), [`GraphQL`] serves
//! the `GraphiQL` IDE to browsers that open the endpoint, and the `graphiql`
//! module provides the page for mounting elsewhere.
//!
//! # Subscriptions
//!
//! `artemis-server` executes subscriptions as streams
//! (`Server::subscribe`); this crate carries them over two transports,
//! each a cargo feature:
//!
//! - **Server-Sent Events** (feature `sse`, on by default): the
//!   [`GraphQL`] service answers a request whose `Accept` lists
//!   `text/event-stream` with a `200 text/event-stream` response in the
//!   [GraphQL over SSE] protocol's *distinct connections* mode: one `next`
//!   event per result, then `complete`, with keep-alive comments
//!   ([`GraphQL::sse_keep_alive`]). Any operation can be streamed (a query
//!   or mutation is one `next`); dropping the connection drops the stream,
//!   and a [`Shutdown`] given to [`GraphQL::shutdown`] ends
//!   every stream with `complete` (and every `multipart/mixed` response
//!   with its close delimiter) so that a graceful server shutdown can
//!   finish. Only an exact `text/event-stream` range selects it, so other clients
//!   are unaffected; [`GraphQL::sse`] turns it off. Single connection mode
//!   is not implemented.
//! - **WebSocket** (feature `ws`, off by default like axum's own): mount
//!   `ws::GraphQLWs` at its own route. It speaks
//!   [`graphql-transport-ws`][graphql-ws], with an init hook that builds
//!   per-connection data from the `connection_init` payload and the upgrade
//!   request, keep-alive pings, limits, graceful shutdown and a documented
//!   backpressure policy (see the `ws` module).
//!
//! ```
//! # #[cfg(feature = "sse")] {
//! use artemis_axum::GraphQL;
//! use artemis_server::Server;
//! use tower::ServiceExt;
//!
//! let server = Server::builder()
//!     .sdl("type Query { a: Int } type Subscription { count: Int! }")
//!     .query("a", |_| Ok(1))
//!     .subscription("count", |_| Ok(artemis_server::stream::iter(0..2_i64)))
//!     .build()
//!     .expect("valid server");
//! let request = axum::http::Request::post("/graphql")
//!     .header("content-type", "application/json")
//!     .header("accept", "text/event-stream")
//!     .body(axum::body::Body::from(r#"{"query":"subscription { count }"}"#))
//!     .unwrap();
//! let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
//! let body = rt.block_on(async {
//!     let response = GraphQL::new(server).oneshot(request).await.unwrap();
//!     assert_eq!(response.headers()["content-type"], "text/event-stream; charset=utf-8");
//!     axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap()
//! });
//! assert_eq!(
//!     body,
//!     ":\n\n\
//!      event: next\ndata: {\"data\":{\"count\":0}}\n\n\
//!      event: next\ndata: {\"data\":{\"count\":1}}\n\n\
//!      event: complete\ndata:\n\n"
//! );
//! # }
//! ```
//!
//! Without a streaming transport (`sse(false)`, or an `Accept` without
//! `text/event-stream`) a subscription sent over `POST` or `GET` is answered
//! at once with a request error (`400`, `application/graphql-response+json`,
//! message `artemis_core::executor::SUBSCRIPTION_NEEDS_STREAM_MESSAGE`): `Server::execute`
//! refuses it before any subscribe resolver runs.
//!
//! # Incremental delivery
//!
//! With `ServerBuilder::incremental_delivery(true)` on the server, a query
//! or mutation using `@defer` or `@stream` is answered with a
//! `multipart/mixed` body when its `Accept` lists `multipart/mixed`
//! ([`GraphQL::multipart`], on by default), with one `next` event per
//! payload over SSE, and with the complete, merged result otherwise (see
//! [`GraphQL`]).
//!
//! [axum]: https://docs.rs/axum
//! [GraphQL-over-HTTP]: https://graphql.github.io/graphql-over-http/draft/
//! [GraphQL over SSE]: https://github.com/enisdenjo/graphql-sse/blob/master/PROTOCOL.md
//! [graphql-ws]: https://github.com/enisdenjo/graphql-ws/blob/master/PROTOCOL.md

mod extract;
mod format;
mod frame_buf;
#[cfg(feature = "graphiql")]
pub mod graphiql;
mod hook;
mod lifecycle;
mod multipart;
mod params;
mod rejection;
mod response;
mod service;
mod shutdown;
#[cfg(feature = "sse")]
mod sse;
mod timer;
#[cfg(feature = "ws")]
pub mod ws;

pub use extract::{GraphQLRequest, federated_tracing_request};
pub use format::{APPLICATION_JSON, GRAPHQL_RESPONSE_JSON, ResponseFormat};
pub use hook::{ContextOutput, marker};
pub use rejection::GraphQLRejection;
pub use response::{GraphQLResponse, ResponseSerializeMetrics};
#[cfg(feature = "sse")]
pub use service::DEFAULT_SSE_KEEP_ALIVE;
pub use service::{DEFAULT_BODY_LIMIT, GraphQL, GraphQLFuture};
pub use shutdown::Shutdown;
pub use timer::TokioTimer;
