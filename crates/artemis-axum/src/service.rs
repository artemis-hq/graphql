//! [`GraphQL`]: the GraphQL-over-HTTP `tower::Service`.

mod body;
mod context_chain;
mod hooks;

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use artemis_core::{TimeoutBudget, resolve_timeout};
use artemis_server::{Request, Server, persisted_query_not_supported_response};
#[cfg(feature = "graphiql")]
use axum::response::IntoResponse;
use axum::response::Response;
use bytes::Bytes;
use http::request::Parts;
use http::{HeaderMap, Method};

use self::body::{
    decode_post_body, maybe_without_body, parse_content_length, read_body,
    read_body_with_timeout_boxed,
};
use self::context_chain::{RequestParts, resolve_context};
pub(crate) use self::hooks::{
    AsyncBorrowedContextFn, AsyncContextFn, BorrowedContextHook, ContextHook,
};
use self::hooks::{
    BoxError, BoxFuture, ContextHookRegistration, ContextHooks, HookList, HookListRegistration,
    ResponseHook, ResponseHooks, ResponseSerializeHook, ResponseSerializeHooks,
};
use crate::extract::{
    decode_get, early_rejection, federated_tracing_request, finish_decoding, query_event,
};
use crate::hook::{ContextOutput, marker};
use crate::lifecycle::{
    Delivery, Event, Failure, MethodKind, Outcome, Reply, Stage, TimeoutPolicy, negotiate,
};
use crate::params;
use crate::rejection::GraphQLRejection;
use crate::response::{ResponseSerializeMetrics, reclaim_headers};

/// The default request body limit: 2 MiB (axum's default as well).
pub const DEFAULT_BODY_LIMIT: usize = 2 * 1024 * 1024;

/// The default interval of the keep-alive comments of an event stream
/// ([`GraphQL::sse_keep_alive`]): 12 seconds, the `graphql-sse` reference
/// server's.
#[cfg(feature = "sse")]
pub const DEFAULT_SSE_KEEP_ALIVE: std::time::Duration = std::time::Duration::from_secs(12);

#[derive(Clone)]
pub(crate) struct GraphQLConfig {
    pub(crate) server: Server,
    pub(crate) body_limit: usize,
    pub(crate) timeout: Option<Duration>,
    pub(crate) context: ContextHooks,
    pub(crate) on_response: ResponseHooks,
    pub(crate) on_response_serialized: ResponseSerializeHooks,
    #[cfg(feature = "graphiql")]
    pub(crate) graphiql: bool,
    pub(crate) multipart: bool,
    #[cfg(feature = "sse")]
    pub(crate) sse: bool,
    #[cfg(feature = "sse")]
    pub(crate) sse_keep_alive: Option<std::time::Duration>,
    pub(crate) shutdown: Option<crate::Shutdown>,
}

impl GraphQLConfig {
    #[inline]
    pub(crate) fn timeout_policy(&self) -> TimeoutPolicy {
        TimeoutPolicy {
            endpoint: self.timeout,
            server: self.server.timeout(),
        }
    }
}

/// A GraphQL-over-HTTP endpoint for an [`artemis_server::Server`], as a
/// [`tower::Service`] you mount at any path:
///
/// ```
/// use artemis_axum::GraphQL;
/// use artemis_server::Server;
/// use axum::Router;
///
/// struct UserId(String);
///
/// let server = Server::builder()
///     .sdl("type Query { me: String }")
///     .query("me", |ctx| Ok(ctx.data_opt::<UserId>().map(|u| u.0.clone())))
///     .build()
///     .unwrap();
///
/// let graphql = GraphQL::new(server)
///     .body_limit(64 * 1024)
///     // Runs for every request after it is decoded, before execution.
///     .context(|parts, request| {
///         Ok(match parts.headers.get("x-user-id").and_then(|v| v.to_str().ok()) {
///             Some(id) => request.data(UserId(id.to_owned())),
///             None => request,
///         })
///     });
///
/// let app: Router = Router::new().route_service("/graphql", graphql);
/// # let _ = app;
/// ```
///
/// For each request it:
///
/// 1. negotiates the response from `Accept` (the `GraphiQL` page, with the
///    `graphiql` feature, for a GET without `query` that prefers
///    `text/html`; else [`ResponseFormat::negotiate`](crate::ResponseFormat::negotiate); `406` if neither
///    `application/graphql-response+json` nor `application/json` is
///    acceptable);
/// 2. decodes the parameters: GET and HEAD from the query string (a
///    mutation is rejected with `405` and `Allow: POST`), POST from an
///    `application/json` body (`415` for another `Content-Type`, `413`
///    over [`GraphQL::body_limit`]); other methods get `405` with
///    `Allow: GET, HEAD, POST`; malformed JSON, a missing `query` or
///    ill-typed `variables` / `operationName` / `extensions` get `400`;
/// 3. runs the context hooks, if any ([`GraphQL::and_context`] hooks in
///    registration order, then the [`GraphQL::context`] hook), which can
///    attach request data from the HTTP request parts or reject the request;
/// 4. executes on the server and encodes the response
///    ([`GraphQLResponse`](crate::GraphQLResponse)): `200` in the negotiated media type with
///    `data`, `400` in `application/graphql-response+json` without (a
///    request error).
///
/// The first step that fails decides the response. Rejections are
/// labelled `application/graphql-response+json` (a `406`,
/// `application/json`); a HEAD request gets GET's status and headers
/// without content. Cloning is cheap (reference-counted).
///
/// # Server-Sent Events
///
/// With the `sse` feature (on by default), a request whose `Accept` lists
/// `text/event-stream` exactly, at least as high as the GraphQL JSON types,
/// is answered with an event stream (GraphQL over SSE, distinct connections
/// mode): any operation — a subscription streams one `next` event per
/// event, a query or mutation one — then a `complete` event. The request is
/// decoded, checked and hooked exactly as above (a malformed request is
/// still a `4xx` with a JSON error body, a mutation over GET still `405`);
/// a GraphQL request error (unparsable or invalid document, unknown
/// operation, variables, a refused subscription) is a `200` event stream
/// with one `next` carrying it, as the protocol requires. Disconnecting
/// cancels the operation (its response stream is dropped with the
/// response body). [`GraphQL::sse`] turns it off; `*/*` and other
/// wildcards never select it, so other clients are unaffected.
///
/// ```
/// # #[cfg(feature = "sse")] {
/// use artemis_axum::GraphQL;
/// use artemis_server::{Server, stream};
/// use http_body_util::BodyExt;
/// use tower::ServiceExt;
///
/// let server = Server::builder()
///     .sdl("type Query { a: Int } type Subscription { ticks: Int! }")
///     .query("a", |_| Ok(1))
///     .subscription("ticks", |_| Ok(stream::iter(0..2)))
///     .build()
///     .unwrap();
///
/// let request = axum::http::Request::post("/graphql")
///     .header("content-type", "application/json")
///     .header("accept", "text/event-stream")
///     .body(axum::body::Body::from(r#"{"query":"subscription { ticks }"}"#))
///     .unwrap();
/// let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
/// let body = rt.block_on(async {
///     let response = GraphQL::new(server).oneshot(request).await.unwrap();
///     assert_eq!(response.headers()["content-type"], "text/event-stream; charset=utf-8");
///     response.into_body().collect().await.unwrap().to_bytes()
/// });
/// assert_eq!(
///     body,
///     ":\n\n\
///      event: next\ndata: {\"data\":{\"ticks\":0}}\n\n\
///      event: next\ndata: {\"data\":{\"ticks\":1}}\n\n\
///      event: complete\ndata:\n\n"
/// );
/// # }
/// ```
///
/// # Incremental delivery (`@defer` and `@stream`)
///
/// With a server that enables
/// [incremental delivery](artemis_server::ServerBuilder::incremental_delivery):
///
/// - a query or mutation whose `Accept` lists `multipart/mixed` exactly, at
///   least as high as the GraphQL JSON types (and above
///   `text/event-stream`, which wins ties), is answered with
///   `200 multipart/mixed; boundary="-"`: the initial result and every
///   subsequent payload as one part each (incremental delivery over HTTP;
///   Apollo Client and Relay send such an `Accept`). A request error is a
///   single `400` GraphQL response, as without multipart; a subscription
///   operation is one ([`artemis_server::Server::execute_incremental`]
///   does not run subscriptions: use SSE or WebSocket). Disconnecting
///   cancels all pending deferred and streamed work. [`GraphQL::multipart`]
///   turns it off.
/// - over SSE (and WebSocket, `artemis_axum::ws`), each payload is one
///   `next` message.
/// - any other `Accept` (`application/json`, `*/*`, …) gets the complete,
///   merged result in one response: a client that cannot read a stream
///   still gets everything, without the directives' effect on timing.
#[derive(Clone)]
pub struct GraphQL {
    config: Arc<GraphQLConfig>,
}

impl fmt::Debug for GraphQL {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let c = &self.config;
        let mut s = f.debug_struct("GraphQL");
        s.field("server", &c.server)
            .field("body_limit", &c.body_limit)
            .field("timeout", &c.timeout)
            .field("context", &!c.context.is_empty())
            .field("on_response", &!c.on_response.is_empty())
            .field(
                "on_response_serialized",
                &!c.on_response_serialized.is_empty(),
            )
            .field("multipart", &c.multipart)
            .field("shutdown", &c.shutdown.is_some());
        #[cfg(feature = "graphiql")]
        s.field("graphiql", &c.graphiql);
        #[cfg(feature = "sse")]
        s.field("sse", &c.sse)
            .field("sse_keep_alive", &c.sse_keep_alive);
        s.finish()
    }
}

impl GraphQL {
    /// An endpoint for `server` with the default body limit and no context
    /// hook.
    pub fn new(server: Server) -> Self {
        Self {
            config: Arc::new(GraphQLConfig {
                server,
                body_limit: DEFAULT_BODY_LIMIT,
                timeout: None,
                context: ContextHooks::None,
                on_response: HookList::None,
                on_response_serialized: HookList::None,
                #[cfg(feature = "graphiql")]
                graphiql: true,
                multipart: true,
                #[cfg(feature = "sse")]
                sse: true,
                #[cfg(feature = "sse")]
                sse_keep_alive: Some(DEFAULT_SSE_KEEP_ALIVE),
                shutdown: None,
            }),
        }
    }

    fn with(mut self, f: impl FnOnce(&mut GraphQLConfig)) -> Self {
        f(Arc::make_mut(&mut self.config));
        self
    }

    /// The server requests are executed on.
    pub fn server(&self) -> &Server {
        &self.config.server
    }

    /// Set the maximum POST body size in bytes (default
    /// [`DEFAULT_BODY_LIMIT`]); larger bodies get `413 Payload Too Large`.
    #[must_use]
    pub fn body_limit(self, limit: usize) -> Self {
        self.with(|c| c.body_limit = limit)
    }

    /// Set a per-endpoint HTTP request timeout (default `None`: inherits
    /// [`Server::timeout`]).
    ///
    /// When a timeout is active (either configured here or on [`Server`]), the
    /// deadline starts as soon as the HTTP request arrives and is shared across
    /// reading the POST body (`408 Request Timeout` on expiry), running the
    /// async context hooks (`504 Gateway Timeout`, without opening any stream or
    /// running the response hooks), and executing the operation
    /// (`504 Gateway Timeout` for single responses and pre-stream
    /// `multipart/mixed`; terminal `hasNext: false` timeout payload for
    /// in-flight `multipart/mixed` streams; a `200 text/event-stream` `next`
    /// error event followed by `complete` for SSE requests). A context hook may
    /// tighten the timeout on the returned [`Request`], but replacing the
    /// request cannot drop or loosen the active endpoint or server budget.
    ///
    /// Pass `None` to fall back to [`Server::timeout`].
    #[must_use]
    pub fn timeout(self, timeout: Option<Duration>) -> Self {
        self.with(|c| c.timeout = timeout)
    }

    /// Set a context hook, synchronous or asynchronous. It receives the
    /// HTTP request [`Parts`] (method, URI, headers, and extensions set by
    /// earlier middleware — e.g. an authenticated user) by value and the
    /// decoded [`artemis_server::Request`], and returns either:
    ///
    /// - `Result<Request, Response>` synchronously (zero future boxing or
    ///   per-request allocation), or
    /// - a `Send + 'static` future resolving to `Result<Request, Response>`
    ///   (for lookups that await, like validating a token remotely; because
    ///   `parts` is owned it may be used across `.await`).
    ///
    /// Returning `Ok(request)` proceeds to execution with any attached
    /// request data ([`artemis_server::Request::data`]); returning
    /// `Err(response)` sends that HTTP response instead (e.g. `401`).
    ///
    /// Calling `context` **replaces the whole context hook chain**: the hook
    /// set by an earlier `context` call *and* every hook appended with
    /// [`GraphQL::and_context`] before it are discarded. To compose several
    /// hooks, call `context` first (or not at all) and append the others with
    /// [`GraphQL::and_context`]; the `context` hook then always runs **last**,
    /// after every `and_context` hook (see the *Execution order* section of
    /// [`GraphQL::and_context`]):
    ///
    /// | Registration                          | Hooks run per request |
    /// |---------------------------------------|-----------------------|
    /// | `.context(a).context(b)`              | `b`                   |
    /// | `.context(a).and_context(b)`          | `b`, then `a`         |
    /// | `.and_context(a).context(b)`          | `b` (`a` is dropped)  |
    ///
    ///
    /// ```
    /// # use artemis_axum::GraphQL;
    /// # use artemis_server::Server;
    /// use axum::http::StatusCode;
    /// use axum::response::IntoResponse;
    ///
    /// struct User(String);
    ///
    /// async fn verify(token: &str) -> Option<User> {
    ///     (token == "Bearer secret").then(|| User("ada".into()))
    /// }
    ///
    /// # let server = Server::builder().sdl("type Query { a: Int }").query("a", |_| Ok(1)).build().unwrap();
    /// // Synchronous hook (no future boxed).
    /// let sync_graphql = GraphQL::new(server.clone()).context(|parts, request| {
    ///     Ok(match parts.headers.get("x-user").and_then(|v| v.to_str().ok()) {
    ///         Some(name) => request.data(User(name.to_owned())),
    ///         None => request,
    ///     })
    /// });
    ///
    /// // Asynchronous hook: same method and parameter shape, async body.
    /// let async_graphql = GraphQL::new(server).context(|parts, request| async move {
    ///     let token = parts.headers.get("authorization").and_then(|v| v.to_str().ok());
    ///     match token {
    ///         None => Ok(request),
    ///         Some(token) => match verify(token).await {
    ///             Some(user) => Ok(request.data(user)),
    ///             None => Err(StatusCode::UNAUTHORIZED.into_response()),
    ///         },
    ///     }
    /// });
    /// # let _ = (sync_graphql, async_graphql);
    /// ```
    #[must_use]
    pub fn context<F, Out, M>(self, hook: F) -> Self
    where
        F: Fn(Parts, Request) -> Out + Send + Sync + 'static,
        Out: ContextOutput<M>,
        M: marker::Sealed,
    {
        let built = Out::into_hook(hook, marker::Token(()));
        self.with(|c| {
            let prev = std::mem::replace(&mut c.context, ContextHooks::None);
            c.context = prev.register(ContextHookRegistration::ReplaceOwned(built.hook));
        })
    }

    /// Append a composable context hook, synchronous or asynchronous, without
    /// replacing previously registered hooks.
    ///
    /// Unlike [`GraphQL::context`], the hook borrows `&Parts` so multiple
    /// layers (for example shared middleware/bootstrap setup plus
    /// application-specific authentication) can inspect HTTP headers, URI, and
    /// extensions without cloning `Parts`. It accepts either:
    ///
    /// - `Result<Request, Response>` synchronously (zero future boxing — if
    ///   all registered hooks are synchronous, the entire chain runs inline
    ///   without allocating any future), or
    /// - a `Send + 'static` future resolving to `Result<Request, Response>`
    ///   (read any needed values from `parts` before entering `async move`).
    ///
    /// # Execution order
    ///
    /// - Hooks registered with `and_context` run strictly in registration
    ///   order, threading the [`Request`] returned by each hook into the next
    ///   one. A hook only starts once the previous one has returned (or its
    ///   future has resolved) `Ok`.
    /// - If any hook returns `Err(response)`, execution short-circuits
    ///   immediately: later context hooks, GraphQL execution, and the response
    ///   hooks ([`GraphQL::on_response`], [`GraphQL::and_on_response`],
    ///   [`GraphQL::on_response_serialized`],
    ///   [`GraphQL::and_on_response_serialized`]) do not run, and `response` is
    ///   sent as is (without content for a `HEAD` request).
    /// - The owned-`Parts` hook set with [`GraphQL::context`], if any, always
    ///   runs **last**, after every `and_context` hook, no matter whether it
    ///   was registered before or after them: it consumes `Parts` by value, so
    ///   nothing can borrow `Parts` after it, and `Parts`, its headers and its
    ///   extensions are never cloned. `.context(a).and_context(b)` therefore
    ///   runs `b`, then `a`.
    /// - Calling [`GraphQL::context`] *after* `and_context` replaces the whole
    ///   chain, including every hook appended here: `.and_context(a).context(b)`
    ///   runs only `b`.
    /// - When a request timeout is active ([`GraphQL::timeout`] or
    ///   [`Server::timeout`]), one shared deadline spans the whole chain: on
    ///   expiry the in-flight hook's future is dropped, later hooks do not run,
    ///   and the request gets `504 Gateway Timeout`. A stricter
    ///   [`Request::timeout`] or [`Request::deadline`] set by one hook starts
    ///   when the next asynchronous hook does, and from then on bounds the rest
    ///   of the chain and the execution: a later hook replacing the request
    ///   cannot reset it, and once it expired no asynchronous hook is started.
    ///   (With no asynchronous hook left, it starts with the execution.)
    ///   Dropping the request
    ///   future (a disconnected client) likewise drops the in-flight hook.
    ///
    /// ```
    /// use artemis_axum::GraphQL;
    /// use artemis_server::Server;
    /// use axum::http::StatusCode;
    /// use axum::response::IntoResponse;
    /// use http::HeaderValue;
    ///
    /// struct Tenant(String);
    /// struct User(String);
    ///
    /// async fn lookup_user(token: Option<String>) -> Option<User> {
    ///     (token.as_deref() == Some("Bearer secret")).then(|| User("ada".into()))
    /// }
    ///
    /// let server = Server::builder()
    ///     .sdl("type Query { whoami: String! }")
    ///     .query("whoami", |ctx| {
    ///         let tenant = ctx.data_opt::<Tenant>().map_or("none", |t| t.0.as_str());
    ///         let user = ctx.data_opt::<User>().map_or("anon", |u| u.0.as_str());
    ///         Ok(format!("{tenant}:{user}"))
    ///     })
    ///     .build()
    ///     .unwrap();
    ///
    /// let graphql = GraphQL::new(server)
    ///     // Layer 1 (synchronous, zero future boxing): attach tenant from header.
    ///     .and_context(|parts, request| {
    ///         let tenant = parts
    ///             .headers
    ///             .get("x-tenant")
    ///             .and_then(|v| v.to_str().ok())
    ///             .unwrap_or("default")
    ///             .to_owned();
    ///         Ok(request.data(Tenant(tenant)))
    ///     })
    ///     // Layer 2 (asynchronous): verify bearer token after extracting header.
    ///     .and_context(|parts, request| {
    ///         let token = parts
    ///             .headers
    ///             .get("authorization")
    ///             .and_then(|v| v.to_str().ok())
    ///             .map(str::to_owned);
    ///         async move {
    ///             match lookup_user(token).await {
    ///                 Some(user) => Ok(request.data(user)),
    ///                 None => Err(StatusCode::UNAUTHORIZED.into_response()),
    ///             }
    ///         }
    ///     })
    ///     // Composable outbound response hooks run in registration order.
    ///     .and_on_response(|_gql, http_resp| {
    ///         http_resp
    ///             .headers_mut()
    ///             .insert("x-layer-1", HeaderValue::from_static("ok"));
    ///     })
    ///     .and_on_response(|gql, http_resp| {
    ///         let label = if gql.is_ok() { "ok" } else { "err" };
    ///         http_resp
    ///             .headers_mut()
    ///             .insert("x-layer-2", HeaderValue::from_static(label));
    ///     });
    /// # let _ = graphql;
    /// ```
    #[must_use]
    pub fn and_context<F, Out, M>(self, hook: F) -> Self
    where
        F: Fn(&Parts, Request) -> Out + Send + Sync + 'static,
        Out: ContextOutput<M>,
        M: marker::Sealed,
    {
        let built = Out::into_borrowed_hook(hook, marker::Token(()));
        self.with(|c| {
            let prev = std::mem::replace(&mut c.context, ContextHooks::None);
            c.context = prev.register(ContextHookRegistration::AppendBorrowed(built.hook));
        })
    }

    /// Set an outbound response hook invoked after GraphQL execution produces
    /// a single HTTP response.
    ///
    /// The hook receives a reference to the executed [`artemis_server::Response`]
    /// (including `data`, `errors`, `extensions`, and `headers`) and a mutable
    /// reference to the outgoing [`axum::response::Response`] after
    /// `response.headers` and transport headers (`Content-Type`, `Allow`,
    /// persisted-operation `Cache-Control`) have been applied.
    ///
    /// Resolvers and instrumentations can emit standard HTTP headers directly
    /// without installing an `on_response` hook via
    /// [`artemis_server::Ctx::set_response_header`] or
    /// [`artemis_server::Response::set_header`]; use `on_response` when you
    /// also need direct access to the outgoing HTTP response (for example to
    /// inspect `extensions`, add headers derived from GraphQL errors, or
    /// adjust status codes). Replaces any previously set response hooks; use
    /// [`GraphQL::and_on_response`] to compose multiple hooks.
    ///
    /// ```
    /// # use artemis_axum::GraphQL;
    /// # use artemis_server::Server;
    /// use http::HeaderValue;
    ///
    /// # let server = Server::builder().sdl("type Query { ok: Boolean! }").query("ok", |_| Ok(true)).build().unwrap();
    /// let graphql = GraphQL::new(server).on_response(|gql, http_resp| {
    ///     if gql.is_ok() {
    ///         http_resp
    ///             .headers_mut()
    ///             .insert("x-graphql-ok", HeaderValue::from_static("1"));
    ///     }
    /// });
    /// # let _ = graphql;
    /// ```
    #[must_use]
    pub fn on_response<F>(self, hook: F) -> Self
    where
        F: Fn(&artemis_server::Response, &mut Response) + Send + Sync + 'static,
    {
        let hook: Arc<ResponseHook> = Arc::new(hook);
        self.with(|c| {
            let prev = std::mem::replace(&mut c.on_response, HookList::None);
            c.on_response = prev.register(HookListRegistration::Replace(hook));
        })
    }

    /// Append an outbound response hook invoked after GraphQL execution
    /// produces a single HTTP response, without replacing previously
    /// registered hooks.
    ///
    /// Hooks registered via [`GraphQL::on_response`] and `and_on_response` run
    /// strictly in registration order, each observing the executed
    /// [`artemis_server::Response`] and mutating the outgoing
    /// [`axum::response::Response`] as left by the hooks before it. Calling
    /// [`GraphQL::on_response`] afterwards replaces all previously registered
    /// response hooks, including those appended here:
    ///
    /// | Registration                                  | Hooks run per response |
    /// |-----------------------------------------------|------------------------|
    /// | `.on_response(a).and_on_response(b)`          | `a`, then `b`          |
    /// | `.and_on_response(a).and_on_response(b)`      | `a`, then `b`          |
    /// | `.and_on_response(a).on_response(b)`          | `b` (`a` is dropped)   |
    ///
    /// Like [`GraphQL::on_response`], the hooks only run for a single
    /// (non-streamed) response produced by execution: not for a request
    /// rejected before execution (a decoding error, a context hook's
    /// `Err(response)`, a context hook timeout), nor for a
    /// `text/event-stream` or `multipart/mixed` stream.
    ///
    /// ```
    /// # use artemis_axum::GraphQL;
    /// # use artemis_server::Server;
    /// use http::HeaderValue;
    ///
    /// # let server = Server::builder().sdl("type Query { ok: Boolean! }").query("ok", |_| Ok(true)).build().unwrap();
    /// let graphql = GraphQL::new(server)
    ///     .and_on_response(|_gql, http_resp| {
    ///         http_resp
    ///             .headers_mut()
    ///             .append("x-hook-order", HeaderValue::from_static("first"));
    ///     })
    ///     .and_on_response(|gql, http_resp| {
    ///         if gql.is_ok() {
    ///             http_resp
    ///                 .headers_mut()
    ///                 .append("x-hook-order", HeaderValue::from_static("second"));
    ///         }
    ///     });
    /// # let _ = graphql;
    /// ```
    #[must_use]
    pub fn and_on_response<F>(self, hook: F) -> Self
    where
        F: Fn(&artemis_server::Response, &mut Response) + Send + Sync + 'static,
    {
        let hook: Arc<ResponseHook> = Arc::new(hook);
        self.with(|c| {
            let prev = std::mem::replace(&mut c.on_response, HookList::None);
            c.on_response = prev.register(HookListRegistration::Append(hook));
        })
    }

    /// Set a hook invoked immediately after a single GraphQL HTTP response body
    /// is encoded to JSON bytes, receiving timing and payload-size metrics
    /// ([`ResponseSerializeMetrics`]).
    ///
    /// When no hook is registered (the default), response encoding takes an
    /// untimed fast path with zero `Instant::now()` syscalls. Replaces any
    /// previously registered serialization hooks; use
    /// [`GraphQL::and_on_response_serialized`] to compose multiple hooks.
    ///
    /// Like [`GraphQL::on_response`], these hooks run only for single
    /// (non-streamed) responses produced by execution — not for pre-execution
    /// rejections, context hook `Err(response)` / timeouts, or
    /// `text/event-stream` / `multipart/mixed` streams. They run before any
    /// [`GraphQL::on_response`] / [`GraphQL::and_on_response`] hooks. The first
    /// hook sees `http_resp.status() == metrics.status`; `metrics` does not
    /// change if a hook then changes the status or body.
    ///
    /// ```
    /// # use artemis_axum::GraphQL;
    /// # use artemis_server::Server;
    /// use http::HeaderValue;
    ///
    /// # let server = Server::builder().sdl("type Query { ok: Boolean! }").query("ok", |_| Ok(true)).build().unwrap();
    /// let graphql = GraphQL::new(server).on_response_serialized(|_gql, metrics, http_resp| {
    ///     http_resp
    ///         .headers_mut()
    ///         .insert("x-encoded-bytes", HeaderValue::from(metrics.encoded_bytes));
    /// });
    /// # let _ = graphql;
    /// ```
    #[must_use]
    pub fn on_response_serialized<F>(self, hook: F) -> Self
    where
        F: Fn(&artemis_server::Response, &ResponseSerializeMetrics, &mut Response)
            + Send
            + Sync
            + 'static,
    {
        let hook: Arc<ResponseSerializeHook> = Arc::new(hook);
        self.with(|c| {
            let prev = std::mem::replace(&mut c.on_response_serialized, HookList::None);
            c.on_response_serialized = prev.register(HookListRegistration::Replace(hook));
        })
    }

    /// Append a response-serialization hook invoked immediately after a single
    /// GraphQL HTTP response body is encoded to JSON bytes, without replacing
    /// previously registered serialization hooks.
    ///
    /// Hooks registered via [`GraphQL::on_response_serialized`] and
    /// `and_on_response_serialized` run strictly in registration order, before
    /// any [`GraphQL::on_response`] / [`GraphQL::and_on_response`] hooks.
    /// Calling [`GraphQL::on_response_serialized`] afterwards replaces all
    /// previously registered serialization hooks, including those appended
    /// here.
    ///
    /// When no serialization hook is registered (the default), response
    /// encoding skips `Instant::now()` entirely.
    ///
    /// ```
    /// # use artemis_axum::GraphQL;
    /// # use artemis_server::Server;
    /// use http::HeaderValue;
    ///
    /// # let server = Server::builder().sdl("type Query { ok: Boolean! }").query("ok", |_| Ok(true)).build().unwrap();
    /// let graphql = GraphQL::new(server)
    ///     .and_on_response_serialized(|_gql, metrics, http_resp| {
    ///         http_resp
    ///             .headers_mut()
    ///             .insert("x-encoded-bytes", HeaderValue::from(metrics.encoded_bytes));
    ///     })
    ///     .and_on_response_serialized(|_gql, metrics, http_resp| {
    ///         let nanos = u64::try_from(metrics.duration.as_nanos()).unwrap_or(u64::MAX);
    ///         http_resp
    ///             .headers_mut()
    ///             .insert("x-serialize-ns", HeaderValue::from(nanos));
    ///     });
    /// # let _ = graphql;
    /// ```
    #[must_use]
    pub fn and_on_response_serialized<F>(self, hook: F) -> Self
    where
        F: Fn(&artemis_server::Response, &ResponseSerializeMetrics, &mut Response)
            + Send
            + Sync
            + 'static,
    {
        let hook: Arc<ResponseSerializeHook> = Arc::new(hook);
        self.with(|c| {
            let prev = std::mem::replace(&mut c.on_response_serialized, HookList::None);
            c.on_response_serialized = prev.register(HookListRegistration::Append(hook));
        })
    }

    /// Serve the `GraphiQL` IDE to browsers: a `GET` (or `HEAD`) with no
    /// `query` parameter whose `Accept` lists `text/html` at least as high
    /// as the GraphQL media types. On by default when the `graphiql`
    /// feature is enabled.
    #[cfg(feature = "graphiql")]
    #[must_use]
    pub fn graphiql(self, enabled: bool) -> Self {
        self.with(|c| c.graphiql = enabled)
    }

    /// Answer queries and mutations whose `Accept` lists `multipart/mixed`
    /// with a multipart response of their incremental delivery payloads
    /// (on by default, see [above](GraphQL#incremental-delivery-defer-and-stream)).
    /// Off, such a request is negotiated as if `multipart/mixed` were not
    /// listed: it gets the complete, merged result in a GraphQL JSON type.
    #[must_use]
    pub fn multipart(self, enabled: bool) -> Self {
        self.with(|c| c.multipart = enabled)
    }

    /// Answer requests that accept `text/event-stream` with an event stream
    /// (GraphQL over SSE; on by default, see [above](GraphQL#server-sent-events)).
    /// Off, such a request is negotiated as if `text/event-stream` were not
    /// listed (`406` if nothing else is acceptable).
    #[cfg(feature = "sse")]
    #[must_use]
    pub fn sse(self, enabled: bool) -> Self {
        self.with(|c| c.sse = enabled)
    }

    /// Send a keep-alive comment (`:`) on an idle event stream every
    /// `interval` (`None`: never; default [`DEFAULT_SSE_KEEP_ALIVE`]), so
    /// proxies do not time it out.
    #[cfg(feature = "sse")]
    #[must_use]
    pub fn sse_keep_alive(self, interval: Option<std::time::Duration>) -> Self {
        self.with(|c| c.sse_keep_alive = interval.filter(|d| !d.is_zero()))
    }

    /// End every event stream (feature `sse`) with a `complete` event, and
    /// every `multipart/mixed` response with its close delimiter, when
    /// `shutdown` is triggered (one opened afterwards ends at once), so that
    /// `axum::serve`'s graceful shutdown, which waits for in-flight
    /// responses, finishes; see [`crate::Shutdown`].
    #[must_use]
    pub fn shutdown(self, shutdown: crate::Shutdown) -> Self {
        self.with(|c| c.shutdown = Some(shutdown))
    }

    /// Whether event streams may be negotiated.
    #[allow(clippy::unused_self)]
    fn event_streams(&self) -> bool {
        #[cfg(feature = "sse")]
        {
            self.config.sse
        }
        #[cfg(not(feature = "sse"))]
        {
            false
        }
    }

    /// Handle one HTTP request.
    ///
    /// The request goes through the explicit lifecycle in
    /// `src/lifecycle.rs` (model-checked by `spec/HttpRequest.tla`): each
    /// step below reports what it observed and the transition table decides
    /// what comes next and what is sent.
    pub async fn handle<B>(&self, request: http::Request<B>) -> Response
    where
        B: http_body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<BoxError>,
    {
        let (parts, body) = request.into_parts();
        let is_head = parts.method == Method::HEAD;
        let prepared = self.prepare_request(parts, body);
        run_prepared(&self.config, prepared, is_head).await
    }

    /// Synchronous prefix of [`GraphQL::handle`]: negotiation, method dispatch,
    /// GET decoding, and POST `Content-Type` + declared `Content-Length` checks.
    ///
    /// Running this before creating any async state machine avoids boxing the
    /// full execution future on early rejections, keeps `Parts` out of the
    /// async state when no context hook or federated tracing needs it, and
    /// eliminates redundant future wrappers in [`tower::Service::call`].
    fn prepare_request<B>(&self, parts: Parts, body: B) -> Prepared<B>
    where
        B: http_body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<BoxError>,
    {
        let budget = self
            .config
            .timeout_policy()
            .effective_timeout()
            .and_then(|t| resolve_timeout(None, Some(t)));
        let method = MethodKind::of(&parts.method);
        let negotiation = negotiate(
            &parts.headers,
            self.page_candidate(method, parts.uri.query()),
            self.event_streams(),
            self.config.multipart,
        );
        let stage = Stage::Received(method).on(Event::Negotiated(negotiation));
        match stage {
            Stage::DecodingQuery(_) => {
                let decoded = decode_get(parts.uri.query(), Some(&self.config.server));
                let Some(event) = query_event(&decoded) else {
                    unreachable!("the check is never pending with a server")
                };
                let stage = stage.on(event);
                match finish_decoding(stage, decoded) {
                    Ok((delivery, params)) => Prepared::Decoded {
                        method,
                        delivery,
                        parts: self.capture_parts(parts),
                        params,
                        budget,
                    },
                    Err(rejection) => Prepared::Ready(
                        rejection.into_response_with_headers(reclaim_headers(parts.headers)),
                    ),
                }
            }
            Stage::CheckingContentType(_) => {
                let checked = params::check_content_type(&parts.headers);
                let stage = stage.on(Event::ContentType(checked.is_ok()));
                if let Err(rejection) = checked {
                    debug_assert_eq!(stage, Stage::Done(Reply::Rejected(rejection.failure())));
                    return Prepared::Ready(
                        rejection.into_response_with_headers(reclaim_headers(parts.headers)),
                    );
                }
                let limit = self.config.body_limit;
                let declared = parse_content_length(&parts.headers);
                if declared.is_some_and(|len| len > limit as u64) {
                    let rejection = GraphQLRejection::payload_too_large(limit);
                    let stage = stage.on(Event::BodyDecoded(Err(rejection.failure())));
                    debug_assert_eq!(stage, Stage::Done(Reply::Rejected(rejection.failure())));
                    return Prepared::Ready(
                        rejection.into_response_with_headers(reclaim_headers(parts.headers)),
                    );
                }
                let Stage::ReadingBody(delivery) = stage else {
                    unreachable!("ContentType(true) always enters ReadingBody: {stage:?}");
                };
                let parts = self.capture_parts(parts);
                Prepared::Post(PreparedPost {
                    delivery,
                    declared,
                    parts,
                    body,
                    budget,
                })
            }
            #[cfg(feature = "graphiql")]
            Stage::Done(Reply::Page) => {
                Prepared::Ready(crate::graphiql::page(None).into_response())
            }
            Stage::Done(reply) => Prepared::Ready(
                early_rejection(reply, &parts.method)
                    .into_response_with_headers(reclaim_headers(parts.headers)),
            ),
            stage => unreachable!("after negotiation: {stage:?}"),
        }
    }

    #[inline]
    fn capture_parts(&self, parts: Parts) -> RequestParts {
        if self.config.context.is_empty() {
            let federated_trace = if self.config.server.has_federated_tracing() {
                federated_tracing_request(&parts.headers)
            } else {
                None
            };
            RequestParts::RecycledHeaders {
                headers: reclaim_headers(parts.headers),
                federated_trace,
            }
        } else {
            RequestParts::Full(Box::new(parts))
        }
    }

    /// Whether the `GraphiQL` page may answer this request (the page is on,
    /// a GET or HEAD whose query string has no `query`); negotiation then
    /// decides whether it does.
    #[allow(clippy::unused_self)]
    fn page_candidate(&self, method: MethodKind, query_string: Option<&str>) -> bool {
        #[cfg(feature = "graphiql")]
        {
            self.config.graphiql
                && method == MethodKind::Safe
                && !query_string.is_some_and(params::has_query_key)
        }
        #[cfg(not(feature = "graphiql"))]
        {
            let _ = (method, query_string);
            false
        }
    }
}

struct PreparedPost<B> {
    delivery: Delivery,
    declared: Option<u64>,
    parts: RequestParts,
    body: B,
    budget: Option<TimeoutBudget>,
}

enum Prepared<B> {
    Ready(Response),
    Post(PreparedPost<B>),
    Decoded {
        method: MethodKind,
        delivery: Delivery,
        parts: RequestParts,
        params: params::Params,
        budget: Option<TimeoutBudget>,
    },
}

/// Read + decode a POST body and run the context hook chain, returning the
/// `Executing` stage, normalized `Request`, and any recycled headers.
async fn decode_and_apply_post<B>(
    config: &Arc<GraphQLConfig>,
    post: PreparedPost<B>,
) -> Result<(Stage, Request, HeaderMap), Response>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let PreparedPost {
        delivery,
        declared,
        parts,
        body,
        budget,
    } = post;
    let body_res = match budget {
        None => read_body(config.body_limit, declared, body).await,
        Some(b) => read_body_with_timeout_boxed(config, declared, body, b).await,
    };
    let (delivery, params) = match decode_post_body(delivery, body_res) {
        Ok(v) => v,
        Err(rejection) => return Err(rejection.into_response_with_headers(parts.into_headers())),
    };
    resolve_context(config, MethodKind::Post, delivery, parts, params, budget).await
}

/// Last step before execution: attach the server's timer and report whether the
/// request needs persisted-query support the server lacks.
///
/// Callers `.await` `Server::execute` themselves instead of sharing an
/// `async fn`: a nested async frame would keep a second copy of the `Request`
/// in every request's boxed future (see `service_futures_stay_flat`).
fn prepare_execution(config: &GraphQLConfig, request: &mut Request) -> bool {
    crate::timer::attach_if_needed(request, &config.server);
    params::unsupported_persisted(request, &config.server)
}

/// Report a single (non-streamed) response and run the response hooks.
fn finish_single(
    config: &GraphQLConfig,
    stage: Stage,
    response: &artemis_server::Response,
    headers: HeaderMap,
) -> Response {
    finish_executed(
        stage.on(Event::of_response(response)),
        response,
        headers,
        config,
    )
}

/// Execute a prepared request for [`GraphQL::handle`].
async fn run_prepared<B>(
    config: &Arc<GraphQLConfig>,
    prepared: Prepared<B>,
    is_head: bool,
) -> Response
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let prepared_exec = match prepared {
        Prepared::Ready(response) => return maybe_without_body(response, is_head),
        Prepared::Post(post) => decode_and_apply_post(config, post).await,
        Prepared::Decoded {
            method,
            delivery,
            parts,
            params,
            budget,
        } => resolve_context(config, method, delivery, parts, params, budget).await,
    };
    let (stage, mut request, headers) = match prepared_exec {
        Ok(v) => v,
        Err(response) => return maybe_without_body(response, is_head),
    };
    let response = match stage {
        Stage::Executing(Delivery::Single(_)) => {
            let response = if prepare_execution(config, &mut request) {
                persisted_query_not_supported_response()
            } else {
                config.server.execute(request).await
            };
            finish_single(config, stage, &response, headers)
        }
        #[cfg(feature = "sse")]
        Stage::Executing(Delivery::EventStream) => {
            drop(headers);
            let unsupported = prepare_execution(config, &mut request);
            execute_sse_boxed(config, stage, request, unsupported).await
        }
        Stage::Executing(Delivery::Multipart) => {
            drop(headers);
            let unsupported = prepare_execution(config, &mut request);
            execute_multipart_boxed(config, stage, request, unsupported).await
        }
        stage => unreachable!("after the context hook: {stage:?}"),
    };
    maybe_without_body(response, is_head)
}

/// Service-level POST runner for `Delivery::Single` (no streaming state machines
/// in the future layout).
async fn run_post_single_service<B>(
    config: Arc<GraphQLConfig>,
    post: PreparedPost<B>,
) -> Result<Response, Infallible>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let (stage, mut request, headers) = match decode_and_apply_post(&config, post).await {
        Ok(v) => v,
        Err(response) => return Ok(response),
    };
    let response = if prepare_execution(&config, &mut request) {
        persisted_query_not_supported_response()
    } else {
        config.server.execute(request).await
    };
    Ok(finish_single(&config, stage, &response, headers))
}

#[cfg(feature = "sse")]
async fn run_post_sse_service<B>(
    config: Arc<GraphQLConfig>,
    post: PreparedPost<B>,
) -> Result<Response, Infallible>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let (stage, mut request, _) = match decode_and_apply_post(&config, post).await {
        Ok(v) => v,
        Err(response) => return Ok(response),
    };
    let unsupported = prepare_execution(&config, &mut request);
    Ok(execute_sse_inline(&config, stage, request, unsupported).await)
}

async fn run_post_multipart_service<B>(
    config: Arc<GraphQLConfig>,
    post: PreparedPost<B>,
) -> Result<Response, Infallible>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let (stage, mut request, _) = match decode_and_apply_post(&config, post).await {
        Ok(v) => v,
        Err(response) => return Ok(response),
    };
    let unsupported = prepare_execution(&config, &mut request);
    Ok(execute_multipart_inline(&config, stage, request, unsupported).await)
}

/// A decoded request for the service-level runners, which destructure it before
/// their first `.await` so that no future keeps the spent parts and parameters.
struct DecodedRequest {
    method: MethodKind,
    delivery: Delivery,
    parts: RequestParts,
    params: params::Params,
    budget: Option<TimeoutBudget>,
    is_head: bool,
}

async fn run_decoded_single_service(
    config: Arc<GraphQLConfig>,
    decoded: DecodedRequest,
) -> Result<Response, Infallible> {
    let DecodedRequest {
        method,
        delivery,
        parts,
        params,
        budget,
        is_head,
    } = decoded;
    let (stage, mut request, headers) =
        match resolve_context(&config, method, delivery, parts, params, budget).await {
            Ok(v) => v,
            Err(response) => return Ok(maybe_without_body(response, is_head)),
        };
    let response = if prepare_execution(&config, &mut request) {
        persisted_query_not_supported_response()
    } else {
        config.server.execute(request).await
    };
    Ok(maybe_without_body(
        finish_single(&config, stage, &response, headers),
        is_head,
    ))
}

#[cfg(feature = "sse")]
async fn run_decoded_sse_service(
    config: Arc<GraphQLConfig>,
    decoded: DecodedRequest,
) -> Result<Response, Infallible> {
    let DecodedRequest {
        method,
        delivery,
        parts,
        params,
        budget,
        is_head,
    } = decoded;
    let (stage, mut request, _) =
        match resolve_context(&config, method, delivery, parts, params, budget).await {
            Ok(v) => v,
            Err(response) => return Ok(maybe_without_body(response, is_head)),
        };
    let unsupported = prepare_execution(&config, &mut request);
    Ok(maybe_without_body(
        execute_sse_inline(&config, stage, request, unsupported).await,
        is_head,
    ))
}

async fn run_decoded_multipart_service(
    config: Arc<GraphQLConfig>,
    decoded: DecodedRequest,
) -> Result<Response, Infallible> {
    let DecodedRequest {
        method,
        delivery,
        parts,
        params,
        budget,
        is_head,
    } = decoded;
    let (stage, mut request, _) =
        match resolve_context(&config, method, delivery, parts, params, budget).await {
            Ok(v) => v,
            Err(response) => return Ok(maybe_without_body(response, is_head)),
        };
    let unsupported = prepare_execution(&config, &mut request);
    Ok(maybe_without_body(
        execute_multipart_inline(&config, stage, request, unsupported).await,
        is_head,
    ))
}

#[cfg(feature = "sse")]
fn finish_sse_stream(
    config: &GraphQLConfig,
    stage: Stage,
    stream: artemis_server::ResponseStream,
) -> Response {
    match stage.on(Event::Streamed) {
        Stage::Done(Reply::EventStream) => {
            crate::sse::response(stream, config.sse_keep_alive, config.shutdown.as_ref())
        }
        stage => unreachable!("after subscribing: {stage:?}"),
    }
}

#[cfg(feature = "sse")]
fn finish_sse_result(
    config: &GraphQLConfig,
    stage: Stage,
    result: Result<artemis_server::ResponseStream, artemis_server::Response>,
) -> Response {
    let stream = match result {
        Ok(stream) => stream,
        // A GET's mutation, refused by the server: `405`, as
        // the decode-time check answers it, not an event.
        Err(response) if Event::of_response(&response) == Event::Refused => {
            return finish_executed(
                stage.on(Event::Refused),
                &response,
                HeaderMap::new(),
                config,
            );
        }
        Err(response) => artemis_server::ResponseStream::once(response),
    };
    finish_sse_stream(config, stage, stream)
}

#[cfg(feature = "sse")]
async fn execute_sse_inline(
    config: &GraphQLConfig,
    stage: Stage,
    request: Request,
    unsupported: bool,
) -> Response {
    if unsupported {
        return finish_sse_stream(
            config,
            stage,
            artemis_server::ResponseStream::once(persisted_query_not_supported_response()),
        );
    }
    let result = config.server.subscribe(request).await;
    finish_sse_result(config, stage, result)
}

/// Outlined and boxed so `Server::subscribe`'s state machine does not bloat
/// `GraphQL::handle`'s single-response HTTP request future.
#[cfg(feature = "sse")]
#[cold]
fn execute_sse_boxed(
    config: &Arc<GraphQLConfig>,
    stage: Stage,
    request: Request,
    unsupported: bool,
) -> BoxFuture<Response> {
    let config = Arc::clone(config);
    Box::pin(async move { execute_sse_inline(&config, stage, request, unsupported).await })
}

fn finish_multipart_result(
    config: &GraphQLConfig,
    stage: Stage,
    result: Result<artemis_server::ResponseStream, artemis_server::Response>,
) -> Response {
    match result {
        Ok(stream) => match stage.on(Event::Streamed) {
            Stage::Done(Reply::Multipart) => {
                crate::multipart::response(stream, config.shutdown.as_ref())
            }
            stage => unreachable!("after executing: {stage:?}"),
        },
        // A request error has no payloads: one GraphQL response.
        Err(response) => {
            let event = match Event::of_response(&response) {
                Event::Executed(Outcome::Data) => Event::Executed(Outcome::RequestError),
                event => event,
            };
            finish_executed(stage.on(event), &response, HeaderMap::new(), config)
        }
    }
}

async fn execute_multipart_inline(
    config: &GraphQLConfig,
    stage: Stage,
    request: Request,
    unsupported: bool,
) -> Response {
    let result = if unsupported {
        Err(persisted_query_not_supported_response())
    } else {
        config.server.execute_incremental(request).await
    };
    finish_multipart_result(config, stage, result)
}

/// Outlined and boxed so `Server::execute_incremental`'s state machine does
/// not bloat `GraphQL::handle`'s single-response HTTP request future.
#[cold]
fn execute_multipart_boxed(
    config: &Arc<GraphQLConfig>,
    stage: Stage,
    request: Request,
    unsupported: bool,
) -> BoxFuture<Response> {
    let config = Arc::clone(config);
    Box::pin(async move { execute_multipart_inline(&config, stage, request, unsupported).await })
}

/// The response for the stage an executed (or refused) request finished
/// in: the GraphQL response as its reply says, or, for the server's refusal
/// of a GET's mutation, the decode-time check's `405` (the same status,
/// `Allow`, media type and body).
fn finish_executed(
    stage: Stage,
    response: &artemis_server::Response,
    headers: HeaderMap,
    config: &GraphQLConfig,
) -> Response {
    if !config.on_response_serialized.is_empty() {
        return finish_executed_timed(stage, response, headers, config);
    }
    let mut http_response = match stage {
        Stage::Done(reply @ Reply::Executed { .. }) => {
            crate::response::reply_response_with_headers(reply, response, headers)
        }
        Stage::Done(Reply::Rejected(Failure::MutationOverGet)) => {
            crate::extract::mutation_over_get().into_response_with_headers(headers)
        }
        stage => unreachable!("after execution: {stage:?}"),
    };
    config
        .on_response
        .for_each(|hook| hook(response, &mut http_response));
    http_response
}

#[inline(never)]
fn finish_executed_timed(
    stage: Stage,
    response: &artemis_server::Response,
    headers: HeaderMap,
    config: &GraphQLConfig,
) -> Response {
    let (mut http_response, metrics) = match stage {
        Stage::Done(reply @ Reply::Executed { .. }) => {
            crate::response::reply_response_with_headers_timed(reply, response, headers)
        }
        Stage::Done(Reply::Rejected(Failure::MutationOverGet)) => {
            crate::extract::mutation_over_get().into_response_with_headers_timed(headers)
        }
        stage => unreachable!("after execution: {stage:?}"),
    };
    config
        .on_response_serialized
        .for_each(|hook| hook(response, &metrics, &mut http_response));
    config
        .on_response
        .for_each(|hook| hook(response, &mut http_response));
    http_response
}

// `Ready(Response)` stays inline to avoid heap-boxing early rejections and
// synchronous responses (405, 406, 413, 415, bad GET queries, GraphiQL page).
#[allow(clippy::large_enum_variant)]
enum GraphQLFutureState {
    Ready(Response),
    Pending(BoxFuture<Result<Response, Infallible>>),
    Done,
}

/// Response future returned by [`GraphQL`]'s [`tower::Service`]
/// implementation.
///
/// Early rejections and synchronous responses resolve inline without
/// heap-boxing a future.
pub struct GraphQLFuture {
    state: GraphQLFutureState,
}

impl GraphQLFuture {
    #[inline]
    fn ready(response: Response) -> Self {
        Self {
            state: GraphQLFutureState::Ready(response),
        }
    }

    #[inline]
    fn pending(fut: BoxFuture<Result<Response, Infallible>>) -> Self {
        Self {
            state: GraphQLFutureState::Pending(fut),
        }
    }
}

impl fmt::Debug for GraphQLFuture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GraphQLFuture").finish_non_exhaustive()
    }
}

impl Future for GraphQLFuture {
    type Output = Result<Response, Infallible>;

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match std::mem::replace(&mut this.state, GraphQLFutureState::Done) {
            GraphQLFutureState::Ready(response) => Poll::Ready(Ok(response)),
            GraphQLFutureState::Pending(mut fut) => match fut.as_mut().poll(cx) {
                Poll::Pending => {
                    this.state = GraphQLFutureState::Pending(fut);
                    Poll::Pending
                }
                Poll::Ready(res) => Poll::Ready(res),
            },
            GraphQLFutureState::Done => unreachable!("GraphQLFuture polled after completion"),
        }
    }
}

impl<B> tower::Service<http::Request<B>> for GraphQL
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    type Response = Response;
    type Error = Infallible;
    type Future = GraphQLFuture;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let (parts, body) = request.into_parts();
        let is_head = parts.method == Method::HEAD;
        match self.prepare_request(parts, body) {
            Prepared::Ready(response) => {
                GraphQLFuture::ready(maybe_without_body(response, is_head))
            }
            Prepared::Post(post) => {
                match post.delivery {
                    Delivery::Single(_) => GraphQLFuture::pending(Box::pin(
                        run_post_single_service(Arc::clone(&self.config), post),
                    )),
                    #[cfg(feature = "sse")]
                    Delivery::EventStream => GraphQLFuture::pending(Box::pin(
                        run_post_sse_service(Arc::clone(&self.config), post),
                    )),
                    #[cfg(not(feature = "sse"))]
                    Delivery::EventStream => unreachable!("SSE feature is disabled"),
                    Delivery::Multipart => GraphQLFuture::pending(Box::pin(
                        run_post_multipart_service(Arc::clone(&self.config), post),
                    )),
                }
            }
            Prepared::Decoded {
                method,
                delivery,
                parts,
                params,
                budget,
            } => {
                let decoded = DecodedRequest {
                    method,
                    delivery,
                    parts,
                    params,
                    budget,
                    is_head,
                };
                match delivery {
                    Delivery::Single(_) => GraphQLFuture::pending(Box::pin(
                        run_decoded_single_service(Arc::clone(&self.config), decoded),
                    )),
                    #[cfg(feature = "sse")]
                    Delivery::EventStream => GraphQLFuture::pending(Box::pin(
                        run_decoded_sse_service(Arc::clone(&self.config), decoded),
                    )),
                    #[cfg(not(feature = "sse"))]
                    Delivery::EventStream => unreachable!("SSE feature is disabled"),
                    Delivery::Multipart => GraphQLFuture::pending(Box::pin(
                        run_decoded_multipart_service(Arc::clone(&self.config), decoded),
                    )),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::context_chain::{
        ChainState, ChainTimer, ContextAsyncFuture, ContextChainFuture, ContextResult, ContextStep,
        HookContext, TailHook, apply_context_start,
    };
    use super::*;

    fn test_server() -> Server {
        Server::builder()
            .sdl("type Query { ok: Boolean! }")
            .query("ok", |_| Ok(true))
            .build()
            .unwrap()
    }

    #[allow(clippy::unnecessary_wraps)]
    fn sync_fn(_parts: Parts, request: Request) -> Result<Request, Response> {
        Ok(request)
    }

    #[allow(clippy::unnecessary_wraps, clippy::unused_async)]
    async fn async_fn(_parts: Parts, request: Request) -> Result<Request, Response> {
        Ok(request)
    }

    #[allow(clippy::unnecessary_wraps)]
    fn sync_borrowed_fn(_parts: &Parts, request: Request) -> Result<Request, Response> {
        Ok(request)
    }

    #[allow(clippy::unnecessary_wraps, clippy::unused_async)]
    async fn async_borrowed_fn_inner(request: Request) -> Result<Request, Response> {
        Ok(request)
    }

    fn async_borrowed_fn(
        _parts: &Parts,
        request: Request,
    ) -> impl Future<Output = Result<Request, Response>> + Send + 'static + use<> {
        async_borrowed_fn_inner(request)
    }

    #[test]
    fn context_and_and_context_select_sync_or_async_fast_path() {
        let server = test_server();

        assert!(matches!(
            GraphQL::new(server.clone())
                .context(|_parts, request| Ok(request))
                .config
                .context,
            ContextHooks::Owned(ContextHook::Sync(_))
        ));
        assert!(matches!(
            GraphQL::new(server.clone())
                .context(async_fn)
                .config
                .context,
            ContextHooks::Owned(ContextHook::Async(_))
        ));

        let composed = GraphQL::new(server)
            .context(sync_fn)
            .and_context(sync_borrowed_fn)
            .and_context(async_borrowed_fn);
        match &composed.config.context {
            ContextHooks::BorrowedThenOwned { borrowed, owned } => {
                assert_eq!(borrowed.len(), 2);
                assert!(matches!(borrowed[0], BorrowedContextHook::Sync(_)));
                assert!(matches!(borrowed[1], BorrowedContextHook::Async(_)));
                assert!(matches!(owned, ContextHook::Sync(_)));
            }
            _ => panic!("expected BorrowedThenOwned"),
        }
    }

    /// Exhaustively pins `ContextHooks::register` (4 states × 2 events = 8 pairs)
    /// and `HookList::register` (3 states × 2 events = 6 pairs) against
    /// `spec/ContextHookChain.tla`.
    #[test]
    fn registration_transition_tables_match_model() {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum CtxShape {
            None,
            Owned,
            Borrowed(usize),
            BorrowedThenOwned(usize),
        }

        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum ListShape {
            None,
            One,
            Many(usize),
        }

        type CtxCase = (fn() -> ContextHooks, CtxShape, CtxShape);

        fn ctx_shape(hooks: &ContextHooks) -> CtxShape {
            match hooks {
                ContextHooks::None => CtxShape::None,
                ContextHooks::Owned(_) => CtxShape::Owned,
                ContextHooks::Borrowed(b) => CtxShape::Borrowed(b.len()),
                ContextHooks::BorrowedThenOwned { borrowed, .. } => {
                    CtxShape::BorrowedThenOwned(borrowed.len())
                }
            }
        }

        fn list_shape<T: ?Sized>(hooks: &HookList<T>) -> ListShape {
            match hooks {
                HookList::None => ListShape::None,
                HookList::One(_) => ListShape::One,
                HookList::Many(m) => ListShape::Many(m.len()),
            }
        }

        let make_owned = || ContextHook::Sync(Arc::new(sync_fn));
        let make_borrowed = || BorrowedContextHook::Sync(Arc::new(sync_borrowed_fn));

        let ctx_cases: &[CtxCase] = &[
            (
                || ContextHooks::None,
                CtxShape::Owned,
                CtxShape::Borrowed(1),
            ),
            (
                || ContextHooks::Owned(ContextHook::Sync(Arc::new(sync_fn))),
                CtxShape::Owned,
                CtxShape::BorrowedThenOwned(1),
            ),
            (
                || {
                    ContextHooks::Borrowed(Arc::from([BorrowedContextHook::Sync(Arc::new(
                        sync_borrowed_fn,
                    ))]))
                },
                CtxShape::Owned,
                CtxShape::Borrowed(2),
            ),
            (
                || ContextHooks::BorrowedThenOwned {
                    borrowed: Arc::from([BorrowedContextHook::Sync(Arc::new(sync_borrowed_fn))]),
                    owned: ContextHook::Sync(Arc::new(sync_fn)),
                },
                CtxShape::Owned,
                CtxShape::BorrowedThenOwned(2),
            ),
        ];

        for &(make_state, expected_replace, expected_append) in ctx_cases {
            let replaced =
                make_state().register(ContextHookRegistration::ReplaceOwned(make_owned()));
            assert_eq!(ctx_shape(&replaced), expected_replace);

            let appended =
                make_state().register(ContextHookRegistration::AppendBorrowed(make_borrowed()));
            assert_eq!(ctx_shape(&appended), expected_append);
        }

        let noop: Arc<ResponseHook> = Arc::new(|_, _| {});
        let list_cases: Vec<(ResponseHooks, ListShape, ListShape)> = vec![
            (HookList::None, ListShape::One, ListShape::One),
            (
                HookList::One(Arc::clone(&noop)),
                ListShape::One,
                ListShape::Many(2),
            ),
            (
                HookList::Many(Arc::from([Arc::clone(&noop), Arc::clone(&noop)])),
                ListShape::One,
                ListShape::Many(3),
            ),
        ];

        for (state, expected_replace, expected_append) in list_cases {
            let replaced = state
                .clone()
                .register(HookListRegistration::Replace(Arc::clone(&noop)));
            assert_eq!(list_shape(&replaced), expected_replace);

            let appended = state.register(HookListRegistration::Append(Arc::clone(&noop)));
            assert_eq!(list_shape(&appended), expected_append);
        }
    }

    #[test]
    fn context_async_future_drops_inner_on_ready_or_panic_and_rejects_repoll() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::task::Waker;

        struct TrackingFuture<T> {
            polls: Arc<AtomicUsize>,
            dropped: Arc<AtomicBool>,
            make_out: fn() -> T,
            panic: bool,
        }

        impl<T> Future for TrackingFuture<T> {
            type Output = T;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                self.polls.fetch_add(1, Ordering::SeqCst);
                assert!(!self.panic, "boom in hook future");
                Poll::Ready((self.make_out)())
            }
        }

        impl<T> Drop for TrackingFuture<T> {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        for (timed, panic) in [(false, false), (true, false), (false, true), (true, true)] {
            let polls = Arc::new(AtomicUsize::new(0));
            let dropped = Arc::new(AtomicBool::new(false));
            let mut fut = if timed {
                ContextAsyncFuture::Timed(Box::pin(TrackingFuture {
                    polls: Arc::clone(&polls),
                    dropped: Arc::clone(&dropped),
                    make_out: || ContextResult::TimedOut,
                    panic,
                }))
            } else {
                ContextAsyncFuture::Untimed(Box::pin(TrackingFuture {
                    polls: Arc::clone(&polls),
                    dropped: Arc::clone(&dropped),
                    make_out: || Ok(Request::new("{ ok }")),
                    panic,
                }))
            };

            let first = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                Pin::new(&mut fut).poll(&mut cx)
            }));
            if panic {
                assert!(first.is_err());
            } else {
                assert!(first.unwrap().is_ready());
            }
            assert!(dropped.load(Ordering::SeqCst));
            let repoll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = Pin::new(&mut fut).poll(&mut cx);
            }));
            assert!(repoll.is_err());
            assert_eq!(polls.load(Ordering::SeqCst), 1);
        }
    }

    /// A nested `async fn` taking the `Request` by value would keep another
    /// copy of it in every request's boxed future. Measured against
    /// `Server::execute`'s own future, so the limit does not depend on it.
    #[test]
    fn service_futures_stay_flat() {
        use axum::body::Body;

        let graphql = GraphQL::new(test_server());
        let get = || {
            http::Request::get("/?query=%7Bok%7D")
                .body(Body::empty())
                .unwrap()
        };
        let post = || {
            http::Request::post("/")
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"query":"{ ok }"}"#))
                .unwrap()
        };

        let execute = size_of_val(&graphql.config.server.execute(Request::new("{ ok }")));
        let (parts, body) = post().into_parts();
        let Prepared::Post(prepared) = graphql.prepare_request(parts, body) else {
            panic!("a POST awaits its body");
        };
        let post_single = size_of_val(&run_post_single_service(
            Arc::clone(&graphql.config),
            prepared,
        ));
        let (parts, body) = get().into_parts();
        let Prepared::Decoded {
            method,
            delivery,
            parts,
            params,
            budget,
        } = graphql.prepare_request(parts, body)
        else {
            panic!("a GET is decoded synchronously");
        };
        let decoded = DecodedRequest {
            method,
            delivery,
            parts,
            params,
            budget,
            is_head: false,
        };
        let get_single = size_of_val(&run_decoded_single_service(
            Arc::clone(&graphql.config),
            decoded,
        ));

        let limit = execute + 2 * (size_of::<Request>() + size_of::<HeaderMap>());
        for (name, size) in [("POST", post_single), ("GET", get_single)] {
            assert!(size <= limit, "{name} future: {size} bytes, limit {limit}");
        }
    }

    /// Exhaustively pins `ChainTimer::narrow` against `NarrowChainTimer` in
    /// `spec/ContextHookChain.tla` across every combination of
    /// `(ChainTimer variant, outer_deadline, step_budget)`.
    #[test]
    fn chain_timer_narrow_table_matches_model() {
        use std::time::Instant;

        type TimerFactory = (u8, fn(TimeoutBudget) -> ChainTimer);

        let now = Instant::now();
        let d_tighter = now + Duration::from_secs(1);
        let d_mid = now + Duration::from_secs(5);
        let d_looser = now + Duration::from_secs(10);

        let budget_at = |deadline: Instant| TimeoutBudget {
            deadline,
            duration: deadline.saturating_duration_since(now),
        };

        let make_timers: &[TimerFactory] = &[
            (0, |_| ChainTimer::None),
            (1, |b| ChainTimer::Unarmed { budget: b }),
            (2, |b| ChainTimer::Armed {
                budget: b,
                sleep: Box::pin(std::future::pending()),
            }),
        ];

        let outer_opts = [None, Some(d_tighter), Some(d_mid), Some(d_looser)];
        let step_opts = [None, Some(d_tighter), Some(d_mid), Some(d_looser)];

        for &(kind, make_timer) in make_timers {
            for outer in outer_opts {
                for step in step_opts {
                    let cur = make_timer(budget_at(d_mid));
                    let next = cur.narrow(outer, step.map(budget_at));

                    let strictly_tighter_than_outer = match (outer, step) {
                        (_, None) => false,
                        (None, Some(_)) => true,
                        (Some(o), Some(s)) => s < o,
                    };

                    match (kind, strictly_tighter_than_outer, step) {
                        (0, false, _) => assert!(matches!(next, ChainTimer::None)),
                        (0, true, Some(s)) => {
                            assert!(
                                matches!(next, ChainTimer::Unarmed { budget } if budget.deadline == s)
                            );
                        }
                        (1 | 2, true, Some(s)) if s < d_mid => {
                            assert!(
                                matches!(next, ChainTimer::Unarmed { budget } if budget.deadline == s)
                            );
                        }
                        (1, _, _) => {
                            assert!(
                                matches!(next, ChainTimer::Unarmed { budget } if budget.deadline == d_mid)
                            );
                        }
                        (2, _, _) => {
                            assert!(
                                matches!(next, ChainTimer::Armed { budget, .. } if budget.deadline == d_mid)
                            );
                        }
                        _ => unreachable!(),
                    }
                }
            }
        }
    }

    #[test]
    fn context_chain_future_drops_inner_on_panic_and_rejects_repoll() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::task::Waker;

        struct PanickingHookFuture {
            polls: Arc<AtomicUsize>,
            dropped: Arc<AtomicBool>,
        }

        impl Future for PanickingHookFuture {
            type Output = Result<Request, Response>;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                self.polls.fetch_add(1, Ordering::SeqCst);
                panic!("boom inside chain hook");
            }
        }

        impl Drop for PanickingHookFuture {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let (parts, ()) = http::Request::post("/graphql")
            .body(())
            .unwrap()
            .into_parts();

        let mut chain = ContextChainFuture {
            ctx: HookContext {
                method: MethodKind::Post,
                stage: Stage::Decoded(Delivery::Single(
                    crate::format::ResponseFormat::GraphQLResponseJson,
                )),
                budget: None,
                policy: TimeoutPolicy {
                    endpoint: None,
                    server: None,
                },
            },
            outer_budget: None,
            timer: crate::timer::transport_timer(),
            chain_timer: ChainTimer::Unarmed {
                budget: TimeoutBudget {
                    deadline: std::time::Instant::now() + Duration::from_secs(10),
                    duration: Duration::from_secs(10),
                },
            },
            state: ChainState::PollingBorrowed {
                parts: Box::new(parts),
                borrowed: Arc::from([BorrowedContextHook::Sync(Arc::new(sync_borrowed_fn))]),
                next_index: 0,
                tail: TailHook::None,
                fut: Box::pin(PanickingHookFuture {
                    polls: Arc::clone(&polls),
                    dropped: Arc::clone(&dropped),
                }),
            },
        };

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let first = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = Pin::new(&mut chain).poll(&mut cx);
        }));
        assert!(first.is_err());
        assert!(dropped.load(Ordering::SeqCst));
        assert!(matches!(chain.state, ChainState::Done));
        assert!(matches!(chain.chain_timer, ChainTimer::None));

        let second = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = Pin::new(&mut chain).poll(&mut cx);
        }));
        assert!(second.is_err());
        assert_eq!(polls.load(Ordering::SeqCst), 1);
    }

    /// Runs the context hooks of `graphql` on a POST without an endpoint or
    /// server timeout, up to (and excluding) `finish_context`.
    async fn run_async_context(graphql: &GraphQL) -> ContextResult {
        let (parts, ()) = http::Request::post("/graphql")
            .body(())
            .unwrap()
            .into_parts();
        let params = params::from_json_body(&Bytes::from_static(br#"{"query":"{ ok }"}"#)).unwrap();
        let ctx = HookContext::new(
            &graphql.config,
            MethodKind::Post,
            Delivery::Single(crate::format::ResponseFormat::GraphQLResponseJson),
            None,
        );
        match apply_context_start(
            &graphql.config,
            ctx,
            RequestParts::Full(Box::new(parts)),
            params,
        ) {
            ContextStep::Async { fut, .. } => fut.await,
            ContextStep::Done(..) => panic!("expected an asynchronous hook to start"),
        }
    }

    /// `EnforcedDeadlineReachesExecution` in `spec/ContextHookChain.tla`: the
    /// deadline enforced on an async hook also bounds the execution, even if
    /// a hook replaced the request.
    #[tokio::test]
    async fn tightened_deadline_enforced_on_async_hook_reaches_execution() {
        const TIGHTENED: Duration = Duration::from_secs(50);

        let tighten = |_: &Parts, request: Request| Ok(request.timeout(TIGHTENED));
        let tighten_async =
            |_: &Parts, request: Request| async move { Ok(request.timeout(TIGHTENED)) };
        let replace = |_: &Parts, _: Request| async { Ok(Request::new("{ ok }")) };
        let base = || GraphQL::new(test_server());

        let cases = [
            (
                "sync, last async",
                base().and_context(tighten).and_context(async_borrowed_fn),
            ),
            (
                "sync, replacing last async",
                base().and_context(tighten).and_context(replace),
            ),
            (
                "sync, owned async",
                base().context(async_fn).and_context(tighten),
            ),
            (
                "sync, async, async",
                base()
                    .and_context(tighten)
                    .and_context(async_borrowed_fn)
                    .and_context(replace),
            ),
            (
                "sync, async, sync",
                base()
                    .and_context(tighten)
                    .and_context(replace)
                    .and_context(sync_borrowed_fn),
            ),
            (
                "async, async",
                base().and_context(tighten_async).and_context(replace),
            ),
            (
                "async, async, sync",
                base()
                    .and_context(tighten_async)
                    .and_context(replace)
                    .and_context(sync_borrowed_fn),
            ),
        ];
        for (name, graphql) in cases {
            let ContextResult::Ok(request) = run_async_context(&graphql).await else {
                panic!("{name}: the hooks must succeed");
            };
            let deadline = request
                .deadline
                .unwrap_or_else(|| panic!("{name}: the enforced deadline was lost"));
            assert!(
                deadline <= std::time::Instant::now() + TIGHTENED,
                "{name}: the enforced deadline was loosened"
            );
        }
    }

    /// `ProbeLateExpirySkipsNextAsync` in `spec/ContextHookChain.tla`: a hook
    /// overrunning the enforced deadline without yielding resolves `Ok`, but
    /// the next async hook must not be started with a fresh timeout.
    #[tokio::test]
    async fn deadline_overrun_without_yielding_skips_next_async_hook() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Instant;

        // The tightened deadline must still be ahead when the overrunning hook
        // starts, so leave room for a loaded machine.
        const TIGHTENED: Duration = Duration::from_millis(50);

        for async_tightens in [false, true] {
            let next_called = Arc::new(AtomicBool::new(false));
            let called = Arc::clone(&next_called);

            let graphql = GraphQL::new(test_server());
            let graphql = if async_tightens {
                graphql.and_context(|_, request| async move { Ok(request.timeout(TIGHTENED)) })
            } else {
                graphql.and_context(|_, request| Ok(request.timeout(TIGHTENED)))
            }
            .and_context(|_, request| async move {
                // Overrun the enforced deadline without yielding or calling `thread::sleep`.
                let deadline = request
                    .deadline
                    .unwrap_or_else(|| Instant::now() + TIGHTENED);
                while Instant::now() <= deadline {
                    std::hint::spin_loop();
                }
                Ok(request)
            })
            .and_context(move |_, request| {
                called.store(true, Ordering::SeqCst);
                async move { Ok(request) }
            });

            assert!(
                matches!(run_async_context(&graphql).await, ContextResult::TimedOut),
                "async_tightens={async_tightens}"
            );
            assert!(
                !next_called.load(Ordering::SeqCst),
                "async_tightens={async_tightens}: hook started after the deadline"
            );
        }
    }

    /// A completed hook's future is released before the next hook starts, so
    /// a guard it holds is never still held by the time the next hook runs.
    #[tokio::test]
    async fn completed_hook_future_is_dropped_before_next_hook_starts() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct ReadyHook {
            request: Option<Request>,
            dropped: Arc<AtomicBool>,
        }

        impl Future for ReadyHook {
            type Output = Result<Request, Response>;
            fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                Poll::Ready(Ok(self.request.take().unwrap()))
            }
        }

        impl Drop for ReadyHook {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let seen = Arc::new(AtomicBool::new(false));
        let (first, second, saw) = (
            Arc::clone(&dropped),
            Arc::clone(&dropped),
            Arc::clone(&seen),
        );
        let graphql = GraphQL::new(test_server())
            .and_context(move |_, request| ReadyHook {
                request: Some(request),
                dropped: Arc::clone(&first),
            })
            .and_context(move |_, request| {
                saw.store(second.load(Ordering::SeqCst), Ordering::SeqCst);
                Ok(request)
            });

        assert!(matches!(
            run_async_context(&graphql).await,
            ContextResult::Ok(_)
        ));
        assert!(seen.load(Ordering::SeqCst));
    }
}
