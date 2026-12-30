//! [`GraphQL`]: the GraphQL-over-HTTP `tower::Service`.

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use artemis_core::{TimeoutBudget, TimeoutFuture, Timer, resolve_timeout};
use artemis_server::{
    Request, Server, persisted_query_not_supported_response, request_timeout_response,
};
#[cfg(feature = "graphiql")]
use axum::response::IntoResponse;
use axum::response::Response;
use bytes::Bytes;
use http::header::CONTENT_LENGTH;
use http::request::Parts;
use http::{HeaderMap, HeaderValue, Method};
use http_body_util::{BodyExt, LengthLimitError, Limited};

use crate::extract::{
    GetParams, body_event, decode_get, early_rejection, federated_tracing_request, finish_decoding,
    query_event,
};
use crate::hook::{ContextOutput, marker};
use crate::lifecycle::{
    Delivery, Event, Failure, MethodKind, Outcome, Reply, Stage, TimeoutPolicy,
    clamp_request_budget, negotiate,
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

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

pub(crate) type SyncContextFn = dyn Fn(Parts, Request) -> Result<Request, Response> + Send + Sync;
pub(crate) type AsyncContextFn =
    dyn Fn(Parts, Request) -> BoxFuture<Result<Request, Response>> + Send + Sync;
pub(crate) type SyncBorrowedContextFn =
    dyn Fn(&Parts, Request) -> Result<Request, Response> + Send + Sync;
pub(crate) type AsyncBorrowedContextFn =
    dyn Fn(&Parts, Request) -> BoxFuture<Result<Request, Response>> + Send + Sync;
pub(crate) type ResponseHook = dyn Fn(&artemis_server::Response, &mut Response) + Send + Sync;
pub(crate) type ResponseSerializeHook =
    dyn Fn(&artemis_server::Response, &ResponseSerializeMetrics, &mut Response) + Send + Sync;

#[derive(Clone)]
pub(crate) enum ContextHook {
    Sync(Arc<SyncContextFn>),
    Async(Arc<AsyncContextFn>),
}

#[derive(Clone)]
pub(crate) enum BorrowedContextHook {
    Sync(Arc<SyncBorrowedContextFn>),
    Async(Arc<AsyncBorrowedContextFn>),
}

/// Configured context hook chain for a [`GraphQL`] endpoint.
#[derive(Clone)]
pub(crate) enum ContextHooks {
    /// No context hooks registered: `Parts` is not captured into async state.
    None,
    /// Single owned-`Parts` hook registered via [`GraphQL::context`].
    Owned(ContextHook),
    /// One or more borrowed-`&Parts` hooks registered via [`GraphQL::and_context`].
    Borrowed(Arc<[BorrowedContextHook]>),
    /// One or more borrowed-`&Parts` hooks (run first, in registration order)
    /// followed by a trailing owned-`Parts` hook from an earlier [`GraphQL::context`].
    BorrowedThenOwned {
        borrowed: Arc<[BorrowedContextHook]>,
        owned: ContextHook,
    },
}

pub(crate) enum ContextHookRegistration {
    ReplaceOwned(ContextHook),
    AppendBorrowed(BorrowedContextHook),
}

impl ContextHooks {
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        matches!(self, Self::None)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn register(self, event: ContextHookRegistration) -> Self {
        match self {
            Self::None => match event {
                ContextHookRegistration::ReplaceOwned(owned) => Self::Owned(owned),
                ContextHookRegistration::AppendBorrowed(hook) => Self::Borrowed(Arc::from([hook])),
            },
            Self::Owned(existing_owned) => match event {
                ContextHookRegistration::ReplaceOwned(owned) => Self::Owned(owned),
                ContextHookRegistration::AppendBorrowed(hook) => Self::BorrowedThenOwned {
                    borrowed: Arc::from([hook]),
                    owned: existing_owned,
                },
            },
            Self::Borrowed(existing) => match event {
                ContextHookRegistration::ReplaceOwned(owned) => Self::Owned(owned),
                ContextHookRegistration::AppendBorrowed(hook) => {
                    Self::Borrowed(append_arc_slice(&existing, hook))
                }
            },
            Self::BorrowedThenOwned {
                borrowed,
                owned: existing_owned,
            } => match event {
                ContextHookRegistration::ReplaceOwned(owned) => Self::Owned(owned),
                ContextHookRegistration::AppendBorrowed(hook) => Self::BorrowedThenOwned {
                    borrowed: append_arc_slice(&borrowed, hook),
                    owned: existing_owned,
                },
            },
        }
    }
}

/// Configured outbound response hooks for a [`GraphQL`] endpoint.
#[derive(Clone)]
pub(crate) enum ResponseHooks {
    /// No response hooks registered (zero-overhead fast path).
    None,
    /// Single response hook (no slice allocation).
    One(Arc<ResponseHook>),
    /// Multiple response hooks invoked in registration order.
    Many(Arc<[Arc<ResponseHook>]>),
}

pub(crate) enum ResponseHookRegistration {
    Replace(Arc<ResponseHook>),
    Append(Arc<ResponseHook>),
}

impl ResponseHooks {
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        matches!(self, Self::None)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn register(self, event: ResponseHookRegistration) -> Self {
        match self {
            Self::None => match event {
                ResponseHookRegistration::Replace(hook)
                | ResponseHookRegistration::Append(hook) => Self::One(hook),
            },
            Self::One(first) => match event {
                ResponseHookRegistration::Replace(hook) => Self::One(hook),
                ResponseHookRegistration::Append(second) => Self::Many(Arc::from([first, second])),
            },
            Self::Many(existing) => match event {
                ResponseHookRegistration::Replace(hook) => Self::One(hook),
                ResponseHookRegistration::Append(hook) => {
                    Self::Many(append_arc_slice(&existing, hook))
                }
            },
        }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn run(&self, gql: &artemis_server::Response, http_response: &mut Response) {
        match self {
            Self::None => {}
            Self::One(hook) => hook(gql, http_response),
            Self::Many(hooks) => {
                for hook in hooks.iter() {
                    hook(gql, http_response);
                }
            }
        }
    }
}

/// Configured response-serialization observation hooks for a [`GraphQL`] endpoint.
#[derive(Clone)]
pub(crate) enum ResponseSerializeHooks {
    /// No serialization hooks registered (zero clock overhead fast path).
    None,
    /// Single serialization hook (no slice allocation).
    One(Arc<ResponseSerializeHook>),
    /// Multiple serialization hooks invoked in registration order.
    Many(Arc<[Arc<ResponseSerializeHook>]>),
}

pub(crate) enum ResponseSerializeHookRegistration {
    Replace(Arc<ResponseSerializeHook>),
    Append(Arc<ResponseSerializeHook>),
}

impl ResponseSerializeHooks {
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        matches!(self, Self::None)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn register(self, event: ResponseSerializeHookRegistration) -> Self {
        match self {
            Self::None => match event {
                ResponseSerializeHookRegistration::Replace(hook)
                | ResponseSerializeHookRegistration::Append(hook) => Self::One(hook),
            },
            Self::One(first) => match event {
                ResponseSerializeHookRegistration::Replace(hook) => Self::One(hook),
                ResponseSerializeHookRegistration::Append(second) => {
                    Self::Many(Arc::from([first, second]))
                }
            },
            Self::Many(existing) => match event {
                ResponseSerializeHookRegistration::Replace(hook) => Self::One(hook),
                ResponseSerializeHookRegistration::Append(hook) => {
                    Self::Many(append_arc_slice(&existing, hook))
                }
            },
        }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn run(
        &self,
        gql: &artemis_server::Response,
        metrics: &ResponseSerializeMetrics,
        http_response: &mut Response,
    ) {
        match self {
            Self::None => {}
            Self::One(hook) => hook(gql, metrics, http_response),
            Self::Many(hooks) => {
                for hook in hooks.iter() {
                    hook(gql, metrics, http_response);
                }
            }
        }
    }
}

fn append_arc_slice<T: Clone>(existing: &[T], item: T) -> Arc<[T]> {
    let mut next = Vec::with_capacity(existing.len() + 1);
    next.extend_from_slice(existing);
    next.push(item);
    Arc::from(next)
}

#[derive(Clone)]
struct GraphQLConfig {
    server: Server,
    body_limit: usize,
    timeout: Option<Duration>,
    context: ContextHooks,
    on_response: ResponseHooks,
    on_response_serialized: ResponseSerializeHooks,
    #[cfg(feature = "graphiql")]
    graphiql: bool,
    multipart: bool,
    #[cfg(feature = "sse")]
    sse: bool,
    #[cfg(feature = "sse")]
    sse_keep_alive: Option<std::time::Duration>,
    shutdown: Option<crate::Shutdown>,
}

impl GraphQLConfig {
    #[inline]
    fn timeout_policy(&self) -> TimeoutPolicy {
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
                on_response: ResponseHooks::None,
                on_response_serialized: ResponseSerializeHooks::None,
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
            let prev = std::mem::replace(&mut c.on_response, ResponseHooks::None);
            c.on_response = prev.register(ResponseHookRegistration::Replace(hook));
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
            let prev = std::mem::replace(&mut c.on_response, ResponseHooks::None);
            c.on_response = prev.register(ResponseHookRegistration::Append(hook));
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
            let prev =
                std::mem::replace(&mut c.on_response_serialized, ResponseSerializeHooks::None);
            c.on_response_serialized =
                prev.register(ResponseSerializeHookRegistration::Replace(hook));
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
            let prev =
                std::mem::replace(&mut c.on_response_serialized, ResponseSerializeHooks::None);
            c.on_response_serialized =
                prev.register(ResponseSerializeHookRegistration::Append(hook));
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
                        stage: Stage::Decoded(delivery),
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
                    return Prepared::Ready(
                        finish_decoding(stage, Err(rejection))
                            .unwrap_err()
                            .into_response_with_headers(reclaim_headers(parts.headers)),
                    );
                }
                let limit = self.config.body_limit;
                let declared = parse_content_length(&parts.headers);
                if declared.is_some_and(|len| len > limit as u64) {
                    let rejection = GraphQLRejection::payload_too_large(limit);
                    let stage = stage.on(Event::BodyDecoded(Err(rejection.failure())));
                    return Prepared::Ready(
                        finish_decoding(stage, Err(rejection))
                            .unwrap_err()
                            .into_response_with_headers(reclaim_headers(parts.headers)),
                    );
                }
                let parts = self.capture_parts(parts);
                Prepared::Post(PreparedPost {
                    stage,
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

/// Execute a prepared request in a single flat async state machine so
/// intermediate `Parts`, `Params`, and `Request` values are not duplicated
/// across nested `async fn` frames, and only `stage` + `Server::execute` stay
/// live across the execution `.await`.
async fn run_prepared<B>(
    config: &Arc<GraphQLConfig>,
    prepared: Prepared<B>,
    is_head: bool,
) -> Response
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let response = {
        let (stage, mut request, headers) = {
            let (method, stage, parts, params, budget) = match prepared {
                Prepared::Ready(response) => return maybe_without_body(response, is_head),
                Prepared::Post(post) => {
                    let PreparedPost {
                        stage,
                        declared,
                        parts,
                        body,
                        budget,
                    } = post;
                    let body_res = match budget {
                        None => read_body(config.body_limit, declared, body).await,
                        Some(b) => read_body_with_timeout_boxed(config, declared, body, b).await,
                    };
                    match decode_post_body(stage, body_res) {
                        Ok((delivery, params)) => (
                            MethodKind::Post,
                            Stage::Decoded(delivery),
                            parts,
                            params,
                            budget,
                        ),
                        Err(rejection) => {
                            return maybe_without_body(
                                rejection.into_response_with_headers(parts.into_headers()),
                                is_head,
                            );
                        }
                    }
                }
                Prepared::Decoded {
                    method,
                    stage,
                    parts,
                    params,
                    budget,
                } => (method, stage, parts, params, budget),
            };
            match apply_context_start(config, method, stage, parts, params, budget) {
                ContextStep::Done(res, headers) => match res {
                    Ok((stage, request)) => (stage, request, headers),
                    Err(response) => return maybe_without_body(response, is_head),
                },
                ContextStep::Async {
                    method,
                    stage,
                    budget,
                    fut,
                } => {
                    let hooked = fut.await;
                    match finish_context(
                        method,
                        stage,
                        budget,
                        config.timeout_policy(),
                        hooked,
                        HeaderMap::new(),
                    ) {
                        Ok((stage, request)) => (stage, request, HeaderMap::new()),
                        Err(response) => return maybe_without_body(response, is_head),
                    }
                }
            }
        };
        attach_transport_timer(config, &mut request);
        let unsupported = params::unsupported_persisted(&request, &config.server);
        match stage {
            Stage::Executing(Delivery::Single(_)) => {
                let response = if unsupported {
                    persisted_query_not_supported_response()
                } else {
                    config.server.execute(request).await
                };
                finish_executed(
                    stage.on(Event::of_response(&response)),
                    &response,
                    headers,
                    config,
                )
            }
            #[cfg(feature = "sse")]
            Stage::Executing(Delivery::EventStream) => {
                drop(headers);
                execute_sse_boxed(config, stage, request, unsupported).await
            }
            Stage::Executing(Delivery::Multipart) => {
                drop(headers);
                execute_multipart_boxed(config, stage, request, unsupported).await
            }
            stage => unreachable!("after the context hook: {stage:?}"),
        }
    };
    maybe_without_body(response, is_head)
}

/// Service-level POST future for `Delivery::Single`: owns `Arc<GraphQLConfig>`
/// directly in a flat async state machine with no streaming branches, no
/// `MethodKind`/`is_head`, and every decode/hook temporary dropped before
/// `Server::execute`.
async fn run_post_single_service<B>(
    config: Arc<GraphQLConfig>,
    post: PreparedPost<B>,
) -> Result<Response, Infallible>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let (stage, mut request, headers) = {
        let PreparedPost {
            stage,
            declared,
            parts,
            body,
            budget,
        } = post;
        let body_res = match budget {
            None => read_body(config.body_limit, declared, body).await,
            Some(b) => read_body_with_timeout_boxed(&config, declared, body, b).await,
        };
        let (delivery, params) = match decode_post_body(stage, body_res) {
            Ok(v) => v,
            Err(rejection) => {
                return Ok(rejection.into_response_with_headers(parts.into_headers()));
            }
        };
        match apply_context_start(
            &config,
            MethodKind::Post,
            Stage::Decoded(delivery),
            parts,
            params,
            budget,
        ) {
            ContextStep::Done(res, headers) => match res {
                Ok((stage, request)) => (stage, request, headers),
                Err(response) => return Ok(response),
            },
            ContextStep::Async {
                method,
                stage,
                budget,
                fut,
            } => {
                let hooked = fut.await;
                match finish_context(
                    method,
                    stage,
                    budget,
                    config.timeout_policy(),
                    hooked,
                    HeaderMap::new(),
                ) {
                    Ok((stage, request)) => (stage, request, HeaderMap::new()),
                    Err(response) => return Ok(response),
                }
            }
        }
    };
    attach_transport_timer(&config, &mut request);
    let response = if params::unsupported_persisted(&request, &config.server) {
        persisted_query_not_supported_response()
    } else {
        config.server.execute(request).await
    };
    Ok(finish_executed(
        stage.on(Event::of_response(&response)),
        &response,
        headers,
        &config,
    ))
}

/// Service-level POST future for `Delivery::EventStream`: runs body read,
/// context hook, and `Server::subscribe` in one boxed future without double
/// boxing `execute_sse_boxed`.
#[cfg(feature = "sse")]
async fn run_post_sse_service<B>(
    config: Arc<GraphQLConfig>,
    post: PreparedPost<B>,
) -> Result<Response, Infallible>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let (stage, mut request) = {
        let PreparedPost {
            stage,
            declared,
            parts,
            body,
            budget,
        } = post;
        let body_res = match budget {
            None => read_body(config.body_limit, declared, body).await,
            Some(b) => read_body_with_timeout_boxed(&config, declared, body, b).await,
        };
        let (delivery, params) = match decode_post_body(stage, body_res) {
            Ok(v) => v,
            Err(rejection) => {
                return Ok(rejection.into_response_with_headers(parts.into_headers()));
            }
        };
        match apply_context_start(
            &config,
            MethodKind::Post,
            Stage::Decoded(delivery),
            parts,
            params,
            budget,
        ) {
            ContextStep::Done(res, _headers) => match res {
                Ok((stage, request)) => (stage, request),
                Err(response) => return Ok(response),
            },
            ContextStep::Async {
                method,
                stage,
                budget,
                fut,
            } => {
                let hooked = fut.await;
                match finish_context(
                    method,
                    stage,
                    budget,
                    config.timeout_policy(),
                    hooked,
                    HeaderMap::new(),
                ) {
                    Ok((stage, request)) => (stage, request),
                    Err(response) => return Ok(response),
                }
            }
        }
    };
    attach_transport_timer(&config, &mut request);
    let unsupported = params::unsupported_persisted(&request, &config.server);
    Ok(execute_sse_inline(&config, stage, request, unsupported).await)
}

/// Service-level POST future for `Delivery::Multipart`: runs body read,
/// context hook, and `Server::execute_incremental` in one boxed future without
/// double boxing `execute_multipart_boxed`.
async fn run_post_multipart_service<B>(
    config: Arc<GraphQLConfig>,
    post: PreparedPost<B>,
) -> Result<Response, Infallible>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let (stage, mut request) = {
        let PreparedPost {
            stage,
            declared,
            parts,
            body,
            budget,
        } = post;
        let body_res = match budget {
            None => read_body(config.body_limit, declared, body).await,
            Some(b) => read_body_with_timeout_boxed(&config, declared, body, b).await,
        };
        let (delivery, params) = match decode_post_body(stage, body_res) {
            Ok(v) => v,
            Err(rejection) => {
                return Ok(rejection.into_response_with_headers(parts.into_headers()));
            }
        };
        match apply_context_start(
            &config,
            MethodKind::Post,
            Stage::Decoded(delivery),
            parts,
            params,
            budget,
        ) {
            ContextStep::Done(res, _headers) => match res {
                Ok((stage, request)) => (stage, request),
                Err(response) => return Ok(response),
            },
            ContextStep::Async {
                method,
                stage,
                budget,
                fut,
            } => {
                let hooked = fut.await;
                match finish_context(
                    method,
                    stage,
                    budget,
                    config.timeout_policy(),
                    hooked,
                    HeaderMap::new(),
                ) {
                    Ok((stage, request)) => (stage, request),
                    Err(response) => return Ok(response),
                }
            }
        }
    };
    attach_transport_timer(&config, &mut request);
    let unsupported = params::unsupported_persisted(&request, &config.server);
    Ok(execute_multipart_inline(&config, stage, request, unsupported).await)
}

#[inline]
fn decode_post_body(
    stage: Stage,
    body_res: Result<BodyBytes, GraphQLRejection>,
) -> Result<(Delivery, params::Params), GraphQLRejection> {
    let decoded = match body_res {
        Ok(body) => params::from_json_body(&body),
        Err(rejection) => Err(rejection),
    };
    let stage = stage.on(body_event(&decoded));
    finish_decoding(stage, decoded.map(GetParams::Checked))
}

/// Outcome of running the context hook (or its timeout guard).
enum ContextResult {
    Ok(Request),
    Rejected(Response),
    TimedOut,
}

impl From<Result<Request, Response>> for ContextResult {
    #[inline]
    fn from(res: Result<Request, Response>) -> Self {
        match res {
            Ok(req) => Self::Ok(req),
            Err(resp) => Self::Rejected(resp),
        }
    }
}

/// Async context hook future: untimed single hooks poll their future directly
/// without an extra wrapper; timed hooks and multi-hook async chains yield
/// [`ContextResult`]; [`Done`](Self::Done) is terminal so completed or unwound
/// inner futures are dropped immediately and can never be re-polled.
enum ContextAsyncFuture {
    Untimed(BoxFuture<Result<Request, Response>>),
    Timed(BoxFuture<ContextResult>),
    Done,
}

impl Future for ContextAsyncFuture {
    type Output = ContextResult;

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match std::mem::replace(this, Self::Done) {
            Self::Untimed(mut fut) => match fut.as_mut().poll(cx) {
                Poll::Pending => {
                    *this = Self::Untimed(fut);
                    Poll::Pending
                }
                Poll::Ready(res) => Poll::Ready(ContextResult::from(res)),
            },
            Self::Timed(mut fut) => match fut.as_mut().poll(cx) {
                Poll::Pending => {
                    *this = Self::Timed(fut);
                    Poll::Pending
                }
                Poll::Ready(res) => Poll::Ready(res),
            },
            Self::Done => unreachable!("ContextAsyncFuture polled after completion"),
        }
    }
}

// `Done` is the common synchronous path and is unpacked immediately before any
// `.await`, so boxing it would add an unnecessary allocation on every request.
#[allow(clippy::large_enum_variant)]
enum ContextStep {
    Done(Result<(Stage, Request), Response>, HeaderMap),
    Async {
        method: MethodKind,
        stage: Stage,
        budget: Option<TimeoutBudget>,
        fut: ContextAsyncFuture,
    },
}

/// Narrow `request.deadline` and `request.timeout` against the active request
/// budget and endpoint/server timeout policy via [`clamp_request_budget`].
/// Never widens or drops an active budget (including per-event timeouts for
/// live SSE subscriptions), while preserving a stricter deadline or timeout
/// set by the context hook.
#[inline]
fn apply_request_budget(
    request: &mut Request,
    budget: Option<TimeoutBudget>,
    policy: TimeoutPolicy,
) {
    let clamped = clamp_request_budget(
        policy,
        budget.map(|b| b.deadline),
        request.deadline,
        request.timeout,
    );
    request.deadline = clamped.deadline;
    request.timeout = clamped.timeout;
}

/// Enforce transport-level invariants on `request` between hooks so a hook
/// replacing `Request` never exposes loosened `GET`/`HEAD` operation types or
/// a dropped endpoint/server timeout budget to subsequent hooks.
#[inline]
fn normalize_mid_chain_request(
    request: &mut Request,
    method: MethodKind,
    budget: Option<TimeoutBudget>,
    policy: TimeoutPolicy,
) {
    method.restrict(request);
    apply_request_budget(request, budget, policy);
}

/// Resolve the effective [`TimeoutBudget`] governing an upcoming async context
/// hook, combining any endpoint/server budget with any stricter deadline or
/// timeout set by earlier hooks in the chain.
#[inline]
fn resolve_step_budget(
    request: &Request,
    budget: Option<TimeoutBudget>,
    policy: TimeoutPolicy,
) -> Option<TimeoutBudget> {
    let clamped = clamp_request_budget(
        policy,
        budget.map(|b| b.deadline),
        request.deadline,
        request.timeout,
    );
    resolve_timeout(clamped.deadline, clamped.timeout).or(budget)
}

/// Trailing owned-`Parts` hook (if any) to run after all borrowed hooks succeed.
enum TailHook {
    None,
    Owned(ContextHook),
}

#[derive(Clone, Copy)]
enum TailHookRef<'a> {
    None,
    Owned(&'a ContextHook),
}

impl TailHook {
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn as_ref(&self) -> TailHookRef<'_> {
        match self {
            Self::None => TailHookRef::None,
            Self::Owned(owned) => TailHookRef::Owned(owned),
        }
    }
}

/// Outcome of synchronously advancing through a borrowed hook prefix (and any
/// trailing synchronous owned hook) without boxing or invoking the next async
/// hook.
#[allow(clippy::large_enum_variant)]
enum ChainStep {
    /// All hooks ran synchronously without consuming `parts` (or a borrowed
    /// hook rejected), so `parts.headers` may still be reclaimed.
    DoneWithParts {
        result: Result<Request, Response>,
        parts: Box<Parts>,
    },
    /// A trailing synchronous owned hook ran and consumed `parts`.
    DoneConsumed(Result<Request, Response>),
    /// Reached an asynchronous borrowed hook (not yet invoked).
    ReadyBorrowedAsync {
        parts: Box<Parts>,
        borrowed: Arc<[BorrowedContextHook]>,
        next_index: usize,
        hook: Arc<AsyncBorrowedContextFn>,
        tail: TailHook,
        request: Request,
    },
    /// Reached a trailing asynchronous owned hook (not yet invoked).
    ReadyOwnedAsync {
        parts: Box<Parts>,
        hook: Arc<AsyncContextFn>,
        request: Request,
    },
}

/// Advance synchronously through `borrowed[start..]` and (if all succeed) any
/// synchronous `tail` hook, stopping at the first error or the first
/// asynchronous hook without invoking that async hook yet.
#[allow(clippy::too_many_arguments)]
#[deny(clippy::wildcard_enum_match_arm)]
fn advance_sync_borrowed(
    method: MethodKind,
    budget: Option<TimeoutBudget>,
    policy: TimeoutPolicy,
    parts: Box<Parts>,
    borrowed: &Arc<[BorrowedContextHook]>,
    start: usize,
    tail: TailHookRef<'_>,
    mut request: Request,
) -> ChainStep {
    let mut index = start;
    while let Some(hook) = borrowed.get(index) {
        match hook {
            BorrowedContextHook::Sync(f) => match f(&parts, request) {
                Ok(mut next) => {
                    normalize_mid_chain_request(&mut next, method, budget, policy);
                    request = next;
                    index += 1;
                }
                Err(response) => {
                    return ChainStep::DoneWithParts {
                        result: Err(response),
                        parts,
                    };
                }
            },
            BorrowedContextHook::Async(hook) => {
                return ChainStep::ReadyBorrowedAsync {
                    parts,
                    borrowed: Arc::clone(borrowed),
                    next_index: index + 1,
                    hook: Arc::clone(hook),
                    tail: match tail {
                        TailHookRef::None => TailHook::None,
                        TailHookRef::Owned(owned) => TailHook::Owned(owned.clone()),
                    },
                    request,
                };
            }
        }
    }
    match tail {
        TailHookRef::None => ChainStep::DoneWithParts {
            result: Ok(request),
            parts,
        },
        TailHookRef::Owned(owned) => match owned {
            ContextHook::Sync(f) => ChainStep::DoneConsumed(f(*parts, request)),
            ContextHook::Async(hook) => ChainStep::ReadyOwnedAsync {
                parts,
                hook: Arc::clone(hook),
                request,
            },
        },
    }
}

/// Result of an async hook (or chain) that ran under the `enforced` budget.
///
/// Clamps the returned request to the enforced deadline, so execution keeps
/// consuming that budget instead of restarting a tightened `request.timeout`
/// (or losing it, if the hook replaced the request).
#[inline]
fn finish_enforced_hook(
    result: Result<Request, Response>,
    enforced: Option<TimeoutBudget>,
) -> ContextResult {
    match result {
        Ok(mut request) => {
            if let Some(TimeoutBudget { deadline, .. }) = enforced {
                request.deadline = Some(request.deadline.map_or(deadline, |d| d.min(deadline)));
            }
            ContextResult::Ok(request)
        }
        Err(response) => ContextResult::Rejected(response),
    }
}

/// Explicit inner timer state for mid-chain tightened deadlines inside
/// [`ContextChainFuture`] (strictly tighter than any outer `TimeoutFuture`).
enum ChainTimer {
    /// No mid-chain deadline strictly tighter than the outer timeout budget.
    None,
    /// A tighter deadline is active; sleep will be armed lazily on `Poll::Pending`.
    Unarmed { budget: TimeoutBudget },
    /// A sleep future is armed for the tightened deadline.
    Armed {
        budget: TimeoutBudget,
        sleep: BoxFuture<()>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChainTimerCheck {
    Active,
    Expired,
}

impl ChainTimer {
    /// The mid-chain budget this timer enforces, if any.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn budget(&self) -> Option<TimeoutBudget> {
        match self {
            Self::None => None,
            Self::Unarmed { budget } | Self::Armed { budget, .. } => Some(*budget),
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll_before_inner(&mut self, cx: &mut Context<'_>) -> ChainTimerCheck {
        match self {
            Self::None => ChainTimerCheck::Active,
            Self::Unarmed { budget } => {
                if budget.is_expired() {
                    ChainTimerCheck::Expired
                } else {
                    ChainTimerCheck::Active
                }
            }
            Self::Armed { budget, sleep } => {
                if budget.is_expired() || sleep.as_mut().poll(cx).is_ready() {
                    ChainTimerCheck::Expired
                } else {
                    ChainTimerCheck::Active
                }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn arm_on_pending(self, timer: &Arc<dyn Timer>, cx: &mut Context<'_>) -> Result<Self, ()> {
        match self {
            Self::None => Ok(Self::None),
            Self::Unarmed { budget } => {
                if budget.is_expired() {
                    return Err(());
                }
                let rem = budget.remaining().min(budget.duration);
                if rem.is_zero() {
                    return Err(());
                }
                let mut sleep = timer.sleep(rem);
                if sleep.as_mut().poll(cx).is_ready() {
                    return Err(());
                }
                Ok(Self::Armed { budget, sleep })
            }
            Self::Armed { budget, sleep } => {
                if budget.is_expired() {
                    Err(())
                } else {
                    Ok(Self::Armed { budget, sleep })
                }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn narrow(
        self,
        outer_deadline: Option<std::time::Instant>,
        step_budget: Option<TimeoutBudget>,
    ) -> Self {
        let Some(sb) = step_budget else {
            return self;
        };
        if outer_deadline.is_some_and(|outer| sb.deadline >= outer) {
            return self;
        }
        match self {
            Self::None => Self::Unarmed { budget: sb },
            Self::Unarmed { budget } => {
                if sb.deadline < budget.deadline {
                    Self::Unarmed { budget: sb }
                } else {
                    Self::Unarmed { budget }
                }
            }
            Self::Armed { budget, sleep } => {
                if sb.deadline < budget.deadline {
                    Self::Unarmed { budget: sb }
                } else {
                    Self::Armed { budget, sleep }
                }
            }
        }
    }
}

/// Explicit poll state machine for an in-flight asynchronous context hook chain.
enum ChainState {
    /// Polling a borrowed async hook with more hooks (borrowed or owned)
    /// remaining after it.
    PollingBorrowed {
        parts: Box<Parts>,
        borrowed: Arc<[BorrowedContextHook]>,
        next_index: usize,
        tail: TailHook,
        fut: BoxFuture<Result<Request, Response>>,
    },
    /// Polling the final async hook in the chain (either the last borrowed
    /// hook or the trailing owned-`Parts` hook); `parts` is no longer needed.
    PollingLast {
        fut: BoxFuture<Result<Request, Response>>,
    },
    /// Terminal state (completed, rejected, timed out, or moved out during a poll step).
    Done,
}

#[deny(clippy::wildcard_enum_match_arm)]
fn start_borrowed_async_state(
    parts: Box<Parts>,
    borrowed: Arc<[BorrowedContextHook]>,
    next_index: usize,
    hook: &AsyncBorrowedContextFn,
    tail: TailHook,
    request: Request,
) -> ChainState {
    let fut = hook(&parts, request);
    match tail {
        TailHook::None if next_index >= borrowed.len() => ChainState::PollingLast { fut },
        TailHook::None | TailHook::Owned(_) => ChainState::PollingBorrowed {
            parts,
            borrowed,
            next_index,
            tail,
            fut,
        },
    }
}

/// Future driving a multi-hook context chain once an asynchronous hook is
/// reached, enforcing mid-chain tightened deadlines and endpoint invariants
/// across hook boundaries.
struct ContextChainFuture {
    method: MethodKind,
    policy: TimeoutPolicy,
    /// Budget of the `TimeoutFuture` wrapping the whole chain: the endpoint or
    /// server budget, or a stricter one set by the synchronous hook prefix.
    outer_budget: Option<TimeoutBudget>,
    timer: Arc<dyn Timer>,
    chain_timer: ChainTimer,
    state: ChainState,
}

impl ContextChainFuture {
    /// Advance the chain after a borrowed async hook resolved `Ok(request)`.
    /// Returns `Some(result)` if the chain completed, rejected, or timed out,
    /// or `None` after installing the next async hook state and narrowed timer.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn advance_after_borrowed_ok(
        &mut self,
        parts: Box<Parts>,
        borrowed: &Arc<[BorrowedContextHook]>,
        next_index: usize,
        tail: TailHookRef<'_>,
        mut request: Request,
        chain_timer: ChainTimer,
    ) -> Option<ContextResult> {
        // A `chain_timer` is always strictly tighter than `outer_budget`, which
        // is itself at least as tight as any endpoint budget.
        let enforced = chain_timer.budget().or(self.outer_budget);
        normalize_mid_chain_request(&mut request, self.method, enforced, self.policy);
        match advance_sync_borrowed(
            self.method,
            enforced,
            self.policy,
            parts,
            borrowed,
            next_index,
            tail,
            request,
        ) {
            ChainStep::DoneWithParts { result, parts: _ } | ChainStep::DoneConsumed(result) => {
                Some(finish_enforced_hook(result, enforced))
            }
            ChainStep::ReadyBorrowedAsync {
                parts,
                borrowed,
                next_index,
                hook,
                tail,
                request,
            } => {
                let step_budget = resolve_step_budget(&request, enforced, self.policy);
                if step_budget.is_some_and(TimeoutBudget::is_expired) {
                    return Some(ContextResult::TimedOut);
                }
                self.chain_timer =
                    chain_timer.narrow(self.outer_budget.map(|b| b.deadline), step_budget);
                self.state =
                    start_borrowed_async_state(parts, borrowed, next_index, &*hook, tail, request);
                None
            }
            ChainStep::ReadyOwnedAsync {
                parts,
                hook,
                request,
            } => {
                let step_budget = resolve_step_budget(&request, enforced, self.policy);
                if step_budget.is_some_and(TimeoutBudget::is_expired) {
                    return Some(ContextResult::TimedOut);
                }
                self.chain_timer =
                    chain_timer.narrow(self.outer_budget.map(|b| b.deadline), step_budget);
                self.state = ChainState::PollingLast {
                    fut: hook(*parts, request),
                };
                None
            }
        }
    }
}

impl Future for ContextChainFuture {
    type Output = ContextResult;

    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            let state = std::mem::replace(&mut this.state, ChainState::Done);
            let mut chain_timer = std::mem::replace(&mut this.chain_timer, ChainTimer::None);
            match state {
                ChainState::PollingBorrowed {
                    parts,
                    borrowed,
                    next_index,
                    tail,
                    mut fut,
                } => {
                    match chain_timer.poll_before_inner(cx) {
                        ChainTimerCheck::Expired => return Poll::Ready(ContextResult::TimedOut),
                        ChainTimerCheck::Active => {}
                    }
                    match fut.as_mut().poll(cx) {
                        Poll::Pending => match chain_timer.arm_on_pending(&this.timer, cx) {
                            Ok(armed) => {
                                this.chain_timer = armed;
                                this.state = ChainState::PollingBorrowed {
                                    parts,
                                    borrowed,
                                    next_index,
                                    tail,
                                    fut,
                                };
                                return Poll::Pending;
                            }
                            Err(()) => return Poll::Ready(ContextResult::TimedOut),
                        },
                        Poll::Ready(Err(response)) => {
                            return Poll::Ready(ContextResult::Rejected(response));
                        }
                        Poll::Ready(Ok(request)) => {
                            // Release the completed hook before starting the next.
                            drop(fut);
                            if let Some(done) = this.advance_after_borrowed_ok(
                                parts,
                                &borrowed,
                                next_index,
                                tail.as_ref(),
                                request,
                                chain_timer,
                            ) {
                                return Poll::Ready(done);
                            }
                        }
                    }
                }
                ChainState::PollingLast { mut fut } => {
                    match chain_timer.poll_before_inner(cx) {
                        ChainTimerCheck::Expired => return Poll::Ready(ContextResult::TimedOut),
                        ChainTimerCheck::Active => {}
                    }
                    match fut.as_mut().poll(cx) {
                        Poll::Pending => match chain_timer.arm_on_pending(&this.timer, cx) {
                            Ok(armed) => {
                                this.chain_timer = armed;
                                this.state = ChainState::PollingLast { fut };
                                return Poll::Pending;
                            }
                            Err(()) => return Poll::Ready(ContextResult::TimedOut),
                        },
                        Poll::Ready(result) => {
                            let enforced = chain_timer.budget().or(this.outer_budget);
                            return Poll::Ready(finish_enforced_hook(result, enforced));
                        }
                    }
                }
                ChainState::Done => {
                    unreachable!("ContextChainFuture polled after completion")
                }
            }
        }
    }
}

/// Outlined and boxed so multi-hook async chain state never bloats the common
/// zero-hook or sync-hook request futures.
#[cold]
fn context_chain_boxed(chain: ContextChainFuture) -> BoxFuture<ContextResult> {
    Box::pin(chain)
}

#[cold]
fn timeout_context_chain_boxed(
    chain: ContextChainFuture,
    budget: TimeoutBudget,
    timer: Option<Arc<dyn Timer>>,
) -> BoxFuture<ContextResult> {
    Box::pin(async move {
        match TimeoutFuture::new(chain, budget, timer).await {
            Ok(res) => res,
            Err(_) => ContextResult::TimedOut,
        }
    })
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
fn expect_full_parts(parts: RequestParts) -> Box<Parts> {
    match parts {
        RequestParts::Full(parts) => parts,
        RequestParts::RecycledHeaders { .. } => {
            unreachable!("parts retained whenever a context hook is set")
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn finish_async_context_step(
    config: &GraphQLConfig,
    method: MethodKind,
    stage: Stage,
    budget: Option<TimeoutBudget>,
    policy: TimeoutPolicy,
    parts: Box<Parts>,
    request: Request,
    make_fut: impl FnOnce(Box<Parts>, Request) -> BoxFuture<Result<Request, Response>>,
) -> ContextStep {
    if let Some(rem) = resolve_step_budget(&request, budget, policy) {
        if rem.is_expired() {
            return ContextStep::Done(
                finish_context(
                    method,
                    stage,
                    budget,
                    policy,
                    ContextResult::TimedOut,
                    reclaim_headers(parts.headers),
                ),
                HeaderMap::new(),
            );
        }
        let timer = Some(resolve_timer(config));
        let inner = make_fut(parts, request);
        ContextStep::Async {
            method,
            stage,
            budget,
            fut: ContextAsyncFuture::Timed(timeout_context_hook_boxed(inner, rem, timer)),
        }
    } else {
        ContextStep::Async {
            method,
            stage,
            budget,
            fut: ContextAsyncFuture::Untimed(make_fut(parts, request)),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn finish_async_chain_step(
    config: &GraphQLConfig,
    method: MethodKind,
    stage: Stage,
    budget: Option<TimeoutBudget>,
    policy: TimeoutPolicy,
    parts: Box<Parts>,
    borrowed: Arc<[BorrowedContextHook]>,
    next_index: usize,
    hook: &AsyncBorrowedContextFn,
    tail: TailHook,
    request: Request,
) -> ContextStep {
    let step_budget = resolve_step_budget(&request, budget, policy);
    if step_budget.is_some_and(TimeoutBudget::is_expired) {
        return ContextStep::Done(
            finish_context(
                method,
                stage,
                budget,
                policy,
                ContextResult::TimedOut,
                reclaim_headers(parts.headers),
            ),
            HeaderMap::new(),
        );
    }
    let timer = resolve_timer(config);
    let chain_state = start_borrowed_async_state(parts, borrowed, next_index, hook, tail, request);
    let chain = ContextChainFuture {
        method,
        policy,
        outer_budget: step_budget,
        timer: Arc::clone(&timer),
        chain_timer: ChainTimer::None,
        state: chain_state,
    };
    let fut = match step_budget {
        Some(rem) => {
            ContextAsyncFuture::Timed(timeout_context_chain_boxed(chain, rem, Some(timer)))
        }
        None => ContextAsyncFuture::Timed(context_chain_boxed(chain)),
    };
    ContextStep::Async {
        method,
        stage,
        budget,
        fut,
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
#[allow(clippy::too_many_arguments)]
fn run_borrowed_start(
    config: &GraphQLConfig,
    method: MethodKind,
    stage: Stage,
    budget: Option<TimeoutBudget>,
    policy: TimeoutPolicy,
    parts: Box<Parts>,
    borrowed: &Arc<[BorrowedContextHook]>,
    tail: TailHookRef<'_>,
    request: Request,
) -> ContextStep {
    match advance_sync_borrowed(method, budget, policy, parts, borrowed, 0, tail, request) {
        ChainStep::DoneWithParts { result, parts } => {
            let headers = match &result {
                Ok(_) => reclaim_headers(parts.headers),
                Err(_) => HeaderMap::new(),
            };
            ContextStep::Done(
                finish_context(
                    method,
                    stage,
                    budget,
                    policy,
                    ContextResult::from(result),
                    HeaderMap::new(),
                ),
                headers,
            )
        }
        ChainStep::DoneConsumed(result) => ContextStep::Done(
            finish_context(
                method,
                stage,
                budget,
                policy,
                ContextResult::from(result),
                HeaderMap::new(),
            ),
            HeaderMap::new(),
        ),
        ChainStep::ReadyBorrowedAsync {
            parts,
            borrowed,
            next_index,
            hook,
            tail,
            request,
        } => match tail {
            TailHook::None if next_index >= borrowed.len() => finish_async_context_step(
                config,
                method,
                stage,
                budget,
                policy,
                parts,
                request,
                move |parts, request| hook(&parts, request),
            ),
            TailHook::None | TailHook::Owned(_) => finish_async_chain_step(
                config, method, stage, budget, policy, parts, borrowed, next_index, &*hook, tail,
                request,
            ),
        },
        ChainStep::ReadyOwnedAsync {
            parts,
            hook,
            request,
        } => finish_async_context_step(
            config,
            method,
            stage,
            budget,
            policy,
            parts,
            request,
            |parts, request| hook(*parts, request),
        ),
    }
}

#[inline]
fn apply_context_start(
    config: &GraphQLConfig,
    method: MethodKind,
    stage: Stage,
    parts: RequestParts,
    params: params::Params,
    budget: Option<TimeoutBudget>,
) -> ContextStep {
    if matches!(config.context, ContextHooks::None) {
        let (headers, federated_trace) = match parts {
            RequestParts::RecycledHeaders {
                headers,
                federated_trace,
            } => (headers, federated_trace),
            RequestParts::Full(parts) => {
                let trace = config
                    .server
                    .has_federated_tracing()
                    .then(|| federated_tracing_request(&parts.headers))
                    .flatten();
                (reclaim_headers(parts.headers), trace)
            }
        };
        let mut request = params.into_request();
        if let Some(trace) = federated_trace {
            request.data.insert(trace);
        }
        let stage = stage.on(Event::Context(true));
        method.restrict(&mut request);
        apply_request_budget(&mut request, budget, config.timeout_policy());
        return ContextStep::Done(Ok((stage, request)), headers);
    }
    apply_context_hooks_start(config, method, stage, parts, params, budget)
}

#[inline(never)]
#[deny(clippy::wildcard_enum_match_arm)]
fn apply_context_hooks_start(
    config: &GraphQLConfig,
    method: MethodKind,
    stage: Stage,
    parts: RequestParts,
    params: params::Params,
    budget: Option<TimeoutBudget>,
) -> ContextStep {
    let policy = config.timeout_policy();
    let parts = expect_full_parts(parts);
    let mut request = attach_federated_trace(config, &parts.headers, params.into_request());
    method.restrict(&mut request);
    apply_request_budget(&mut request, budget, policy);
    match &config.context {
        ContextHooks::None => unreachable!("handled inline in apply_context_start"),
        ContextHooks::Owned(owned) => match owned {
            ContextHook::Sync(hook) => {
                let hooked = hook(*parts, request);
                ContextStep::Done(
                    finish_context(
                        method,
                        stage,
                        budget,
                        policy,
                        ContextResult::from(hooked),
                        HeaderMap::new(),
                    ),
                    HeaderMap::new(),
                )
            }
            ContextHook::Async(hook) => finish_async_context_step(
                config,
                method,
                stage,
                budget,
                policy,
                parts,
                request,
                |p, req| hook(*p, req),
            ),
        },
        ContextHooks::Borrowed(borrowed) => run_borrowed_start(
            config,
            method,
            stage,
            budget,
            policy,
            parts,
            borrowed,
            TailHookRef::None,
            request,
        ),
        ContextHooks::BorrowedThenOwned { borrowed, owned } => run_borrowed_start(
            config,
            method,
            stage,
            budget,
            policy,
            parts,
            borrowed,
            TailHookRef::Owned(owned),
            request,
        ),
    }
}

#[inline]
fn attach_transport_timer(config: &GraphQLConfig, request: &mut Request) {
    if request.timer.is_none()
        && config.server.timer().is_none()
        && (request.timeout.is_some()
            || request.deadline.is_some()
            || config.server.timeout().is_some())
    {
        request.timer = Some(crate::timer::transport_timer());
    }
}

fn resolve_timer(config: &GraphQLConfig) -> Arc<dyn Timer> {
    config
        .server
        .timer()
        .cloned()
        .unwrap_or_else(crate::timer::transport_timer)
}

/// Outlined and boxed so `TimeoutFuture` does not bloat untimed requests'
/// futures.
#[cold]
fn read_body_with_timeout_boxed<B>(
    config: &Arc<GraphQLConfig>,
    declared: Option<u64>,
    body: B,
    budget: TimeoutBudget,
) -> BoxFuture<Result<BodyBytes, GraphQLRejection>>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let limit = config.body_limit;
    let timer = Some(resolve_timer(config));
    Box::pin(async move {
        if budget.is_expired() {
            return Err(GraphQLRejection::request_timeout());
        }
        match TimeoutFuture::new(read_body(limit, declared, body), budget, timer).await {
            Ok(res) => res,
            Err(_) => Err(GraphQLRejection::request_timeout()),
        }
    })
}

#[cold]
fn timeout_context_hook_boxed(
    inner: BoxFuture<Result<Request, Response>>,
    budget: TimeoutBudget,
    timer: Option<Arc<dyn Timer>>,
) -> BoxFuture<ContextResult> {
    Box::pin(async move {
        match TimeoutFuture::new(inner, budget, timer).await {
            Ok(res) => finish_enforced_hook(res, Some(budget)),
            Err(_) => ContextResult::TimedOut,
        }
    })
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
fn finish_context(
    method: MethodKind,
    stage: Stage,
    budget: Option<TimeoutBudget>,
    policy: TimeoutPolicy,
    hooked: ContextResult,
    headers: HeaderMap,
) -> Result<(Stage, Request), Response> {
    match hooked {
        ContextResult::Ok(mut request) => {
            let stage = stage.on(Event::Context(true));
            // Again after the hook, which may have replaced the request.
            method.restrict(&mut request);
            apply_request_budget(&mut request, budget, policy);
            Ok((stage, request))
        }
        ContextResult::Rejected(response) => {
            let _ = stage.on(Event::Context(false));
            Err(response)
        }
        ContextResult::TimedOut => {
            let Stage::Done(reply @ Reply::ContextTimeout) = stage.on(Event::ContextTimedOut)
            else {
                unreachable!("context timeout must end in Reply::ContextTimeout");
            };
            Err(crate::response::reply_response_with_headers(
                reply,
                &request_timeout_response(),
                headers,
            ))
        }
    }
}

async fn run_decoded_single_service(
    config: Arc<GraphQLConfig>,
    method: MethodKind,
    stage: Stage,
    parts: RequestParts,
    params: params::Params,
    budget: Option<TimeoutBudget>,
    is_head: bool,
) -> Result<Response, Infallible> {
    let (stage, mut request, headers) =
        match apply_context_start(&config, method, stage, parts, params, budget) {
            ContextStep::Done(res, headers) => match res {
                Ok((stage, request)) => (stage, request, headers),
                Err(response) => return Ok(maybe_without_body(response, is_head)),
            },
            ContextStep::Async {
                method,
                stage,
                budget,
                fut,
            } => {
                let hooked = fut.await;
                match finish_context(
                    method,
                    stage,
                    budget,
                    config.timeout_policy(),
                    hooked,
                    HeaderMap::new(),
                ) {
                    Ok((stage, request)) => (stage, request, HeaderMap::new()),
                    Err(response) => return Ok(maybe_without_body(response, is_head)),
                }
            }
        };
    attach_transport_timer(&config, &mut request);
    let response = if params::unsupported_persisted(&request, &config.server) {
        persisted_query_not_supported_response()
    } else {
        config.server.execute(request).await
    };
    Ok(maybe_without_body(
        finish_executed(
            stage.on(Event::of_response(&response)),
            &response,
            headers,
            &config,
        ),
        is_head,
    ))
}

#[cfg(feature = "sse")]
async fn run_decoded_sse_service(
    config: Arc<GraphQLConfig>,
    method: MethodKind,
    stage: Stage,
    parts: RequestParts,
    params: params::Params,
    budget: Option<TimeoutBudget>,
    is_head: bool,
) -> Result<Response, Infallible> {
    let (stage, mut request) =
        match apply_context_start(&config, method, stage, parts, params, budget) {
            ContextStep::Done(res, _headers) => match res {
                Ok((stage, request)) => (stage, request),
                Err(response) => return Ok(maybe_without_body(response, is_head)),
            },
            ContextStep::Async {
                method,
                stage,
                budget,
                fut,
            } => {
                let hooked = fut.await;
                match finish_context(
                    method,
                    stage,
                    budget,
                    config.timeout_policy(),
                    hooked,
                    HeaderMap::new(),
                ) {
                    Ok((stage, request)) => (stage, request),
                    Err(response) => return Ok(maybe_without_body(response, is_head)),
                }
            }
        };
    attach_transport_timer(&config, &mut request);
    let unsupported = params::unsupported_persisted(&request, &config.server);
    Ok(maybe_without_body(
        execute_sse_inline(&config, stage, request, unsupported).await,
        is_head,
    ))
}

async fn run_decoded_multipart_service(
    config: Arc<GraphQLConfig>,
    method: MethodKind,
    stage: Stage,
    parts: RequestParts,
    params: params::Params,
    budget: Option<TimeoutBudget>,
    is_head: bool,
) -> Result<Response, Infallible> {
    let (stage, mut request) =
        match apply_context_start(&config, method, stage, parts, params, budget) {
            ContextStep::Done(res, _headers) => match res {
                Ok((stage, request)) => (stage, request),
                Err(response) => return Ok(maybe_without_body(response, is_head)),
            },
            ContextStep::Async {
                method,
                stage,
                budget,
                fut,
            } => {
                let hooked = fut.await;
                match finish_context(
                    method,
                    stage,
                    budget,
                    config.timeout_policy(),
                    hooked,
                    HeaderMap::new(),
                ) {
                    Ok((stage, request)) => (stage, request),
                    Err(response) => return Ok(maybe_without_body(response, is_head)),
                }
            }
        };
    attach_transport_timer(&config, &mut request);
    let unsupported = params::unsupported_persisted(&request, &config.server);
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

fn attach_federated_trace(
    config: &GraphQLConfig,
    headers: &http::HeaderMap,
    request: Request,
) -> Request {
    if config.server.has_federated_tracing()
        && let Some(trace) = federated_tracing_request(headers)
    {
        return request.data(trace);
    }
    request
}

/// Collected HTTP request body bytes: single-frame bodies borrow `Bytes`
/// without copying, while multi-frame bodies keep their `Vec<u8>` directly
/// without allocating `Bytes`'s `Box<Shared>`.
enum BodyBytes {
    One(Bytes),
    Many(Vec<u8>),
}

impl std::ops::Deref for BodyBytes {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        match self {
            Self::One(bytes) => bytes,
            Self::Many(vec) => vec,
        }
    }
}

async fn read_body<B>(
    limit: usize,
    declared: Option<u64>,
    body: B,
) -> Result<BodyBytes, GraphQLRejection>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let limit_error = |e: BoxError| {
        if e.is::<LengthLimitError>() {
            GraphQLRejection::payload_too_large(limit)
        } else {
            GraphQLRejection::new(
                Failure::BadRequest,
                format!("failed to read the request body: {e}"),
            )
        }
    };
    // Collect the data frames: a body that arrives in one chunk (the
    // common case in process and for small bodies) is returned as is,
    // without a copy; several are concatenated once into a buffer sized
    // from `Content-Length` without wrapping it in `Bytes::from(Vec)`.
    let mut body = std::pin::pin!(Limited::new(body, limit));
    let mut acc = BodyBytes::One(Bytes::new());
    while let Some(frame) = body.frame().await {
        let Ok(data) = frame.map_err(limit_error)?.into_data() else {
            continue; // trailers
        };
        if data.is_empty() {
            continue;
        }
        match &mut acc {
            BodyBytes::Many(buf) => buf.extend_from_slice(&data),
            BodyBytes::One(first) if first.is_empty() => {
                *first = data;
                if http_body::Body::is_end_stream(&*body) {
                    break;
                }
            }
            BodyBytes::One(first) => {
                let hint = declared.and_then(|len| usize::try_from(len).ok());
                let mut buf =
                    Vec::with_capacity(hint.unwrap_or(0).max(first.len() + data.len()).min(limit));
                buf.extend_from_slice(first);
                buf.extend_from_slice(&data);
                acc = BodyBytes::Many(buf);
            }
        }
    }
    Ok(acc)
}

enum RequestParts {
    Full(Box<Parts>),
    RecycledHeaders {
        headers: HeaderMap,
        federated_trace: Option<artemis_server::FederatedTracingRequest>,
    },
}

impl RequestParts {
    #[inline]
    fn into_headers(self) -> HeaderMap {
        match self {
            Self::Full(parts) => reclaim_headers(parts.headers),
            Self::RecycledHeaders { headers, .. } => headers,
        }
    }
}

struct PreparedPost<B> {
    stage: Stage,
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
        stage: Stage,
        parts: RequestParts,
        params: params::Params,
        budget: Option<TimeoutBudget>,
    },
}

#[inline]
fn parse_content_length(headers: &http::HeaderMap) -> Option<u64> {
    headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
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
    config.on_response.run(response, &mut http_response);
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
        .run(response, &metrics, &mut http_response);
    config.on_response.run(response, &mut http_response);
    http_response
}

/// Strip the body for a `HEAD` request while preserving `Content-Length`.
#[inline]
fn maybe_without_body(response: Response, is_head: bool) -> Response {
    if is_head {
        without_body(response)
    } else {
        response
    }
}

/// A HEAD response: GET's status and headers, with `Content-Length` kept
/// and no content (RFC 9110 §9.3.2).
fn without_body(response: Response) -> Response {
    let (mut parts, body) = response.into_parts();
    if let Some(len) = http_body::Body::size_hint(&body).exact() {
        parts.headers.insert(CONTENT_LENGTH, HeaderValue::from(len));
    }
    Response::from_parts(parts, axum::body::Body::empty())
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

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let (parts, body) = request.into_parts();
        let is_head = parts.method == Method::HEAD;
        match self.prepare_request(parts, body) {
            Prepared::Ready(response) => {
                GraphQLFuture::ready(maybe_without_body(response, is_head))
            }
            Prepared::Post(post) => match post.stage {
                Stage::ReadingBody(Delivery::Single(_)) => GraphQLFuture::pending(Box::pin(
                    run_post_single_service(Arc::clone(&self.config), post),
                )),
                #[cfg(feature = "sse")]
                Stage::ReadingBody(Delivery::EventStream) => GraphQLFuture::pending(Box::pin(
                    run_post_sse_service(Arc::clone(&self.config), post),
                )),
                Stage::ReadingBody(Delivery::Multipart) => GraphQLFuture::pending(Box::pin(
                    run_post_multipart_service(Arc::clone(&self.config), post),
                )),
                stage => unreachable!("PreparedPost must be in ReadingBody: {stage:?}"),
            },
            Prepared::Decoded {
                method,
                stage,
                parts,
                params,
                budget,
            } => match stage {
                Stage::Decoded(Delivery::Single(_)) => {
                    GraphQLFuture::pending(Box::pin(run_decoded_single_service(
                        Arc::clone(&self.config),
                        method,
                        stage,
                        parts,
                        params,
                        budget,
                        is_head,
                    )))
                }
                #[cfg(feature = "sse")]
                Stage::Decoded(Delivery::EventStream) => {
                    GraphQLFuture::pending(Box::pin(run_decoded_sse_service(
                        Arc::clone(&self.config),
                        method,
                        stage,
                        parts,
                        params,
                        budget,
                        is_head,
                    )))
                }
                Stage::Decoded(Delivery::Multipart) => {
                    GraphQLFuture::pending(Box::pin(run_decoded_multipart_service(
                        Arc::clone(&self.config),
                        method,
                        stage,
                        parts,
                        params,
                        budget,
                        is_head,
                    )))
                }
                stage => unreachable!("Prepared::Decoded must be in Decoded: {stage:?}"),
            },
        }
    }
}

#[cfg(test)]
mod tests {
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
    fn context_selects_sync_or_async_fast_path() {
        let server = test_server();

        let sync_closure = GraphQL::new(server.clone()).context(|_parts, request| Ok(request));
        assert!(matches!(
            sync_closure.config.context,
            ContextHooks::Owned(ContextHook::Sync(_))
        ));

        let sync_item = GraphQL::new(server.clone()).context(sync_fn);
        assert!(matches!(
            sync_item.config.context,
            ContextHooks::Owned(ContextHook::Sync(_))
        ));

        let async_closure =
            GraphQL::new(server.clone()).context(|_parts, request| async move { Ok(request) });
        assert!(matches!(
            async_closure.config.context,
            ContextHooks::Owned(ContextHook::Async(_))
        ));

        let async_item = GraphQL::new(server).context(async_fn);
        assert!(matches!(
            async_item.config.context,
            ContextHooks::Owned(ContextHook::Async(_))
        ));
    }

    #[test]
    fn and_context_selects_sync_or_async_and_transitions_cleanly() {
        let server = test_server();

        let empty = GraphQL::new(server.clone());
        assert!(empty.config.context.is_empty());

        let sync_closure = GraphQL::new(server.clone()).and_context(|_parts, request| Ok(request));
        match &sync_closure.config.context {
            ContextHooks::Borrowed(hooks) => {
                assert_eq!(hooks.len(), 1);
                assert!(matches!(hooks[0], BorrowedContextHook::Sync(_)));
            }
            _ => panic!("expected Borrowed"),
        }

        let sync_item = GraphQL::new(server.clone()).and_context(sync_borrowed_fn);
        match &sync_item.config.context {
            ContextHooks::Borrowed(hooks) => {
                assert_eq!(hooks.len(), 1);
                assert!(matches!(hooks[0], BorrowedContextHook::Sync(_)));
            }
            _ => panic!("expected Borrowed"),
        }

        let async_closure =
            GraphQL::new(server.clone()).and_context(|_parts, request| async move { Ok(request) });
        match &async_closure.config.context {
            ContextHooks::Borrowed(hooks) => {
                assert_eq!(hooks.len(), 1);
                assert!(matches!(hooks[0], BorrowedContextHook::Async(_)));
            }
            _ => panic!("expected Borrowed"),
        }

        let async_item = GraphQL::new(server.clone()).and_context(async_borrowed_fn);
        match &async_item.config.context {
            ContextHooks::Borrowed(hooks) => {
                assert_eq!(hooks.len(), 1);
                assert!(matches!(hooks[0], BorrowedContextHook::Async(_)));
            }
            _ => panic!("expected Borrowed"),
        }

        // Owned -> AppendBorrowed -> AppendBorrowed -> ReplaceOwned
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

        let replaced = composed.context(async_fn);
        assert!(matches!(
            replaced.config.context,
            ContextHooks::Owned(ContextHook::Async(_))
        ));
    }

    #[test]
    fn response_hooks_state_transitions() {
        let server = test_server();

        let none = GraphQL::new(server);
        assert!(none.config.on_response.is_empty());

        let one = none.and_on_response(|_, _| {});
        assert!(matches!(one.config.on_response, ResponseHooks::One(_)));

        let two = one.and_on_response(|_, _| {});
        match &two.config.on_response {
            ResponseHooks::Many(hooks) => assert_eq!(hooks.len(), 2),
            _ => panic!("expected Many"),
        }

        let three = two.and_on_response(|_, _| {});
        match &three.config.on_response {
            ResponseHooks::Many(hooks) => assert_eq!(hooks.len(), 3),
            _ => panic!("expected Many"),
        }

        let replaced = three.on_response(|_, _| {});
        assert!(matches!(replaced.config.on_response, ResponseHooks::One(_)));
    }

    #[test]
    fn response_serialize_hooks_state_transitions() {
        let server = test_server();

        let none = GraphQL::new(server);
        assert!(none.config.on_response_serialized.is_empty());
        assert!(format!("{none:?}").contains("on_response_serialized: false"));

        let one = none.and_on_response_serialized(|_, _, _| {});
        assert!(matches!(
            one.config.on_response_serialized,
            ResponseSerializeHooks::One(_)
        ));
        assert!(format!("{one:?}").contains("on_response_serialized: true"));

        let two = one.and_on_response_serialized(|_, _, _| {});
        match &two.config.on_response_serialized {
            ResponseSerializeHooks::Many(hooks) => assert_eq!(hooks.len(), 2),
            _ => panic!("expected Many"),
        }

        let three = two.and_on_response_serialized(|_, _, _| {});
        match &three.config.on_response_serialized {
            ResponseSerializeHooks::Many(hooks) => assert_eq!(hooks.len(), 3),
            _ => panic!("expected Many"),
        }

        let replaced = three.on_response_serialized(|_, _, _| {});
        assert!(matches!(
            replaced.config.on_response_serialized,
            ResponseSerializeHooks::One(_)
        ));

        // Exhaustive 6-pair transition check for ResponseSerializeHooks::register.
        let noop: Arc<ResponseSerializeHook> = Arc::new(|_, _, _| {});
        let cases: Vec<(ResponseSerializeHooks, usize, usize)> = vec![
            (ResponseSerializeHooks::None, 1, 1),
            (ResponseSerializeHooks::One(Arc::clone(&noop)), 1, 2),
            (
                ResponseSerializeHooks::Many(Arc::from([Arc::clone(&noop), Arc::clone(&noop)])),
                1,
                3,
            ),
        ];
        for (state, want_replace, want_append) in cases {
            let count = |h: &ResponseSerializeHooks| match h {
                ResponseSerializeHooks::None => 0,
                ResponseSerializeHooks::One(_) => 1,
                ResponseSerializeHooks::Many(v) => v.len(),
            };
            assert_eq!(
                count(
                    &state
                        .clone()
                        .register(ResponseSerializeHookRegistration::Replace(Arc::clone(
                            &noop
                        )))
                ),
                want_replace
            );
            assert_eq!(
                count(
                    &state.register(ResponseSerializeHookRegistration::Append(Arc::clone(&noop)))
                ),
                want_append
            );
        }
    }

    #[test]
    fn context_async_future_drops_inner_on_ready_and_rejects_repoll() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::task::Waker;

        struct TrackingFuture<T> {
            polls: Arc<AtomicUsize>,
            dropped: Arc<AtomicBool>,
            make_out: fn() -> T,
        }

        impl<T> Future for TrackingFuture<T> {
            type Output = T;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                self.polls.fetch_add(1, Ordering::SeqCst);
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

        // 1. Untimed variant
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut fut = ContextAsyncFuture::Untimed(Box::pin(TrackingFuture {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
            make_out: || Ok(Request::new("{ ok }")),
        }));
        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(ContextResult::Ok(_))
        ));
        assert!(
            dropped.load(Ordering::SeqCst),
            "Untimed inner future must be dropped immediately on Ready"
        );
        let repoll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut).poll(&mut cx);
        }));
        assert!(repoll.is_err(), "re-polling completed Untimed must panic");
        assert_eq!(
            polls.load(Ordering::SeqCst),
            1,
            "re-polling must not touch inner future"
        );

        // 2. Timed variant
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut fut = ContextAsyncFuture::Timed(Box::pin(TrackingFuture {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
            make_out: || ContextResult::TimedOut,
        }));
        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(ContextResult::TimedOut)
        ));
        assert!(
            dropped.load(Ordering::SeqCst),
            "Timed inner future must be dropped immediately on Ready"
        );
        let repoll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut).poll(&mut cx);
        }));
        assert!(repoll.is_err(), "re-polling completed Timed must panic");
        assert_eq!(
            polls.load(Ordering::SeqCst),
            1,
            "re-polling must not touch inner future"
        );
    }

    #[test]
    fn context_async_future_drops_inner_on_panic_and_rejects_repoll() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::task::Waker;

        struct PanickingFuture<T> {
            polls: Arc<AtomicUsize>,
            dropped: Arc<AtomicBool>,
            _marker: std::marker::PhantomData<T>,
        }

        impl<T> Future for PanickingFuture<T> {
            type Output = T;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                self.polls.fetch_add(1, Ordering::SeqCst);
                panic!("boom in hook future");
            }
        }

        impl<T> Drop for PanickingFuture<T> {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        for timed in [false, true] {
            let polls = Arc::new(AtomicUsize::new(0));
            let dropped = Arc::new(AtomicBool::new(false));
            let mut fut = if timed {
                ContextAsyncFuture::Timed(Box::pin(PanickingFuture::<ContextResult> {
                    polls: Arc::clone(&polls),
                    dropped: Arc::clone(&dropped),
                    _marker: std::marker::PhantomData,
                }))
            } else {
                ContextAsyncFuture::Untimed(Box::pin(
                    PanickingFuture::<Result<Request, Response>> {
                        polls: Arc::clone(&polls),
                        dropped: Arc::clone(&dropped),
                        _marker: std::marker::PhantomData,
                    },
                ))
            };

            let first = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = Pin::new(&mut fut).poll(&mut cx);
            }));
            assert!(first.is_err());
            assert!(
                dropped.load(Ordering::SeqCst),
                "panicked inner future must be dropped immediately during unwind (timed={timed})"
            );

            let second = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = Pin::new(&mut fut).poll(&mut cx);
            }));
            assert!(second.is_err());
            assert_eq!(
                polls.load(Ordering::SeqCst),
                1,
                "re-polling after unwind must not re-poll panicked inner future (timed={timed})"
            );
        }
    }

    /// Exhaustively pins `ContextHooks::register` (4 states × 2 events = 8 pairs)
    /// and `ResponseHooks::register` (3 states × 2 events = 6 pairs) against
    /// `RegisterReplaceOwned`, `RegisterAppendBorrowed`, `RegisterReplaceResp`,
    /// and `RegisterAppendResp` in `spec/ContextHookChain.tla`.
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
        enum RespShape {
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

        fn resp_shape(hooks: &ResponseHooks) -> RespShape {
            match hooks {
                ResponseHooks::None => RespShape::None,
                ResponseHooks::One(_) => RespShape::One,
                ResponseHooks::Many(m) => RespShape::Many(m.len()),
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
        let resp_cases: Vec<(ResponseHooks, RespShape, RespShape)> = vec![
            (ResponseHooks::None, RespShape::One, RespShape::One),
            (
                ResponseHooks::One(Arc::clone(&noop)),
                RespShape::One,
                RespShape::Many(2),
            ),
            (
                ResponseHooks::Many(Arc::from([Arc::clone(&noop), Arc::clone(&noop)])),
                RespShape::One,
                RespShape::Many(3),
            ),
        ];

        for (state, expected_replace, expected_append) in resp_cases {
            let replaced = state
                .clone()
                .register(ResponseHookRegistration::Replace(Arc::clone(&noop)));
            assert_eq!(resp_shape(&replaced), expected_replace);

            let appended = state.register(ResponseHookRegistration::Append(Arc::clone(&noop)));
            assert_eq!(resp_shape(&appended), expected_append);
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
            method: MethodKind::Post,
            policy: TimeoutPolicy {
                endpoint: None,
                server: None,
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
        assert!(
            dropped.load(Ordering::SeqCst),
            "inner chain future must drop immediately on unwind"
        );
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
        match apply_context_start(
            &graphql.config,
            MethodKind::Post,
            Stage::Decoded(Delivery::Single(
                crate::format::ResponseFormat::GraphQLResponseJson,
            )),
            RequestParts::Full(Box::new(parts)),
            params,
            None,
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

        const TIGHTENED: Duration = Duration::from_millis(5);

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
                std::thread::sleep(TIGHTENED * 4);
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
