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
use crate::response::reclaim_headers;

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
pub(crate) type ResponseHook = dyn Fn(&artemis_server::Response, &mut Response) + Send + Sync;

#[derive(Clone)]
pub(crate) enum ContextHook {
    Sync(Arc<SyncContextFn>),
    Async(Arc<AsyncContextFn>),
}

#[derive(Clone)]
struct GraphQLConfig {
    server: Server,
    body_limit: usize,
    timeout: Option<Duration>,
    context: Option<ContextHook>,
    on_response: Option<Arc<ResponseHook>>,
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
/// 3. runs the [context hook](GraphQL::context), if any, which can attach
///    request data from the HTTP request parts or reject the request;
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
            .field("context", &c.context.is_some())
            .field("on_response", &c.on_response.is_some())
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
                context: None,
                on_response: None,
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
    /// reading the POST body (`408 Request Timeout` on expiry), running an
    /// async context hook (`504 Gateway Timeout`, without opening any stream or
    /// running [`GraphQL::on_response`]), and executing the operation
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
    /// Replaces a previously set hook.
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
        self.with(|c| c.context = Some(built.hook))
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
    /// adjust status codes). Replaces a previously set hook.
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
        self.with(|c| c.on_response = Some(Arc::new(hook)))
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
        let response = run_prepared(&self.config, self.prepare_request(parts, body)).await;
        if is_head {
            // RFC 9110 §9.3.2: the response GET would get, without content.
            without_body(response)
        } else {
            response
        }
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
        if self.config.context.is_some() || self.config.server.has_federated_tracing() {
            RequestParts::Full(Box::new(parts))
        } else {
            RequestParts::RecycledHeaders(reclaim_headers(parts.headers))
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
async fn run_prepared<B>(config: &Arc<GraphQLConfig>, prepared: Prepared<B>) -> Response
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let (stage, mut request, headers) = {
        let (method, stage, parts, params, budget) = match prepared {
            Prepared::Ready(response) => return response,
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
                        return rejection.into_response_with_headers(parts.into_headers());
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
                Err(response) => return response,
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
                    Err(response) => return response,
                }
            }
        }
    };
    attach_transport_timer(config, &mut request);
    let unsupported = params::unsupported_persisted(&request, &config.server);
    match stage {
        Stage::Executing(Delivery::Single(_)) => {
            if unsupported {
                let response = persisted_query_not_supported_response();
                return finish_executed(
                    stage.on(Event::of_response(&response)),
                    &response,
                    headers,
                    config.on_response.as_deref(),
                );
            }
            let response = config.server.execute(request).await;
            finish_executed(
                stage.on(Event::of_response(&response)),
                &response,
                headers,
                config.on_response.as_deref(),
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
}

/// Service-level POST future: owns `Arc<GraphQLConfig>` directly in a single
/// flat async state machine with no outer wrapper, no `MethodKind`/`is_head`,
/// and every decode/hook temporary dropped before `Server::execute`.
async fn run_post_service<B>(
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
    let unsupported = params::unsupported_persisted(&request, &config.server);
    let response = match stage {
        Stage::Executing(Delivery::Single(_)) => {
            if unsupported {
                let response = persisted_query_not_supported_response();
                finish_executed(
                    stage.on(Event::of_response(&response)),
                    &response,
                    headers,
                    config.on_response.as_deref(),
                )
            } else {
                let response = config.server.execute(request).await;
                finish_executed(
                    stage.on(Event::of_response(&response)),
                    &response,
                    headers,
                    config.on_response.as_deref(),
                )
            }
        }
        #[cfg(feature = "sse")]
        Stage::Executing(Delivery::EventStream) => {
            drop(headers);
            execute_sse_boxed(&config, stage, request, unsupported).await
        }
        Stage::Executing(Delivery::Multipart) => {
            drop(headers);
            execute_multipart_boxed(&config, stage, request, unsupported).await
        }
        stage => unreachable!("after the context hook: {stage:?}"),
    };
    Ok(response)
}

#[inline]
fn decode_post_body(
    stage: Stage,
    body_res: Result<Bytes, GraphQLRejection>,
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

/// Async context hook future: untimed hooks poll their future directly without
/// an extra box; timed hooks race against the request deadline.
enum ContextAsyncFuture {
    Untimed(BoxFuture<Result<Request, Response>>),
    Timed(BoxFuture<ContextResult>),
}

impl Future for ContextAsyncFuture {
    type Output = ContextResult;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.get_mut() {
            Self::Untimed(fut) => fut.as_mut().poll(cx).map(ContextResult::from),
            Self::Timed(fut) => fut.as_mut().poll(cx),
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

#[inline]
fn apply_context_start(
    config: &GraphQLConfig,
    method: MethodKind,
    stage: Stage,
    parts: RequestParts,
    params: params::Params,
    budget: Option<TimeoutBudget>,
) -> ContextStep {
    let mut request = match &parts {
        RequestParts::Full(parts) => {
            attach_federated_trace(config, &parts.headers, params.into_request())
        }
        RequestParts::RecycledHeaders(_) => params.into_request(),
    };
    let policy = config.timeout_policy();
    // GET and HEAD may not run a mutation: the server refuses one it
    // resolves after the check above could see it (a persisted
    // operation registered since, a custom resolver).
    method.restrict(&mut request);
    apply_request_budget(&mut request, budget, policy);
    match (&config.context, parts) {
        (None, parts) => ContextStep::Done(
            finish_context(
                method,
                stage,
                budget,
                policy,
                ContextResult::Ok(request),
                HeaderMap::new(),
            ),
            parts.into_headers(),
        ),
        (Some(ContextHook::Sync(hook)), RequestParts::Full(parts)) => {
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
        (Some(ContextHook::Async(hook)), RequestParts::Full(parts)) => {
            if let Some(b) = budget {
                let effective = policy.effective_timeout();
                let rem = resolve_timeout(Some(b.deadline), effective).unwrap_or(b);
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
                let inner = hook(*parts, request);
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
                    fut: ContextAsyncFuture::Untimed(hook(*parts, request)),
                }
            }
        }
        (Some(_), RequestParts::RecycledHeaders(_)) => {
            unreachable!("parts retained whenever a context hook is set")
        }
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
) -> BoxFuture<Result<Bytes, GraphQLRejection>>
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
            Ok(res) => ContextResult::from(res),
            Err(_) => ContextResult::TimedOut,
        }
    })
}

#[inline]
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

async fn run_decoded_service(
    config: Arc<GraphQLConfig>,
    method: MethodKind,
    stage: Stage,
    parts: RequestParts,
    params: params::Params,
    budget: Option<TimeoutBudget>,
    is_head: bool,
) -> Result<Response, Infallible> {
    let response = run_prepared(
        &config,
        Prepared::<axum::body::Body>::Decoded {
            method,
            stage,
            parts,
            params,
            budget,
        },
    )
    .await;
    Ok(if is_head {
        without_body(response)
    } else {
        response
    })
}

/// Outlined and boxed so `Server::subscribe`'s state machine does not bloat
/// every single-response HTTP request's future.
#[cfg(feature = "sse")]
#[cold]
fn execute_sse_boxed(
    config: &Arc<GraphQLConfig>,
    stage: Stage,
    request: Request,
    unsupported: bool,
) -> BoxFuture<Response> {
    let config = Arc::clone(config);
    Box::pin(async move {
        // Any operation streams; a request error is the stream's
        // only response (GraphQL over SSE, distinct connections).
        let stream = if unsupported {
            artemis_server::ResponseStream::once(persisted_query_not_supported_response())
        } else {
            match config.server.subscribe(request).await {
                Ok(stream) => stream,
                // A GET's mutation, refused by the server: `405`, as
                // the decode-time check answers it, not an event.
                Err(response) if Event::of_response(&response) == Event::Refused => {
                    return finish_executed(
                        stage.on(Event::Refused),
                        &response,
                        HeaderMap::new(),
                        config.on_response.as_deref(),
                    );
                }
                Err(response) => artemis_server::ResponseStream::once(response),
            }
        };
        match stage.on(Event::Streamed) {
            Stage::Done(Reply::EventStream) => {
                crate::sse::response(stream, config.sse_keep_alive, config.shutdown.as_ref())
            }
            stage => unreachable!("after subscribing: {stage:?}"),
        }
    })
}

/// Outlined and boxed so `Server::execute_incremental`'s state machine does
/// not bloat every single-response HTTP request's future.
#[cold]
fn execute_multipart_boxed(
    config: &Arc<GraphQLConfig>,
    stage: Stage,
    request: Request,
    unsupported: bool,
) -> BoxFuture<Response> {
    let config = Arc::clone(config);
    Box::pin(async move {
        let result = if unsupported {
            Err(persisted_query_not_supported_response())
        } else {
            config.server.execute_incremental(request).await
        };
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
                finish_executed(
                    stage.on(event),
                    &response,
                    HeaderMap::new(),
                    config.on_response.as_deref(),
                )
            }
        }
    })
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

async fn read_body<B>(
    limit: usize,
    declared: Option<u64>,
    body: B,
) -> Result<Bytes, GraphQLRejection>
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
    // from `Content-Length`.
    let mut body = std::pin::pin!(Limited::new(body, limit));
    let mut first = Bytes::new();
    let mut joined: Option<Vec<u8>> = None;
    while let Some(frame) = body.frame().await {
        let Ok(data) = frame.map_err(limit_error)?.into_data() else {
            continue; // trailers
        };
        if data.is_empty() {
            continue;
        }
        if let Some(buf) = &mut joined {
            buf.extend_from_slice(&data);
        } else if first.is_empty() {
            first = data;
            if http_body::Body::is_end_stream(&*body) {
                break;
            }
        } else {
            let hint = declared.and_then(|len| usize::try_from(len).ok());
            let mut buf =
                Vec::with_capacity(hint.unwrap_or(0).max(first.len() + data.len()).min(limit));
            buf.extend_from_slice(&first);
            buf.extend_from_slice(&data);
            joined = Some(buf);
        }
    }
    Ok(joined.map_or(first, Bytes::from))
}

enum RequestParts {
    Full(Box<Parts>),
    RecycledHeaders(HeaderMap),
}

impl RequestParts {
    #[inline]
    fn into_headers(self) -> HeaderMap {
        match self {
            Self::Full(parts) => reclaim_headers(parts.headers),
            Self::RecycledHeaders(headers) => headers,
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
    on_response: Option<&ResponseHook>,
) -> Response {
    let mut http_response = match stage {
        Stage::Done(reply @ Reply::Executed { .. }) => {
            crate::response::reply_response_with_headers(reply, response, headers)
        }
        Stage::Done(Reply::Rejected(Failure::MutationOverGet)) => {
            crate::extract::mutation_over_get().into_response_with_headers(headers)
        }
        stage => unreachable!("after execution: {stage:?}"),
    };
    if let Some(hook) = on_response {
        hook(response, &mut http_response);
    }
    http_response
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

impl<B> tower::Service<http::Request<B>> for GraphQL
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    type Response = Response;
    type Error = Infallible;
    type Future = BoxFuture<Result<Response, Infallible>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let (parts, body) = request.into_parts();
        let is_head = parts.method == Method::HEAD;
        match self.prepare_request(parts, body) {
            Prepared::Ready(response) => {
                let response = if is_head {
                    without_body(response)
                } else {
                    response
                };
                Box::pin(std::future::ready(Ok(response)))
            }
            Prepared::Post(post) => Box::pin(run_post_service(Arc::clone(&self.config), post)),
            Prepared::Decoded {
                method,
                stage,
                parts,
                params,
                budget,
            } => Box::pin(run_decoded_service(
                Arc::clone(&self.config),
                method,
                stage,
                parts,
                params,
                budget,
                is_head,
            )),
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

    #[test]
    fn context_selects_sync_or_async_fast_path() {
        let server = test_server();

        let sync_closure = GraphQL::new(server.clone()).context(|_parts, request| Ok(request));
        assert!(matches!(
            sync_closure.config.context,
            Some(ContextHook::Sync(_))
        ));

        let sync_item = GraphQL::new(server.clone()).context(sync_fn);
        assert!(matches!(
            sync_item.config.context,
            Some(ContextHook::Sync(_))
        ));

        let async_closure =
            GraphQL::new(server.clone()).context(|_parts, request| async move { Ok(request) });
        assert!(matches!(
            async_closure.config.context,
            Some(ContextHook::Async(_))
        ));

        let async_item = GraphQL::new(server).context(async_fn);
        assert!(matches!(
            async_item.config.context,
            Some(ContextHook::Async(_))
        ));
    }
}
