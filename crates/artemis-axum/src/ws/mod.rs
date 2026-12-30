//! GraphQL over WebSocket: the `graphql-transport-ws` protocol (the
//! [`graphql-ws`] library's), server side (feature `ws`).
//!
//! [`GraphQLWs`] is a [`tower::Service`] you mount at a path of your
//! choosing next to the HTTP endpoint ([`crate::GraphQL`]), on the same
//! [`Server`]:
//!
//! ```
//! use artemis_axum::GraphQL;
//! use artemis_axum::ws::{ConnectionData, ConnectionRejection, GraphQLWs};
//! use artemis_server::{Server, Value, stream};
//! use axum::Router;
//!
//! struct User(String);
//!
//! let server = Server::builder()
//!     .sdl("type Query { me: String } type Subscription { ticks(count: Int!): Int! }")
//!     .query("me", |ctx| Ok(ctx.data_opt::<User>().map(|u| u.0.clone())))
//!     .subscription("ticks", |ctx| Ok(stream::iter(0..ctx.arg::<i64>("count")?)))
//!     .build()
//!     .unwrap();
//!
//! let ws = GraphQLWs::new(server.clone())
//!     // Authenticate once per connection, from the `connection_init`
//!     // payload (or the upgrade request's headers): what it returns is
//!     // attached to every operation's request.
//!     .on_connection_init(|init| match init.payload_field("token") {
//!         Some(Value::String(token)) if token == "secret" => {
//!             Ok(ConnectionData::new().data(User("ada".into())))
//!         }
//!         _ => Err(ConnectionRejection::new("Forbidden")),
//!     });
//!
//! let app: Router = Router::new()
//!     .route_service("/graphql", GraphQL::new(server))
//!     .route_service("/graphql/ws", ws);
//! # let _ = app;
//! ```
//!
//! # Protocol
//!
//! "PROTOCOL.md" below is the protocol document of the `graphql-ws`
//! library
//! (<https://github.com/enisdenjo/graphql-ws/blob/master/PROTOCOL.md>). The
//! server implements all of it:
//!
//! - **Subprotocol.** The upgrade selects `graphql-transport-ws` when the
//!   client offers it (`Sec-WebSocket-Protocol`). A client offering only
//!   the legacy `graphql-ws` protocol (of `subscriptions-transport-ws`), or
//!   none, is upgraded without a subprotocol and closed at once with
//!   `4406 Subprotocol not acceptable` (`graphql-ws`'s `CloseCode`; browsers
//!   fail such a handshake themselves, with `1006`).
//! - **`connection_init` → `connection_ack`.** The init hook
//!   ([`GraphQLWs::on_connection_init`], sync or async) receives the
//!   message's payload and the upgrade request's parts and returns the
//!   [`ConnectionData`] attached to every operation (and an optional ack
//!   payload), or rejects the connection (`4403`, with its reason). No
//!   `connection_init` within [`GraphQLWs::connection_init_timeout`] is
//!   `4408` (the timeout ends when `connection_init` arrives, as in the
//!   reference server: it does not bound the hook), a second one `4429`, a
//!   `subscribe` before the ack `4401`.
//! - **`ping` / `pong`** in both directions, with optional payloads: a
//!   `ping` is answered with a `pong` echoing its payload, at any time; a
//!   `pong` is ignored. With [`GraphQLWs::keep_alive`] the server sends a
//!   `ping` at that interval once acknowledged (none while the previous one
//!   is still unsent: a client that does not read gets one).
//! - **`subscribe`** runs any operation through [`Server::subscribe`]: a
//!   subscription streams one `next` per event then `complete`; a query or
//!   mutation sends one `next` then `complete`. A request error (parse,
//!   validation, variables, the subscribe resolver refusing, the
//!   [operation hook](GraphQLWs::on_operation) rejecting) is one `error` message
//!   whose payload is the list of GraphQL errors, with no `complete`
//!   (PROTOCOL.md "Error"). An id already active is `4409`; ids may be
//!   reused once their operation is done. Past
//!   [`GraphQLWs::max_operations`] a `subscribe` is answered with an
//!   `error` and the connection stays open.
//! - **`complete` from the client** cancels the operation: its response
//!   stream (and the source stream) is dropped at once, and no frame of it
//!   is sent after the server handled the `complete`, even one already
//!   produced. A `complete` for an unknown id is ignored.
//! - **Invalid messages** — not JSON, not an object, an unknown `type`, a
//!   field of the wrong type, a server-only message — close with
//!   `4400: <reason>`. Binary frames are read as UTF-8 text (as the
//!   reference server does); the server only sends text. A message over
//!   [`GraphQLWs::max_message_size`] closes with `1009`.
//! - **Closing.** When the socket closes for any reason, every running
//!   operation is cancelled and its resources released. A close frame from
//!   the client is answered with a close frame (RFC 6455 §5.5.1; axum's
//!   WebSocket writes the reply, the connection flushes it) before the
//!   socket is released. A close frame of the server's is flushed before
//!   the socket is released, without waiting for the client's reply; both
//!   give up on a client that does not read after 5 seconds. Triggering the
//!   [`Shutdown`] given to [`GraphQLWs::shutdown`] closes every connection
//!   with `1001 Going Away`.
//!
//! # Backpressure
//!
//! Every operation on a connection is polled directly by the connection task,
//! and only after the socket reports ready (`Sink::poll_ready`). A slow client
//! therefore stalls the socket, which stalls every operation's next pull,
//! which stalls each source (`ResponseStream` never buffers): the server
//! buffers zero encoded frames per operation ahead of the socket's own bounded
//! write buffer, and the source's buffering (a bounded channel, a lagging
//! broadcast) decides what happens upstream. Control replies are written
//! before operation frames, ready operations are polled round-robin so no
//! single operation can starve another, and while the socket cannot take
//! frames the server stops reading once a few control replies (`pong`s) are
//! queued, so a client that floods pings without reading cannot grow a queue
//! either.
//!
//! # Without the tower service
//!
//! [`GraphQLWs::serve`] runs the protocol on any already-upgraded socket
//! (a `Stream` and `Sink` of axum [`Message`]s), e.g. from your own axum
//! handler with [`axum::extract::ws::WebSocketUpgrade`]
//! or an in-memory socket in tests.
//!
//! [`graphql-ws`]: https://github.com/enisdenjo/graphql-ws

mod connection;
mod init_hook;
pub(crate) mod lifecycle;
pub(crate) mod message;
mod ops;
mod wake;

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use artemis_core::{GraphQLError, OrderedMap, RequestData, Value};
use artemis_server::{Request, Server};
use axum::extract::FromRequestParts;
use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::response::{IntoResponse, Response};
use futures_core::Stream;
use futures_sink::Sink;
use http::request::Parts;

use crate::Shutdown;

/// The WebSocket subprotocol: `graphql-transport-ws`.
pub const SUBPROTOCOL: &str = "graphql-transport-ws";

/// The default [`GraphQLWs::connection_init_timeout`]: 3 seconds (the
/// `graphql-ws` server's default `connectionInitWaitTimeout`).
pub const DEFAULT_CONNECTION_INIT_TIMEOUT: Duration = Duration::from_secs(3);

/// The default [`GraphQLWs::max_operations`] per connection.
pub const DEFAULT_MAX_OPERATIONS: usize = 256;

/// The default [`GraphQLWs::max_message_size`]: 2 MiB (the HTTP body
/// limit, [`crate::DEFAULT_BODY_LIMIT`]).
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = crate::DEFAULT_BODY_LIMIT;

/// The close codes the server sends (PROTOCOL.md, RFC 6455 §7.4.1 and
/// `graphql-ws`'s `CloseCode` enum).
pub mod close_code {
    /// Graceful server shutdown ([`crate::Shutdown`]).
    pub const GOING_AWAY: u16 = 1001;
    /// A message over [`super::GraphQLWs::max_message_size`].
    pub const MESSAGE_TOO_BIG: u16 = 1009;
    /// `4400: <error-message>`: an invalid message.
    pub const BAD_REQUEST: u16 = 4400;
    /// `subscribe` before `connection_ack`.
    pub const UNAUTHORIZED: u16 = 4401;
    /// The connection init hook rejected the connection.
    pub const FORBIDDEN: u16 = 4403;
    /// The client did not offer `graphql-transport-ws`.
    pub const SUBPROTOCOL_NOT_ACCEPTABLE: u16 = 4406;
    /// No `connection_init` within the timeout.
    pub const CONNECTION_INITIALISATION_TIMEOUT: u16 = 4408;
    /// `subscribe` with the id of an active operation.
    pub const SUBSCRIBER_ALREADY_EXISTS: u16 = 4409;
    /// More than one `connection_init`.
    pub const TOO_MANY_INITIALISATION_REQUESTS: u16 = 4429;
    /// The connection init hook panicked.
    pub const INTERNAL_SERVER_ERROR: u16 = 4500;
}

pub(crate) type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;
type SyncInitFn =
    dyn Fn(ConnectionInit) -> Result<ConnectionData, ConnectionRejection> + Send + Sync;
pub(crate) type AsyncInitFn =
    dyn Fn(ConnectionInit) -> BoxFuture<Result<ConnectionData, ConnectionRejection>> + Send + Sync;
pub(crate) type OperationFn =
    dyn Fn(&Parts, Request) -> Result<Request, Vec<GraphQLError>> + Send + Sync;

#[derive(Clone)]
pub(crate) enum InitHook {
    Sync(Arc<SyncInitFn>),
    Async(Arc<AsyncInitFn>),
}

/// Return type accepted by [`GraphQLWs::on_connection_init`].
///
/// Implemented for:
/// - `Result<ConnectionData, ConnectionRejection>` (synchronous, zero future
///   boxing);
/// - any `Future<Output = Result<ConnectionData, ConnectionRejection>> + Send + 'static`
///   (asynchronous).
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid connection init hook return type",
    label = "expected `Result<ConnectionData, ConnectionRejection>` or a `Send + 'static` future resolving to `Result<ConnectionData, ConnectionRejection>`"
)]
pub trait ConnectionInitOutput<M: crate::marker::Sealed>: Sized {
    #[doc(hidden)]
    fn into_hook<F>(f: F, token: crate::marker::Token) -> crate::marker::BuiltInitHook
    where
        F: Fn(ConnectionInit) -> Self + Send + Sync + 'static;
}

impl ConnectionInitOutput<crate::marker::Sync> for Result<ConnectionData, ConnectionRejection> {
    fn into_hook<F>(f: F, _: crate::marker::Token) -> crate::marker::BuiltInitHook
    where
        F: Fn(ConnectionInit) -> Self + Send + Sync + 'static,
    {
        crate::marker::BuiltInitHook {
            hook: InitHook::Sync(Arc::new(f)),
        }
    }
}

impl<Fut> ConnectionInitOutput<crate::marker::Async> for Fut
where
    Fut: Future<Output = Result<ConnectionData, ConnectionRejection>> + Send + 'static,
{
    fn into_hook<F>(f: F, _: crate::marker::Token) -> crate::marker::BuiltInitHook
    where
        F: Fn(ConnectionInit) -> Self + Send + Sync + 'static,
    {
        let hook: Arc<AsyncInitFn> = Arc::new(move |init| Box::pin(f(init)));
        crate::marker::BuiltInitHook {
            hook: InitHook::Async(hook),
        }
    }
}

/// What the connection init hook sees: the `connection_init` payload and
/// the HTTP upgrade request's parts (headers, URI, extensions set by
/// middleware).
#[derive(Debug, Clone)]
pub struct ConnectionInit {
    parts: Arc<Parts>,
    payload: Option<OrderedMap<String, Value>>,
}

impl ConnectionInit {
    /// The HTTP upgrade request's parts.
    pub fn parts(&self) -> &Parts {
        &self.parts
    }

    /// The `connection_init` message's payload object, if it had one.
    pub const fn payload(&self) -> Option<&OrderedMap<String, Value>> {
        self.payload.as_ref()
    }

    /// One member of the payload.
    pub fn payload_field(&self, name: &str) -> Option<&Value> {
        self.payload.as_ref().and_then(|p| p.get(name))
    }
}

/// What an accepted connection carries: request data attached to every
/// operation's [`Request`] (an authenticated user, a tenant), and an
/// optional `connection_ack` payload.
///
/// ```
/// use artemis_axum::ws::ConnectionData;
/// use artemis_server::{OrderedMap, Value};
///
/// struct Tenant(&'static str);
///
/// let mut ack = OrderedMap::new();
/// ack.insert("server".to_owned(), Value::from("artemis"));
/// let data = ConnectionData::new().data(Tenant("acme")).ack_payload(ack);
/// # let _ = data;
/// ```
#[derive(Debug, Clone, Default)]
#[must_use]
pub struct ConnectionData {
    pub(crate) data: RequestData,
    pub(crate) ack: Option<OrderedMap<String, Value>>,
}

impl ConnectionData {
    /// No data, no ack payload.
    pub fn new() -> Self {
        Self::default()
    }

    /// Attach a value to every operation's request (see
    /// [`Request::data`]).
    pub fn data<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.data.insert(value);
        self
    }

    /// Attach an already shared value to every operation's request.
    pub fn data_arc<T: Send + Sync + 'static>(mut self, value: Arc<T>) -> Self {
        self.data.insert_arc(value);
        self
    }

    /// Send `payload` with the `connection_ack`.
    pub fn ack_payload(mut self, payload: OrderedMap<String, Value>) -> Self {
        self.ack = Some(payload);
        self
    }
}

/// A connection refused by the init hook: closed with `4403` and this
/// reason (at most 123 bytes are sent, the close frame's limit).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionRejection {
    reason: String,
}

impl ConnectionRejection {
    /// Refuse with `reason` (`"Forbidden"` is the protocol's).
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }

    /// The close reason.
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl Default for ConnectionRejection {
    fn default() -> Self {
        Self::new("Forbidden")
    }
}

impl fmt::Display for ConnectionRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

impl std::error::Error for ConnectionRejection {}

impl From<&str> for ConnectionRejection {
    fn from(reason: &str) -> Self {
        Self::new(reason)
    }
}

impl From<String> for ConnectionRejection {
    fn from(reason: String) -> Self {
        Self::new(reason)
    }
}

/// The configuration shared by a [`GraphQLWs`] service's connections.
#[derive(Clone)]
pub(crate) struct Config {
    pub(crate) server: Server,
    pub(crate) init: Option<InitHook>,
    pub(crate) on_operation: Option<Arc<OperationFn>>,
    pub(crate) init_timeout: Duration,
    pub(crate) keep_alive: Option<Duration>,
    pub(crate) max_operations: usize,
    pub(crate) max_message_size: usize,
    pub(crate) shutdown: Option<Shutdown>,
}

/// A `graphql-transport-ws` endpoint for an [`artemis_server::Server`], as
/// a [`tower::Service`] you mount at any path (see the [module
/// documentation](self) for the protocol and an example).
///
/// It answers a WebSocket upgrade request (`GET` with `Upgrade:
/// websocket`, or an HTTP/2 extended `CONNECT`); anything else is rejected
/// by axum's upgrade extractor (`405`, `400` or `426`). Each connection
/// runs in its own task, polling its active operations directly. Cloning is
/// cheap (reference-counted).
#[derive(Clone)]
pub struct GraphQLWs {
    config: Arc<Config>,
}

impl fmt::Debug for GraphQLWs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let c = &self.config;
        f.debug_struct("GraphQLWs")
            .field("server", &c.server)
            .field("on_connection_init", &c.init.is_some())
            .field("on_operation", &c.on_operation.is_some())
            .field("connection_init_timeout", &c.init_timeout)
            .field("keep_alive", &c.keep_alive)
            .field("max_operations", &c.max_operations)
            .field("max_message_size", &c.max_message_size)
            .finish_non_exhaustive()
    }
}

impl GraphQLWs {
    /// An endpoint for `server`: every connection is accepted (no init
    /// hook), the init timeout is [`DEFAULT_CONNECTION_INIT_TIMEOUT`], no
    /// keep-alive, [`DEFAULT_MAX_OPERATIONS`] operations and
    /// [`DEFAULT_MAX_MESSAGE_SIZE`] bytes per message.
    pub fn new(server: Server) -> Self {
        Self {
            config: Arc::new(Config {
                server,
                init: None,
                on_operation: None,
                init_timeout: DEFAULT_CONNECTION_INIT_TIMEOUT,
                keep_alive: None,
                max_operations: DEFAULT_MAX_OPERATIONS,
                max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
                shutdown: None,
            }),
        }
    }

    fn with(mut self, f: impl FnOnce(&mut Config)) -> Self {
        f(Arc::make_mut(&mut self.config));
        self
    }

    /// The server operations run on.
    pub fn server(&self) -> &Server {
        &self.config.server
    }

    /// Set the connection init hook, synchronous or asynchronous: it runs
    /// once per connection on `connection_init`, receiving [`ConnectionInit`]
    /// (the message's payload and the upgrade request's parts) by value, and
    /// returns either:
    ///
    /// - `Result<ConnectionData, ConnectionRejection>` synchronously (zero
    ///   future boxing), or
    /// - a `Send + 'static` future resolving to
    ///   `Result<ConnectionData, ConnectionRejection>` (for lookups that
    ///   await, like validating a token remotely; because `init` is owned it
    ///   may be used across `.await`).
    ///
    /// Returning `Ok(data)` attaches `data` to every operation of the
    /// connection; returning `Err(rejected)` closes the connection with
    /// `4403` and the rejection's reason. Without a hook, every connection is
    /// acknowledged. Replaces a previously set hook.
    ///
    /// While an asynchronous hook runs, `ping`s are answered and a
    /// `subscribe` closes the connection with `4401`. The
    /// [init timeout](Self::connection_init_timeout) is over once
    /// `connection_init` arrives, so it does not bound the hook (as in the
    /// `graphql-ws` reference server): if the hook can hang (a remote
    /// lookup), bound it yourself, e.g. with `tokio::time::timeout`,
    /// rejecting the connection when it expires.
    ///
    /// ```
    /// use artemis_axum::ws::{ConnectionData, ConnectionRejection, GraphQLWs};
    /// use artemis_server::Value;
    /// # let server = artemis_server::Server::builder().sdl("type Query { a: Int }").query("a", |_| Ok(1)).build().unwrap();
    ///
    /// struct User(String);
    ///
    /// async fn verify(token: &str) -> Option<User> {
    ///     (token == "secret").then(|| User("ada".into()))
    /// }
    ///
    /// // Synchronous hook (no future boxed).
    /// let sync_ws = GraphQLWs::new(server.clone()).on_connection_init(|init| {
    ///     match init.payload_field("token") {
    ///         Some(Value::String(token)) if token == "secret" => {
    ///             Ok(ConnectionData::new().data(User("ada".into())))
    ///         }
    ///         _ => Err(ConnectionRejection::default()),
    ///     }
    /// });
    ///
    /// // Asynchronous hook: same method and parameter shape, async body.
    /// let async_ws = GraphQLWs::new(server).on_connection_init(|init| async move {
    ///     let token = match init.payload_field("token") {
    ///         Some(Value::String(token)) => token.clone(),
    ///         _ => return Err(ConnectionRejection::new("missing token")),
    ///     };
    ///     match verify(&token).await {
    ///         Some(user) => Ok(ConnectionData::new().data(user)),
    ///         None => Err(ConnectionRejection::default()),
    ///     }
    /// });
    /// # let _ = (sync_ws, async_ws);
    /// ```
    #[must_use]
    pub fn on_connection_init<F, Out, M>(self, hook: F) -> Self
    where
        F: Fn(ConnectionInit) -> Out + Send + Sync + 'static,
        Out: ConnectionInitOutput<M>,
        M: crate::marker::Sealed,
    {
        let built = Out::into_hook(hook, crate::marker::Token(()));
        self.with(|c| c.init = Some(built.hook))
    }

    /// Set a per-operation hook, the counterpart of
    /// [`crate::GraphQL::context`]: it receives the upgrade request's parts
    /// and each operation's [`Request`] (already carrying the connection's
    /// [`ConnectionData`]) and returns it with any request data attached —
    /// or GraphQL errors, sent as the operation's `error` message (the
    /// connection stays open). Replaces a previously set hook.
    ///
    /// ```
    /// use artemis_axum::ws::GraphQLWs;
    /// use artemis_core::GraphQLError;
    /// # let server = artemis_server::Server::builder().sdl("type Query { a: Int }").query("a", |_| Ok(1)).build().unwrap();
    ///
    /// struct Locale(String);
    ///
    /// let ws = GraphQLWs::new(server).on_operation(|parts, request| {
    ///     if request.query.len() > 10_000 {
    ///         return Err(vec![GraphQLError::new("query too long")]);
    ///     }
    ///     let locale = parts.headers.get("accept-language").and_then(|v| v.to_str().ok());
    ///     Ok(request.data(Locale(locale.unwrap_or("en").to_owned())))
    /// });
    /// ```
    #[must_use]
    pub fn on_operation<F>(self, hook: F) -> Self
    where
        F: Fn(&Parts, Request) -> Result<Request, Vec<GraphQLError>> + Send + Sync + 'static,
    {
        self.with(|c| c.on_operation = Some(Arc::new(hook)))
    }

    /// How long a connection may go without `connection_init` before it is
    /// closed with `4408` (default [`DEFAULT_CONNECTION_INIT_TIMEOUT`]).
    #[must_use]
    pub fn connection_init_timeout(self, timeout: Duration) -> Self {
        self.with(|c| c.init_timeout = timeout)
    }

    /// Send a `ping` every `interval` once the connection is acknowledged
    /// (`None`, the default, sends none). Clients answer with a `pong`,
    /// which keeps idle connections alive through proxies.
    #[must_use]
    pub fn keep_alive(self, interval: Option<Duration>) -> Self {
        self.with(|c| c.keep_alive = interval.filter(|d| !d.is_zero()))
    }

    /// The most operations one connection may run at once (default
    /// [`DEFAULT_MAX_OPERATIONS`]); a `subscribe` past it is answered with
    /// an `error` message.
    #[must_use]
    pub fn max_operations(self, max: usize) -> Self {
        self.with(|c| c.max_operations = max)
    }

    /// The largest message accepted, in bytes (default
    /// [`DEFAULT_MAX_MESSAGE_SIZE`]); a larger one closes the connection
    /// with `1009`. (The WebSocket layer drops connections whose messages
    /// exceed twice this size without reading them whole.)
    #[must_use]
    pub fn max_message_size(self, max: usize) -> Self {
        self.with(|c| c.max_message_size = max)
    }

    /// Close every connection with `1001` when `shutdown` is triggered.
    #[must_use]
    pub fn shutdown(self, shutdown: Shutdown) -> Self {
        self.with(|c| c.shutdown = Some(shutdown))
    }

    /// Run the `graphql-transport-ws` protocol on an upgraded socket until
    /// it closes. `parts` are the upgrade request's (for the hooks); the
    /// caller has selected the `graphql-transport-ws` subprotocol (see
    /// [`SUBPROTOCOL`]). Requires a tokio runtime (for timers).
    ///
    /// The socket must wake the waker passed to its last `poll_next` when a
    /// message arrives, even if `Sink` methods were polled with another
    /// waker since (reads and writes keep separate wakers, as axum's
    /// WebSocket and tokio-tungstenite do): the connection reads only after
    /// that wake-up, and a socket that keeps a single waker for both
    /// directions would leave a client's messages unread
    /// (`spec/WsOpTable.tla`, `WsOpTableSharedWaker.cfg`).
    ///
    /// The connection registers with the [`Shutdown`] given to
    /// [`shutdown`](Self::shutdown) when this is called, i.e. after the
    /// upgrade: [`Shutdown::wait_drained`] does not wait for a socket whose
    /// `101` was sent but which has not reached `serve` yet (it still closes
    /// with `1001`). The mounted service registers before the `101`.
    ///
    /// ```
    /// use artemis_axum::ws::{GraphQLWs, SUBPROTOCOL};
    /// use axum::extract::ws::WebSocketUpgrade;
    /// use axum::extract::{Request, State};
    /// use axum::response::Response;
    /// use axum::routing::get;
    ///
    /// // An axum handler doing its own upgrade (its own extractors, auth…).
    /// async fn handler(State(ws): State<GraphQLWs>, upgrade: WebSocketUpgrade, request: Request) -> Response {
    ///     let (parts, _) = request.into_parts();
    ///     upgrade
    ///         .protocols([SUBPROTOCOL])
    ///         .on_upgrade(move |socket| async move { ws.serve(parts, socket).await })
    /// }
    ///
    /// # let server = artemis_server::Server::builder().sdl("type Query { a: Int }").query("a", |_| Ok(1)).build().unwrap();
    /// let app: axum::Router = axum::Router::new()
    ///     .route("/graphql/ws", get(handler))
    ///     .with_state(GraphQLWs::new(server));
    /// ```
    pub fn serve<S, E>(
        &self,
        parts: Parts,
        socket: S,
    ) -> impl Future<Output = ()> + Send + use<S, E>
    where
        S: Stream<Item = Result<Message, E>> + Sink<Message> + Unpin + Send + 'static,
    {
        let parts = (self.config.init.is_some() || self.config.on_operation.is_some())
            .then(|| Arc::new(parts));
        connection::run(Arc::clone(&self.config), parts, socket, true)
    }

    /// Handle one HTTP request: upgrade it and serve the connection.
    pub async fn handle<B>(&self, request: http::Request<B>) -> Response {
        let (mut parts, _body) = request.into_parts();
        let upgrade = match WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
            Ok(upgrade) => upgrade,
            Err(rejection) => return rejection.into_response(),
        };
        let offered = upgrade.requested_protocols().any(|p| p == SUBPROTOCOL);
        let limit = self.config.max_message_size;
        let upgrade = upgrade
            .protocols([SUBPROTOCOL])
            // Client-to-server GraphQL WS messages are small control/subscribe
            // frames; larger ones still grow `in_buffer` up to `max_message_size`.
            // Avoiding tungstenite's 128 KiB default cuts per-connection memory
            // and the per-read zeroing cost in `FrameCodec::read_in`.
            .read_buffer_size(8 * 1024)
            .max_message_size(limit.saturating_mul(2))
            .max_frame_size(limit.saturating_mul(2));
        let config = Arc::clone(&self.config);
        let parts =
            (config.init.is_some() || config.on_operation.is_some()).then(|| Arc::new(parts));
        // Register eagerly before returning `101 Switching Protocols` so a
        // concurrent `Shutdown::trigger` + `wait_drained` in the gap between
        // the `101` response and hyper spawning `on_upgrade` cannot observe
        // `active == 0 -> Drained` prematurely (`spec/ShutdownDrain.tla`).
        // If the upgrade is aborted and the closure is dropped without running,
        // `StreamGuard::drop` releases the active count cleanly.
        let shutdown = crate::shutdown::StreamShutdown::from_shutdown(config.shutdown.as_ref());
        upgrade.on_upgrade(move |socket| {
            connection::run_with_shutdown(config, parts, socket, offered, shutdown)
        })
    }
}

impl<B> tower::Service<http::Request<B>> for GraphQLWs
where
    B: Send + 'static,
{
    type Response = Response;
    type Error = Infallible;
    type Future = BoxFuture<Result<Response, Infallible>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let this = self.clone();
        Box::pin(async move { Ok(this.handle(request).await) })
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
    fn sync_init(_init: ConnectionInit) -> Result<ConnectionData, ConnectionRejection> {
        Ok(ConnectionData::new())
    }

    #[allow(clippy::unnecessary_wraps, clippy::unused_async)]
    async fn async_init(_init: ConnectionInit) -> Result<ConnectionData, ConnectionRejection> {
        Ok(ConnectionData::new())
    }

    #[test]
    fn connection_rejection_traits() {
        let from_str: ConnectionRejection = "denied".into();
        let from_string: ConnectionRejection = String::from("denied").into();
        assert_eq!(from_str, from_string);
        assert_eq!(from_str.reason(), "denied");
        assert_eq!(from_str.to_string(), "denied");
        let err: &dyn std::error::Error = &from_str;
        assert_eq!(err.to_string(), "denied");
    }

    #[test]
    fn on_connection_init_selects_sync_or_async_fast_path() {
        let server = test_server();

        let sync_closure =
            GraphQLWs::new(server.clone()).on_connection_init(|_init| Ok(ConnectionData::new()));
        assert!(matches!(sync_closure.config.init, Some(InitHook::Sync(_))));

        let sync_item = GraphQLWs::new(server.clone()).on_connection_init(sync_init);
        assert!(matches!(sync_item.config.init, Some(InitHook::Sync(_))));

        let async_closure = GraphQLWs::new(server.clone())
            .on_connection_init(|_init| async move { Ok(ConnectionData::new()) });
        assert!(matches!(
            async_closure.config.init,
            Some(InitHook::Async(_))
        ));

        let async_item = GraphQLWs::new(server).on_connection_init(async_init);
        assert!(matches!(async_item.config.init, Some(InitHook::Async(_))));
    }
}
