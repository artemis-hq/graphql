//! A `graphql-transport-ws` client for [`GraphQLWs`] over an in-memory
//! socket (feature `ws`).
//!
//! [`WsClient::connect`] runs [`GraphQLWs::serve`] — the same entry point an
//! axum upgrade handler calls — on a tokio task over an in-memory socket,
//! so a test speaks the protocol without a listener or an HTTP upgrade.
//! The socket keeps separate read and write wakers, as `serve` requires.
//! There are no timeouts: wrap a [`WsClient::recv`] that may never complete
//! in `tokio::time::timeout`.
//!
//! ```
//! use artemis_axum::ws::GraphQLWs;
//! use artemis_server::{Server, stream};
//! use artemis_test::ws::WsClient;
//!
//! let server = Server::builder()
//!     .sdl("type Query { ok: Boolean } type Subscription { count(to: Int!): Int! }")
//!     .query("ok", |_| Ok(true))
//!     .subscription("count", |ctx| Ok(stream::iter(1..=ctx.arg::<i64>("to")?)))
//!     .build()
//!     .unwrap();
//!
//! let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
//! rt.block_on(async {
//!     let mut client = WsClient::connect(&GraphQLWs::new(server));
//!     assert_eq!(client.init(None).await, r#"{"type":"connection_ack"}"#);
//!     client.subscribe("1", "subscription { count(to: 2) }");
//!     let events = client.collect_for("1").await.unwrap();
//!     assert_eq!(events.len(), 2);
//!     events[1].assert_data(r#"{"count":2}"#);
//! });
//! ```

use std::collections::VecDeque;
use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

use artemis_axum::ws::GraphQLWs;
use artemis_core::Value;
use artemis_core::json::{self, TopLevel};
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes};
use futures_core::Stream;
use futures_sink::Sink;

use crate::decode::{error_from_value, response_from_json, response_from_value};
use crate::response::TestResponse;

mod check;

use check::{FastMap, ServerMeta, ServerOpKind};

/// Endpoint liveness of the in-memory WebSocket (spec/WsSocket.tla).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum SocketEndpoints {
    #[default]
    Open,
    ClientGone,
    ServerGone,
    Closed,
}

/// Endpoint close event for [`endpoints_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndpointEvent {
    ClientHangUp,
    ServerDrop,
}

/// The only place [`SocketEndpoints`] changes.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn endpoints_transition(
    state: SocketEndpoints,
    event: EndpointEvent,
) -> SocketEndpoints {
    match state {
        SocketEndpoints::Open => match event {
            EndpointEvent::ClientHangUp => SocketEndpoints::ClientGone,
            EndpointEvent::ServerDrop => SocketEndpoints::ServerGone,
        },
        SocketEndpoints::ClientGone => match event {
            EndpointEvent::ClientHangUp => SocketEndpoints::ClientGone,
            EndpointEvent::ServerDrop => SocketEndpoints::Closed,
        },
        SocketEndpoints::ServerGone => match event {
            EndpointEvent::ClientHangUp => SocketEndpoints::Closed,
            EndpointEvent::ServerDrop => SocketEndpoints::ServerGone,
        },
        SocketEndpoints::Closed => match event {
            EndpointEvent::ClientHangUp | EndpointEvent::ServerDrop => SocketEndpoints::Closed,
        },
    }
}

impl SocketEndpoints {
    const fn client_gone(self) -> bool {
        matches!(self, Self::ClientGone | Self::Closed)
    }

    const fn server_gone(self) -> bool {
        matches!(self, Self::ServerGone | Self::Closed)
    }
}

/// Deferred server protocol violation lifecycle (spec/WsSocket.tla).
///
/// The checker runs synchronously on the server task's `start_send`, while the
/// panic is raised on the client task when that message is received (or when
/// the client closes / drops cleanly). Separating `Pending` from `Reported`
/// guarantees the first violation is reported at most once and never overwritten.
#[derive(Debug, Default)]
pub(crate) enum ViolationState {
    #[default]
    None,
    Pending {
        at: usize,
        message: String,
    },
    Reported,
}

/// Abstract tag of [`ViolationState`] for pure transition table verification.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ViolationTag {
    None,
    Pending,
    Reported,
}

/// Event on [`ViolationTag`] for pure transition table verification.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ViolationEvent {
    Record,
    ReceiveMatch,
    ReceiveOther,
    DrainUnreported,
}

/// Pure transition table for [`ViolationState`]: returns `(next_state, reported)`.
#[cfg(test)]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn violation_tag_transition(
    state: ViolationTag,
    event: ViolationEvent,
) -> (ViolationTag, bool) {
    match state {
        ViolationTag::None => match event {
            ViolationEvent::Record => (ViolationTag::Pending, false),
            ViolationEvent::ReceiveMatch
            | ViolationEvent::ReceiveOther
            | ViolationEvent::DrainUnreported => (ViolationTag::None, false),
        },
        ViolationTag::Pending => match event {
            ViolationEvent::ReceiveMatch | ViolationEvent::DrainUnreported => {
                (ViolationTag::Reported, true)
            }
            ViolationEvent::Record | ViolationEvent::ReceiveOther => (ViolationTag::Pending, false),
        },
        ViolationTag::Reported => match event {
            ViolationEvent::Record
            | ViolationEvent::ReceiveMatch
            | ViolationEvent::ReceiveOther
            | ViolationEvent::DrainUnreported => (ViolationTag::Reported, false),
        },
    }
}

impl ViolationState {
    #[cfg(test)]
    const fn tag(&self) -> ViolationTag {
        match self {
            Self::None => ViolationTag::None,
            Self::Pending { .. } => ViolationTag::Pending,
            Self::Reported => ViolationTag::Reported,
        }
    }

    fn record(&mut self, at: usize, message: impl FnOnce() -> String) {
        if matches!(self, Self::None) {
            *self = Self::Pending {
                at,
                message: message(),
            };
        }
    }

    fn take_at(&mut self, index: usize) -> Option<String> {
        if matches!(self, Self::Pending { at, .. } if *at == index) {
            let Self::Pending { message, .. } = std::mem::replace(self, Self::Reported) else {
                unreachable!();
            };
            Some(message)
        } else {
            None
        }
    }

    fn take_unreported(&mut self) -> Option<String> {
        if matches!(self, Self::Pending { .. }) {
            let Self::Pending { message, .. } = std::mem::replace(self, Self::Reported) else {
                unreachable!();
            };
            Some(message)
        } else {
            None
        }
    }
}

#[derive(Default)]
struct Shared {
    to_server: VecDeque<Message>,
    to_client: VecDeque<(Message, ServerMeta)>,
    endpoints: SocketEndpoints,
    server_reader: Option<Waker>,
    client_reader: Option<Waker>,
    /// The protocol checker (spec/WsClient.tla): sees every read and write
    /// in the order the server did them.
    checker: check::Checker,
    /// Messages pushed to the client so far.
    sent: usize,
    /// The first violation: deferred until the client reads message `at` or
    /// closes / drops cleanly.
    violation: ViolationState,
    /// Active (not yet completed, errored, or cancelled) subscription count
    /// per operation id.
    subscribed: FastMap<String, usize>,
}

impl Shared {
    fn push_to_client(&mut self, message: Message, meta: ServerMeta) {
        self.to_client.push_back((message, meta));
        self.sent += 1;
        if let Some(w) = self.client_reader.take() {
            w.wake();
        }
    }

    fn finish_op(&mut self, id: &str) {
        if let Some(count) = self.subscribed.get_mut(id) {
            if *count <= 1 {
                self.subscribed.remove(id);
            } else {
                *count -= 1;
            }
        }
    }
}

type Socket = Arc<Mutex<Shared>>;

fn lock(s: &Socket) -> std::sync::MutexGuard<'_, Shared> {
    s.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The server's end: a stream of what the client sent and a sink into
/// what it reads, with separate wakers.
struct ServerEnd(Socket);

/// The client is gone.
#[derive(Debug)]
struct Gone;

impl Stream for ServerEnd {
    type Item = Result<Message, Infallible>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut s = lock(&self.0);
        if let Some(m) = s.to_server.pop_front() {
            let answering = s.checker.answers_peer_close();
            s.checker.read(&m);
            // axum's WebSocket (tungstenite) answers a close frame by
            // itself when it reads one and has not sent its own: echo it.
            if let Message::Close(frame) = &m
                && !answering
                && s.checker.answers_peer_close()
            {
                s.push_to_client(
                    Message::Close(frame.clone().map(answer)),
                    ServerMeta::default(),
                );
            }
            return Poll::Ready(Some(Ok(m)));
        }
        if s.endpoints.client_gone() {
            return Poll::Ready(None);
        }
        s.server_reader = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Sink<Message> for ServerEnd {
    type Error = Gone;

    fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Gone>> {
        if lock(&self.0).endpoints.client_gone() {
            Poll::Ready(Err(Gone))
        } else {
            Poll::Ready(Ok(()))
        }
    }

    fn start_send(self: Pin<&mut Self>, item: Message) -> Result<(), Gone> {
        let mut guard = lock(&self.0);
        let s = &mut *guard;
        if s.endpoints.client_gone() {
            return Err(Gone);
        }
        let meta = match s.checker.write(&item) {
            Ok(meta) => meta,
            Err(e) => {
                let at = s.sent;
                let checker = &s.checker;
                s.violation.record(at, || {
                    format!(
                        "graphql-transport-ws violation by the server: {e}\n{}",
                        checker.transcript()
                    )
                });
                ServerMeta::default()
            }
        };
        s.push_to_client(item, meta);
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Gone>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Gone>> {
        Poll::Ready(Ok(()))
    }
}

impl Drop for ServerEnd {
    fn drop(&mut self) {
        let mut s = lock(&self.0);
        s.endpoints = endpoints_transition(s.endpoints, EndpointEvent::ServerDrop);
        if let Some(w) = s.client_reader.take() {
            w.wake();
        }
    }
}

/// A message the server sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsMessage {
    /// A text message (every `graphql-transport-ws` message).
    Text(String),
    /// A close frame: code and reason.
    Close(Option<(u16, String)>),
    /// Anything else (binary, WebSocket-level ping or pong), debug-printed.
    Other(String),
}

impl fmt::Display for WsMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(t) => f.write_str(t),
            Self::Close(Some((code, reason))) => write!(f, "close {code} {reason}"),
            Self::Close(None) => f.write_str("close"),
            Self::Other(o) => f.write_str(o),
        }
    }
}

/// What ended an operation in [`WsClient::collect_for`] other than
/// `complete`.
#[derive(Debug, Clone, PartialEq)]
pub enum OperationError {
    /// The server sent `error` with these GraphQL errors (a request
    /// error: nothing was executed).
    Error(Box<TestResponse>),
    /// The connection ended first (the last message, if any).
    Closed(Option<WsMessage>),
}

enum ParsedOpMsg {
    Next(Value),
    Complete,
    Error(Value),
    Other,
}

fn parse_op_message(text: &str) -> Option<(Option<String>, ParsedOpMsg)> {
    #[derive(Clone, Copy)]
    enum Kind {
        Next,
        Complete,
        Error,
        Other,
    }
    let mut id: Option<String> = None;
    let mut kind = Kind::Other;
    let mut payload = Value::Null;
    let top = json::parse_object_members(text.as_bytes(), |key, value| match key {
        "id" => {
            id = match value {
                Value::String(s) => Some(s),
                _ => None,
            };
        }
        "type" => {
            kind = match value {
                Value::String(ref s) if s == "next" => Kind::Next,
                Value::String(ref s) if s == "complete" => Kind::Complete,
                Value::String(ref s) if s == "error" => Kind::Error,
                _ => Kind::Other,
            };
        }
        "payload" => payload = value,
        _ => {}
    })
    .ok()?;
    if !matches!(top, TopLevel::Object) {
        return None;
    }
    let parsed = match kind {
        Kind::Next => ParsedOpMsg::Next(payload),
        Kind::Complete => ParsedOpMsg::Complete,
        Kind::Error => ParsedOpMsg::Error(payload),
        Kind::Other => ParsedOpMsg::Other,
    };
    Some((id, parsed))
}

struct Stashed {
    raw: Message,
    meta: ServerMeta,
}

/// Arrival-order buffer of stashed messages with per-operation-id index.
///
/// Invariants maintained across every operation:
/// - `slots.front()` is never `Some(None)` (leading tombstones are always trimmed).
/// - `count` equals the number of `Some` entries in `slots`.
/// - `count == 0` implies both `slots` and `by_id` are empty.
#[derive(Default)]
struct WsStash {
    slots: VecDeque<Option<Stashed>>,
    /// Sequence number of `slots[0]`.
    head: usize,
    /// Live (`Some`) entries currently in `slots`.
    count: usize,
    /// Per-operation-id queue of sequence numbers into `slots`.
    by_id: FastMap<String, VecDeque<usize>>,
}

impl WsStash {
    const fn len(&self) -> usize {
        self.count
    }

    fn push(&mut self, raw: Message, meta: ServerMeta, id: Option<&str>) {
        let seq = self.head + self.slots.len();
        if let Some(id_str) = id {
            self.index_id(id_str, seq);
        }
        self.slots.push_back(Some(Stashed { raw, meta }));
        self.count += 1;
    }

    fn push_indexed(&mut self, raw: Message, meta: ServerMeta, id_range: (usize, usize)) {
        let seq = self.head + self.slots.len();
        if let Message::Text(text) = &raw {
            self.index_id(&text.as_str()[id_range.0..id_range.1], seq);
        }
        self.slots.push_back(Some(Stashed { raw, meta }));
        self.count += 1;
    }

    fn index_id(&mut self, id_str: &str, seq: usize) {
        if let Some(queue) = self.by_id.get_mut(id_str) {
            queue.push_back(seq);
        } else {
            let mut queue = VecDeque::new();
            queue.push_back(seq);
            self.by_id.insert(id_str.to_owned(), queue);
        }
    }

    fn pop_front(&mut self) -> Option<Stashed> {
        while let Some(slot) = self.slots.pop_front() {
            self.head += 1;
            if let Some(stashed) = slot {
                self.count -= 1;
                if self.count == 0 {
                    self.slots.clear();
                    self.by_id.clear();
                } else {
                    self.trim_front();
                }
                return Some(stashed);
            }
        }
        None
    }

    fn pop_for(&mut self, id: &str) -> Option<Stashed> {
        let queue = self.by_id.get_mut(id)?;
        let mut found = None;
        while let Some(seq) = queue.pop_front() {
            if seq < self.head {
                continue;
            }
            let idx = seq - self.head;
            if let Some(stashed) = self.slots.get_mut(idx).and_then(Option::take) {
                self.count -= 1;
                found = Some(stashed);
                break;
            }
        }
        if queue.is_empty() {
            self.by_id.remove(id);
        }
        if self.count == 0 {
            self.slots.clear();
            self.by_id.clear();
        } else {
            self.trim_front();
        }
        found
    }

    fn trim_front(&mut self) {
        while matches!(self.slots.front(), Some(None)) {
            self.slots.pop_front();
            self.head += 1;
        }
    }
}

/// A `graphql-transport-ws` client connected to a [`GraphQLWs`] over an
/// in-memory socket. Dropping it hangs up.
pub struct WsClient {
    socket: Socket,
    stash: WsStash,
    /// Server close frame observed during `next_for`, retained so subsequent
    /// `next_for` calls on other operations also report `Closed(Some(...))`.
    close_frame: Option<WsMessage>,
    task: Option<tokio::task::JoinHandle<()>>,
    /// Messages taken off the socket so far.
    received: usize,
}

impl fmt::Debug for WsClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WsClient")
            .field("stashed", &self.stash.len())
            .finish_non_exhaustive()
    }
}

impl Drop for WsClient {
    fn drop(&mut self) {
        self.hang_up();
        if !std::thread::panicking() {
            let violation = lock(&self.socket).violation.take_unreported();
            if let Some(violation) = violation {
                panic!("{violation}");
            }
        }
    }
}

impl WsClient {
    /// Connect to `ws` (spawns [`GraphQLWs::serve`] on the current tokio
    /// runtime), as if upgraded from a request without headers.
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime.
    pub fn connect(ws: &GraphQLWs) -> Self {
        Self::connect_with(ws, http::Request::new(()))
    }

    /// Connect as if upgraded from `request` (its headers reach the init
    /// and operation hooks).
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime.
    pub fn connect_with(ws: &GraphQLWs, request: http::Request<()>) -> Self {
        let socket: Socket = Arc::default();
        let (parts, ()) = request.into_parts();
        let server_end = ServerEnd(Arc::clone(&socket));
        let ws = ws.clone();
        let task = tokio::spawn(async move { ws.serve(parts, server_end).await });
        Self {
            socket,
            stash: WsStash::default(),
            close_frame: None,
            task: Some(task),
            received: 0,
        }
    }

    /// Send a text message.
    pub fn send(&self, text: &str) {
        self.send_message(Message::Text(text.into()));
    }

    /// Send any WebSocket message.
    pub fn send_message(&self, message: Message) {
        let mut s = lock(&self.socket);
        if s.endpoints.client_gone() {
            return;
        }
        match check::classify_client(&message) {
            check::ClientMsg::Subscribe(id) => {
                if let Some(count) = s.subscribed.get_mut(id.as_ref()) {
                    *count = count.saturating_add(1);
                } else {
                    s.subscribed.insert(id.into_owned(), 1);
                }
            }
            check::ClientMsg::Complete(id) => {
                s.subscribed.remove(id.as_ref());
            }
            _ => {}
        }
        s.to_server.push_back(message);
        if let Some(w) = s.server_reader.take() {
            w.wake();
        }
    }

    /// Stop sending: the server sees the socket's stream end.
    pub fn hang_up(&mut self) {
        let mut s = lock(&self.socket);
        s.endpoints = endpoints_transition(s.endpoints, EndpointEvent::ClientHangUp);
        if let Some(w) = s.server_reader.take() {
            w.wake();
        }
    }

    fn observe_received_raw(&self, raw: &Message, meta: ServerMeta) {
        let Message::Text(text) = raw else {
            return;
        };
        if let Some(kind) = meta.kind {
            if matches!(kind, ServerOpKind::Complete | ServerOpKind::Error) {
                if let Some((s, e)) = meta.id {
                    lock(&self.socket).finish_op(&text.as_str()[s..e]);
                } else if let Some((Some(id), _)) = parse_op_message(text.as_str()) {
                    lock(&self.socket).finish_op(&id);
                }
            }
            return;
        }
        if lock(&self.socket).subscribed.is_empty() {
            return;
        }
        if let Some((Some(id), parsed)) = parse_op_message(text.as_str())
            && matches!(parsed, ParsedOpMsg::Complete | ParsedOpMsg::Error(_))
        {
            lock(&self.socket).finish_op(&id);
        }
    }

    /// The next message, or `None` once the server's end is gone and every
    /// message was read.
    ///
    /// # Panics
    ///
    /// On a message the server may not send at that point of the
    /// protocol (see [`WsClient`]); the message shows the transcript.
    #[track_caller]
    pub fn recv(&mut self) -> impl Future<Output = Option<WsMessage>> + '_ {
        let location = std::panic::Location::caller();
        async move { self.recv_at(location).await }
    }

    async fn recv_at(&mut self, location: &std::panic::Location<'_>) -> Option<WsMessage> {
        if let Some(stashed) = self.stash.pop_front() {
            self.observe_received_raw(&stashed.raw, stashed.meta);
            return Some(convert(stashed.raw));
        }
        let (raw, meta) =
            std::future::poll_fn(|cx| self.poll_socket_at(cx, Some(location))).await?;
        self.observe_received_raw(&raw, meta);
        Some(convert(raw))
    }

    /// Take the next raw message off the socket, checking it.
    #[track_caller]
    fn poll_socket_at(
        &mut self,
        cx: &mut Context<'_>,
        location: Option<&std::panic::Location<'_>>,
    ) -> Poll<Option<(Message, ServerMeta)>> {
        let mut s = lock(&self.socket);
        if let Some(entry) = s.to_client.pop_front() {
            let index = self.received;
            self.received += 1;
            if let Some(violation) = s.violation.take_at(index) {
                drop(s);
                match location {
                    Some(location) => panic!("{violation} (at {location})"),
                    None => panic!("{violation}"),
                }
            }
            return Poll::Ready(Some(entry));
        }
        if s.endpoints.server_gone() {
            return Poll::Ready(None);
        }
        s.client_reader = Some(cx.waker().clone());
        Poll::Pending
    }

    /// The next message if one was sent already (no waiting).
    ///
    /// # Panics
    ///
    /// As [`recv`](Self::recv).
    #[track_caller]
    pub fn try_recv(&mut self) -> Option<WsMessage> {
        if let Some(stashed) = self.stash.pop_front() {
            self.observe_received_raw(&stashed.raw, stashed.meta);
            return Some(convert(stashed.raw));
        }
        match self.poll_socket_at(&mut Context::from_waker(Waker::noop()), None) {
            Poll::Ready(Some((raw, meta))) => {
                self.observe_received_raw(&raw, meta);
                Some(convert(raw))
            }
            Poll::Ready(None) | Poll::Pending => None,
        }
    }

    /// The next text message, as a string (a close frame as
    /// `close <code> <reason>`), skipping WebSocket pings and pongs.
    ///
    /// # Panics
    ///
    /// If the connection ended.
    #[track_caller]
    pub fn recv_text(&mut self) -> impl Future<Output = String> + '_ {
        let location = std::panic::Location::caller();
        async move { self.recv_text_at(location).await }
    }

    async fn recv_text_at(&mut self, location: &std::panic::Location<'_>) -> String {
        loop {
            match self.recv_at(location).await {
                Some(WsMessage::Other(_)) => {}
                Some(m) => return m.to_string(),
                None => panic!("the connection ended (at {location})"),
            }
        }
    }

    /// Send `connection_init` (with `payload`, a JSON object) and return
    /// the server's answer (`{"type":"connection_ack"}`, or a close).
    ///
    /// # Panics
    ///
    /// As [`recv_text`](Self::recv_text).
    #[track_caller]
    pub fn init(&mut self, payload: Option<&str>) -> impl Future<Output = String> + '_ {
        let location = std::panic::Location::caller();
        let payload = payload.map(str::to_owned);
        async move {
            match payload {
                Some(p) => {
                    let mut out = String::with_capacity(p.len() + 36);
                    out.push_str(r#"{"type":"connection_init","payload":"#);
                    out.push_str(&p);
                    out.push('}');
                    self.send_message(Message::Text(out.into()));
                }
                None => self.send_message(Message::Text(Utf8Bytes::from_static(
                    r#"{"type":"connection_init"}"#,
                ))),
            }
            self.recv_text_at(location).await
        }
    }

    /// Send `subscribe` for `query` with operation id `id`.
    pub fn subscribe(&self, id: &str, query: &str) {
        self.subscribe_with(id, query, None);
    }

    /// Send `subscribe` with variables (a JSON object).
    pub fn subscribe_with(&self, id: &str, query: &str, variables: Option<Value>) {
        let mut out = String::with_capacity(id.len() + query.len() + 48);
        out.push_str(r#"{"id":"#);
        write_json_str(&mut out, id);
        out.push_str(r#","type":"subscribe","payload":{"query":"#);
        write_json_str(&mut out, query);
        if let Some(v) = variables {
            out.push_str(r#","variables":"#);
            v.write_json(&mut out);
        }
        out.push_str("}}");
        self.send_message(Message::Text(out.into()));
    }

    /// Send `complete` for operation `id` (cancel it).
    pub fn complete(&self, id: &str) {
        let mut out = String::with_capacity(id.len() + 32);
        out.push_str(r#"{"id":"#);
        write_json_str(&mut out, id);
        out.push_str(r#","type":"complete"}"#);
        self.send_message(Message::Text(out.into()));
    }

    /// The `next` payloads of operation `id` until its `complete`. Messages
    /// for other operations are kept for later [`recv`](Self::recv)s.
    ///
    /// # Panics
    ///
    /// If this client has no active subscription for `id` (never subscribed,
    /// already finished, or cancelled: nothing could arrive and it would wait
    /// for ever); on a message for `id` that is not a well-formed `next`,
    /// `error` or `complete`; as [`recv`](Self::recv).
    #[track_caller]
    pub fn collect_for(
        &mut self,
        id: &str,
    ) -> impl Future<Output = Result<Vec<TestResponse>, OperationError>> + '_ {
        let location = std::panic::Location::caller();
        if !lock(&self.socket).subscribed.contains_key(id) {
            panic!(
                "collect_for({id:?}): operation {id:?} has no active subscription (never subscribed, already finished, or cancelled)"
            );
        }
        let id = id.to_owned();
        async move {
            let mut out = Vec::new();
            loop {
                match self.next_for_subscribed(&id, location).await? {
                    Some(r) => out.push(r),
                    None => return Ok(out),
                }
            }
        }
    }

    /// The next `next` payload of operation `id`, or `None` at its
    /// `complete`. Messages for other operations are kept for later
    /// [`recv`](Self::recv)s.
    ///
    /// # Panics
    ///
    /// If this client has no active subscription for `id` (never subscribed,
    /// already finished, or cancelled: nothing could arrive and it would wait
    /// for ever); on a message for `id` that is not a well-formed `next`,
    /// `error` or `complete`; as [`recv`](Self::recv).
    #[track_caller]
    pub fn next_for(
        &mut self,
        id: &str,
    ) -> impl Future<Output = Result<Option<TestResponse>, OperationError>> + '_ {
        let location = std::panic::Location::caller();
        if !lock(&self.socket).subscribed.contains_key(id) {
            panic!(
                "next_for({id:?}): operation {id:?} has no active subscription (never subscribed, already finished, or cancelled)"
            );
        }
        let id = id.to_owned();
        async move { self.next_for_subscribed(&id, location).await }
    }

    async fn next_for_subscribed(
        &mut self,
        id: &str,
        location: &std::panic::Location<'_>,
    ) -> Result<Option<TestResponse>, OperationError> {
        loop {
            let (raw, meta) = if let Some(stashed) = self.stash.pop_for(id) {
                (stashed.raw, stashed.meta)
            } else {
                let Some(entry) =
                    std::future::poll_fn(|cx| self.poll_socket_at(cx, Some(location))).await
                else {
                    return Err(OperationError::Closed(self.close_frame.clone()));
                };
                entry
            };
            let Message::Text(text) = &raw else {
                if matches!(raw, Message::Close(_)) {
                    // Keep the close frame in the stash so a subsequent `recv()`
                    // still observes it in arrival order, and remember it for
                    // other operations awaiting `Closed(...)`.
                    let ws_msg = convert(raw.clone());
                    self.close_frame = Some(ws_msg.clone());
                    self.stash.push(raw, meta, None);
                    return Err(OperationError::Closed(Some(ws_msg)));
                }
                continue;
            };
            let text_str = text.as_str();
            if let (Some(kind), Some((id_start, id_end))) = (meta.kind, meta.id) {
                let msg_id = &text_str[id_start..id_end];
                if msg_id != id {
                    self.stash.push_indexed(raw, meta, (id_start, id_end));
                    continue;
                }
                return self.decode_fast_op_msg(id, kind, meta.payload, text_str, location);
            }
            // Fallback for escaped operation IDs or messages without pre-parsed metadata.
            let Some((msg_id, parsed)) = parse_op_message(text_str) else {
                panic!("not a JSON message (at {location}): {text_str}");
            };
            if msg_id.as_deref() != Some(id) {
                self.stash.push(raw, meta, msg_id.as_deref());
                continue;
            }
            return self.decode_parsed_op_msg(id, parsed, text_str, location);
        }
    }

    fn decode_fast_op_msg(
        &self,
        id: &str,
        kind: ServerOpKind,
        payload_range: Option<(usize, usize)>,
        text_str: &str,
        location: &std::panic::Location<'_>,
    ) -> Result<Option<TestResponse>, OperationError> {
        match kind {
            ServerOpKind::Next => {
                let decoded = match payload_range {
                    Some((ps, pe)) => response_from_json(&text_str[ps..pe]),
                    None => response_from_value(Value::Null),
                };
                match decoded {
                    Ok(r) => Ok(Some(TestResponse::new(r))),
                    Err(e) => {
                        panic!(
                            "`next` payload is not a GraphQL response ({e}) (at {location}): {text_str}"
                        );
                    }
                }
            }
            ServerOpKind::Complete => {
                lock(&self.socket).finish_op(id);
                Ok(None)
            }
            ServerOpKind::Error => {
                lock(&self.socket).finish_op(id);
                let payload = payload_range
                    .and_then(|(ps, pe)| Value::from_json(&text_str[ps..pe]).ok())
                    .unwrap_or(Value::Null);
                Err(decode_op_error_payload(payload, text_str, location))
            }
            ServerOpKind::Other => {
                panic!("unexpected message for operation {id:?} (at {location}): {text_str}");
            }
        }
    }

    #[cold]
    fn decode_parsed_op_msg(
        &self,
        id: &str,
        parsed: ParsedOpMsg,
        text_str: &str,
        location: &std::panic::Location<'_>,
    ) -> Result<Option<TestResponse>, OperationError> {
        match parsed {
            ParsedOpMsg::Next(payload) => match response_from_value(payload) {
                Ok(r) => Ok(Some(TestResponse::new(r))),
                Err(e) => {
                    panic!(
                        "`next` payload is not a GraphQL response ({e}) (at {location}): {text_str}"
                    );
                }
            },
            ParsedOpMsg::Complete => {
                lock(&self.socket).finish_op(id);
                Ok(None)
            }
            ParsedOpMsg::Error(payload) => {
                lock(&self.socket).finish_op(id);
                Err(decode_op_error_payload(payload, text_str, location))
            }
            ParsedOpMsg::Other => {
                panic!("unexpected message for operation {id:?} (at {location}): {text_str}");
            }
        }
    }

    /// Hang up and wait until the server's connection task has ended.
    ///
    /// # Panics
    ///
    /// If the connection task panicked, or if the server sent a message
    /// it may not send at that point of the protocol (also one the test
    /// did not read).
    #[track_caller]
    pub fn close(mut self) -> impl Future<Output = ()> {
        let location = std::panic::Location::caller();
        async move {
            self.hang_up();
            if let Some(task) = self.task.take() {
                task.await
                    .unwrap_or_else(|e| panic!("the connection task (at {location}): {e}"));
            }
            let violation = lock(&self.socket).violation.take_unreported();
            if let Some(violation) = violation {
                panic!("{violation} (at {location})");
            }
        }
    }
}

#[cold]
fn decode_op_error_payload(
    payload: Value,
    text_str: &str,
    location: &std::panic::Location<'_>,
) -> OperationError {
    let errors = match payload {
        Value::List(errors) => errors
            .into_iter()
            .map(error_from_value)
            .collect::<Result<Vec<_>, _>>()
            .unwrap_or_else(|e| {
                panic!("invalid `error` payload ({e}) (at {location}): {text_str}")
            }),
        _ => panic!("invalid `error` payload (at {location}): {text_str}"),
    };
    OperationError::Error(Box::new(TestResponse::new(
        artemis_server::Response::from_errors(errors),
    )))
}

/// The reply tungstenite sends to a close frame: the same frame, or
/// `1002` for a code a peer may not send (RFC 6455 §7.4).
fn answer(frame: CloseFrame) -> CloseFrame {
    let allowed = matches!(frame.code, 1000..=1003 | 1007..=1014 | 3000..=4999);
    if allowed {
        frame
    } else {
        CloseFrame {
            code: 1002,
            reason: "Protocol violation".into(),
        }
    }
}

/// Write a JSON-encoded string literal (with surrounding quotes) into `out`
/// without intermediate heap allocations.
fn write_json_str(out: &mut String, s: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push('"');
    let bytes = s.as_bytes();
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let esc = match b {
            b'"' => r#"\""#,
            b'\\' => r"\\",
            0x08 => r"\b",
            0x0C => r"\f",
            b'\n' => r"\n",
            b'\r' => r"\r",
            b'\t' => r"\t",
            0..=0x1F => {
                out.push_str(&s[start..i]);
                out.push_str(r"\u00");
                out.push(char::from(HEX[usize::from(b >> 4)]));
                out.push(char::from(HEX[usize::from(b & 0x0f)]));
                start = i + 1;
                continue;
            }
            _ => continue,
        };
        out.push_str(&s[start..i]);
        out.push_str(esc);
        start = i + 1;
    }
    out.push_str(&s[start..]);
    out.push('"');
}

fn convert(m: Message) -> WsMessage {
    match m {
        Message::Text(t) => WsMessage::Text(t.as_str().to_owned()),
        Message::Close(frame) => WsMessage::Close(
            frame.map(|CloseFrame { code, reason }| (code, reason.as_str().to_owned())),
        ),
        other => WsMessage::Other(format!("{other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    fn sink_send(server: &mut ServerEnd, msg: Message) {
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut *server).poll_ready(&mut cx),
            Poll::Ready(Ok(()))
        ));
        Pin::new(&mut *server).start_send(msg).unwrap();
    }

    /// W-18 (Bug 5a): `poll_socket` panicked on a cloned `violation` without
    /// consuming it, so calling `close()` after catching that panic panicked a
    /// second time on the same violation.
    #[tokio::test]
    async fn w18_violation_reported_at_poll_socket_is_not_reported_again_on_close() {
        let socket: Socket = Arc::default();
        let mut server = ServerEnd(Arc::clone(&socket));
        // Server writes `next` before `connection_ack`: protocol violation at index 0.
        sink_send(
            &mut server,
            Message::Text(r#"{"id":"1","type":"next","payload":{"data":{}}}"#.into()),
        );
        drop(server);

        let mut client = WsClient {
            socket,
            stash: WsStash::default(),
            close_frame: None,
            task: None,
            received: 0,
        };

        // First report: `try_recv()` hits `poll_socket` at index 0 and panics.
        let first = catch_unwind(AssertUnwindSafe(|| client.try_recv()));
        let err = first.expect_err("expected violation panic on try_recv");
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("graphql-transport-ws violation"), "{msg}");

        // Second call: `close()` must NOT panic again on the already-reported violation.
        client.close().await;
    }

    /// Table-driven conformance test pinning `violation_tag_transition` and
    /// `ViolationState` methods to `spec/WsSocket.tla` (`ViolationNext` / `ViolationReports`)
    /// across every `(ViolationTag, ViolationEvent)` pair (3 x 4 = 12).
    #[test]
    fn violation_transition_agrees_with_the_model_on_every_pair() {
        use ViolationEvent::{DrainUnreported, ReceiveMatch, ReceiveOther, Record};
        use ViolationTag::{None as VNone, Pending, Reported};

        let cases = [
            (VNone, Record, (Pending, false)),
            (VNone, ReceiveMatch, (VNone, false)),
            (VNone, ReceiveOther, (VNone, false)),
            (VNone, DrainUnreported, (VNone, false)),
            (Pending, Record, (Pending, false)),
            (Pending, ReceiveMatch, (Reported, true)),
            (Pending, ReceiveOther, (Pending, false)),
            (Pending, DrainUnreported, (Reported, true)),
            (Reported, Record, (Reported, false)),
            (Reported, ReceiveMatch, (Reported, false)),
            (Reported, ReceiveOther, (Reported, false)),
            (Reported, DrainUnreported, (Reported, false)),
        ];

        assert_eq!(cases.len(), 12);
        for (tag, event, expected) in cases {
            assert_eq!(
                violation_tag_transition(tag, event),
                expected,
                "violation_tag_transition({tag:?}, {event:?})"
            );

            // Also verify concrete `ViolationState` methods agree with the table.
            let mut concrete = match tag {
                VNone => ViolationState::None,
                Pending => ViolationState::Pending {
                    at: 1,
                    message: "boom".to_owned(),
                },
                Reported => ViolationState::Reported,
            };
            let reported = match event {
                Record => {
                    concrete.record(1, || "boom".to_owned());
                    false
                }
                ReceiveMatch => concrete.take_at(1).is_some(),
                ReceiveOther => concrete.take_at(0).is_some(),
                DrainUnreported => concrete.take_unreported().is_some(),
            };
            assert_eq!(
                (concrete.tag(), reported),
                expected,
                "concrete ViolationState({tag:?}, {event:?})"
            );
        }
    }

    /// Verify `WsStash` maintains its structural invariants (no leading tombstones,
    /// `count == live`, and `count == 0 => slots.is_empty() && by_id.is_empty()`).
    #[test]
    fn ws_stash_invariants() {
        let mut stash = WsStash::default();
        let assert_invariants = |s: &WsStash| {
            assert!(
                !matches!(s.slots.front(), Some(None)),
                "leading tombstone left in stash"
            );
            let live = s.slots.iter().filter(|slot| slot.is_some()).count();
            assert_eq!(s.count, live);
            if s.count == 0 {
                assert!(s.slots.is_empty());
                assert!(s.by_id.is_empty(), "stale by_id keys leaked: {:?}", s.by_id);
            }
        };

        stash.push(Message::Text("a1".into()), ServerMeta::default(), Some("a"));
        stash.push(Message::Text("b1".into()), ServerMeta::default(), Some("b"));
        stash.push(Message::Text("c1".into()), ServerMeta::default(), Some("c"));
        assert_invariants(&stash);

        // Pop front leaves a stale seq for "a" in `by_id` while "b"/"c" remain.
        assert_eq!(
            convert(stash.pop_front().unwrap().raw),
            WsMessage::Text("a1".into())
        );
        assert_invariants(&stash);

        // Out-of-order pop of "c" leaves a trailing tombstone; popping "b" drains
        // the stash to 0 and must clear `by_id` (including stale "a").
        assert_eq!(
            convert(stash.pop_for("c").unwrap().raw),
            WsMessage::Text("c1".into())
        );
        assert_invariants(&stash);
        assert_eq!(
            convert(stash.pop_for("b").unwrap().raw),
            WsMessage::Text("b1".into())
        );
        assert_invariants(&stash);
        assert!(stash.pop_front().is_none());
        assert!(stash.pop_for("a").is_none());
    }

    /// Verify `Drop for WsClient` reports an unreported violation when dropped
    /// cleanly without `close()`, and does NOT double-panic when already unwinding.
    #[test]
    fn drop_reports_unreported_violation_only_when_not_unwinding() {
        // Case 1: clean drop reports the pending violation once.
        let socket: Socket = Arc::default();
        let mut server = ServerEnd(Arc::clone(&socket));
        sink_send(
            &mut server,
            Message::Text(r#"{"id":"1","type":"next","payload":{"data":{}}}"#.into()),
        );
        drop(server);

        let clean_drop = catch_unwind(AssertUnwindSafe(|| {
            let _client = WsClient {
                socket: Arc::clone(&socket),
                stash: WsStash::default(),
                close_frame: None,
                task: None,
                received: 0,
            };
        }));
        let err = clean_drop.expect_err("clean drop should report unreported violation");
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("graphql-transport-ws violation"), "{msg}");
        assert_eq!(lock(&socket).violation.tag(), ViolationTag::Reported);

        // Case 2: dropping while already panicking does NOT double-panic (no abort).
        let socket2: Socket = Arc::default();
        let mut server2 = ServerEnd(Arc::clone(&socket2));
        sink_send(
            &mut server2,
            Message::Text(r#"{"id":"1","type":"next","payload":{"data":{}}}"#.into()),
        );
        drop(server2);

        let unwind_drop = catch_unwind(AssertUnwindSafe(|| {
            let _client = WsClient {
                socket: Arc::clone(&socket2),
                stash: WsStash::default(),
                close_frame: None,
                task: None,
                received: 0,
            };
            panic!("test assertion failed first");
        }));
        let err = unwind_drop.expect_err("expected original test panic");
        let msg = err.downcast_ref::<&str>().copied().unwrap_or_default();
        assert_eq!(msg, "test assertion failed first");
    }

    fn client_with_violation() -> WsClient {
        let socket: Socket = Arc::default();
        let mut server = ServerEnd(Arc::clone(&socket));
        sink_send(
            &mut server,
            Message::Text(r#"{"id":"1","type":"next","payload":{"data":{}}}"#.into()),
        );
        drop(server);
        WsClient {
            socket,
            stash: WsStash::default(),
            close_frame: None,
            task: None,
            received: 0,
        }
    }

    #[test]
    fn try_recv_reports_caller_location() {
        let mut client = client_with_violation();
        let mut expected_line = 0;
        let (msg, file, line) = crate::test_panic::capture(|| {
            expected_line = line!() + 1;
            let _ = client.try_recv();
        });
        assert!(msg.contains("graphql-transport-ws violation"), "{msg}");
        assert_eq!(file, file!());
        assert_eq!(line, expected_line);
    }

    #[tokio::test]
    async fn recv_and_close_report_caller_location() {
        let mut client = client_with_violation();
        let expected_line = line!() + 2;
        let err = tokio::spawn(async move {
            let _ = client.recv().await;
        })
        .await
        .expect_err("expected violation panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("graphql-transport-ws violation"), "{msg}");
        assert!(
            msg.contains(&format!("{}:{expected_line}:", file!())),
            "{msg}"
        );

        let client = client_with_violation();
        let expected_line = line!() + 2;
        let err = tokio::spawn(async move {
            client.close().await;
        })
        .await
        .expect_err("expected violation panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("graphql-transport-ws violation"), "{msg}");
        assert!(
            msg.contains(&format!("{}:{expected_line}:", file!())),
            "{msg}"
        );

        let socket: Socket = Arc::default();
        let mut client = WsClient {
            socket,
            stash: WsStash::default(),
            close_frame: None,
            task: None,
            received: 0,
        };
        client.task = Some(tokio::spawn(async { panic!("task boom") }));
        let expected_line = line!() + 2;
        let err = tokio::spawn(async move {
            client.close().await;
        })
        .await
        .expect_err("expected task panic")
        .into_panic();
        let msg = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("the connection task"), "{msg}");
        assert!(
            msg.contains(&format!("{}:{expected_line}:", file!())),
            "{msg}"
        );
    }

    #[tokio::test]
    async fn next_for_interleaved_escaped_operation_ids_uses_fallback_cleanly() {
        use artemis_server::{Server, stream};

        let server = Server::builder()
            .sdl("type Query { ok: Boolean } type Subscription { count(to: Int!): Int! }")
            .query("ok", |_| Ok(true))
            .subscription("count", |ctx| Ok(stream::iter(1..=ctx.arg::<i64>("to")?)))
            .build()
            .unwrap();
        let ws = GraphQLWs::new(server);
        let mut client = WsClient::connect(&ws);
        assert_eq!(client.init(None).await, r#"{"type":"connection_ack"}"#);

        let id_a = r#"op"a\1"#;
        let id_b = r#"op"b\2"#;
        client.subscribe(id_a, "subscription { count(to: 2) }");
        client.subscribe(id_b, "subscription { count(to: 1) }");
        // Collect `id_b` first so `id_a`'s escaped-ID frames are stashed and retrieved.
        let b = client.collect_for(id_b).await.unwrap();
        assert_eq!(b.len(), 1);
        b[0].assert_data(r#"{"count":1}"#);
        let a = client.collect_for(id_a).await.unwrap();
        assert_eq!(a.len(), 2);
        a[1].assert_data(r#"{"count":2}"#);
        client.close().await;
    }
}
