//! In-process HTTP against an `artemis-axum` service (feature `http`).
//!
//! [`HttpTester`] calls any `tower::Service` taking `http::Request<Body>` —
//! an `artemis_axum::GraphQL` service or an axum `Router` with it mounted
//! — directly, without a socket: build a GraphQL-over-HTTP request (POST or
//! GET), send it, and read the [`HttpResponse`]: status, headers, the body
//! decoded back into a [`TestResponse`], an event stream's events, or a
//! `multipart/mixed` response's parts. The service's futures run on the
//! caller's runtime (use `#[tokio::test]`: SSE keep-alives use tokio's
//! timer).
//!
//! ```
//! use artemis_axum::GraphQL;
//! use artemis_server::Server;
//! use artemis_test::http::HttpTester;
//!
//! let server = Server::builder()
//!     .sdl("type Query { hello(name: String!): String! }")
//!     .query("hello", |ctx| Ok(format!("Hello, {}!", ctx.arg::<String>("name")?)))
//!     .build()
//!     .unwrap();
//! let http = HttpTester::new(GraphQL::new(server));
//!
//! let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
//! rt.block_on(async {
//!     let response = http
//!         .post("query($n: String!) { hello(name: $n) }")
//!         .variable("n", "Ada")
//!         .send()
//!         .await;
//!     response.assert_status(200);
//!     assert_eq!(response.content_type(), "application/graphql-response+json; charset=utf-8");
//!     response.graphql().assert_data(r#"{"hello":"Hello, Ada!"}"#);
//!
//!     // GET: the same parameters in the query string.
//!     let response = http.get("{ hello(name: \"Bob\") }").send().await;
//!     response.graphql().assert_ok();
//! });
//! ```

use std::borrow::Cow;
use std::convert::Infallible;
use std::fmt;
use std::future::Future;

use artemis_core::{OrderedMap, Value};
use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use http_body_util::BodyExt;
use tower::Service;

const GRAPHQL_RESPONSE_JSON: &str = "application/graphql-response+json";

use crate::decode::response_from_json;
use crate::incremental::Incremental;
use crate::path::truncate;
use crate::response::TestResponse;
use crate::stream::incremental_or_panic;

/// Sends GraphQL-over-HTTP requests to a `tower::Service` in process.
#[derive(Debug, Clone)]
pub struct HttpTester<S> {
    service: S,
    path: Cow<'static, str>,
}

impl<S> HttpTester<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible> + Clone,
{
    /// A tester sending requests to `service` at `/graphql`.
    pub fn new(service: S) -> Self {
        Self {
            service,
            path: Cow::Borrowed("/graphql"),
        }
    }

    /// Send requests to `path` (with its query string, if any) instead of
    /// `/graphql`.
    #[must_use]
    pub fn at(mut self, path: impl Into<String>) -> Self {
        self.path = Cow::Owned(path.into());
        self
    }

    /// A POST request with an `application/json` body for `query`.
    pub fn post(&self, query: impl Into<String>) -> HttpRequest<'_, S> {
        self.request(Method::POST, query)
    }

    /// A GET request with `query` (and variables, …) in the query string.
    pub fn get(&self, query: impl Into<String>) -> HttpRequest<'_, S> {
        self.request(Method::GET, query)
    }

    fn request(&self, method: Method, query: impl Into<String>) -> HttpRequest<'_, S> {
        HttpRequest {
            tester: self,
            inner: HttpRequestInner {
                method,
                query: query.into(),
                operation_name: None,
                variables: None,
                extensions: None,
                accept: HeaderValue::from_static(GRAPHQL_RESPONSE_JSON),
                headers: Vec::new(),
                body: None,
            },
        }
    }

    /// Send a request built by hand and read the whole response body.
    ///
    /// # Panics
    ///
    /// If reading the response body fails.
    #[track_caller]
    pub fn send(&self, request: http::Request<Body>) -> impl Future<Output = HttpResponse> + '_ {
        let location = std::panic::Location::caller();
        async move {
            let response = self.call(request).await;
            let (parts, body) = response.into_parts();
            let body = body
                .collect()
                .await
                .unwrap_or_else(|e| panic!("reading the response body (at {location}): {e}"))
                .to_bytes();
            HttpResponse {
                status: parts.status,
                headers: parts.headers,
                body,
            }
        }
    }

    /// Send a request built by hand; the response with its body unread
    /// (for an event stream: see [`SseStream`]).
    pub async fn call(&self, request: http::Request<Body>) -> http::Response<Body> {
        let mut service = self.service.clone();
        std::future::poll_fn(|cx| service.poll_ready(cx))
            .await
            .unwrap_or_else(|e| match e {});
        service.call(request).await.unwrap_or_else(|e| match e {})
    }
}

/// Non-generic request builder state so request formatting is compiled once
/// regardless of how many `tower::Service` types use [`HttpTester`].
struct HttpRequestInner {
    method: Method,
    query: String,
    operation_name: Option<String>,
    variables: Option<OrderedMap<String, Value>>,
    extensions: Option<OrderedMap<String, Value>>,
    accept: HeaderValue,
    headers: Vec<(HeaderName, HeaderValue)>,
    body: Option<String>,
}

impl HttpRequestInner {
    #[track_caller]
    fn into_request(self, path: &str) -> http::Request<Body> {
        let mut builder = http::Request::builder().method(self.method.clone());
        let body = if self.method == Method::GET {
            let mut uri = String::with_capacity(path.len() + self.query.len() + 16);
            uri.push_str(path);
            uri.push(if uri.contains('?') { '&' } else { '?' });
            uri.push_str("query=");
            percent_encode_into(&mut uri, &self.query);
            if let Some(name) = self.operation_name {
                uri.push_str("&operationName=");
                percent_encode_into(&mut uri, &name);
            }
            if let Some(v) = self.variables {
                uri.push_str("&variables=");
                let encoded = Value::Object(v).to_json_string();
                percent_encode_into(&mut uri, &encoded);
            }
            if let Some(e) = self.extensions {
                uri.push_str("&extensions=");
                let encoded = Value::Object(e).to_json_string();
                percent_encode_into(&mut uri, &encoded);
            }
            builder = builder.uri(uri);
            Body::empty()
        } else {
            builder = builder
                .uri(path)
                .header(http::header::CONTENT_TYPE, "application/json");
            let json = self.body.unwrap_or_else(|| {
                let mut out = String::with_capacity(self.query.len() + 32);
                out.push_str(r#"{"query":"#);
                Value::String(self.query).write_json(&mut out);
                if let Some(name) = self.operation_name {
                    out.push_str(r#","operationName":"#);
                    Value::String(name).write_json(&mut out);
                }
                if let Some(v) = self.variables {
                    out.push_str(r#","variables":"#);
                    Value::Object(v).write_json(&mut out);
                }
                if let Some(e) = self.extensions {
                    out.push_str(r#","extensions":"#);
                    Value::Object(e).write_json(&mut out);
                }
                out.push('}');
                out
            });
            Body::from(json)
        };
        builder = builder.header(http::header::ACCEPT, self.accept);
        for (name, value) in self.headers {
            builder = builder.header(name, value);
        }
        builder.body(body).expect("a valid request")
    }
}

/// A GraphQL-over-HTTP request being built by an [`HttpTester`].
#[must_use = "a request does nothing until it is sent"]
pub struct HttpRequest<'t, S> {
    tester: &'t HttpTester<S>,
    inner: HttpRequestInner,
}

impl<S> fmt::Debug for HttpRequest<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpRequest")
            .field("method", &self.inner.method)
            .field("query", &self.inner.query)
            .finish_non_exhaustive()
    }
}

impl<S> HttpRequest<'_, S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible> + Clone,
{
    /// Set one variable.
    pub fn variable(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.inner
            .variables
            .get_or_insert_with(OrderedMap::new)
            .insert(name.into(), value.into());
        self
    }

    /// Set all variables from a JSON object.
    ///
    /// # Panics
    ///
    /// If `json` is not a JSON object.
    #[track_caller]
    pub fn variables_json(mut self, json: &str) -> Self {
        match Value::from_json(json) {
            Ok(Value::Object(map)) => self.inner.variables = Some(map),
            _ => panic!("variables must be a JSON object: {json}"),
        }
        self
    }

    /// Select the operation to run.
    pub fn operation_name(mut self, name: impl Into<String>) -> Self {
        self.inner.operation_name = Some(name.into());
        self
    }

    /// Set one entry of `extensions`.
    pub fn extension(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.inner
            .extensions
            .get_or_insert_with(OrderedMap::new)
            .insert(name.into(), value.into());
        self
    }

    /// Add a header (`accept` replaces the default
    /// `application/graphql-response+json`).
    ///
    /// # Panics
    ///
    /// If `name` or `value` is not a valid header.
    #[track_caller]
    pub fn header(mut self, name: &str, value: &str) -> Self {
        let name = HeaderName::try_from(name).expect("a valid header name");
        let value = HeaderValue::try_from(value).expect("a valid header value");
        if name == http::header::ACCEPT {
            self.inner.accept = value;
        } else {
            self.inner.headers.push((name, value));
        }
        self
    }

    /// Set `Accept`.
    #[track_caller]
    pub fn accept(mut self, value: &str) -> Self {
        self.inner.accept = HeaderValue::try_from(value).expect("a valid header value");
        self
    }

    /// Send `body` as the POST body instead of the JSON built from the
    /// query, variables, … (for malformed-request tests).
    pub fn raw_body(mut self, body: impl Into<String>) -> Self {
        self.inner.body = Some(body.into());
        self
    }

    /// The `http::Request` this sends.
    #[track_caller]
    pub fn into_request(self) -> http::Request<Body> {
        self.inner.into_request(&self.tester.path)
    }

    /// Send the request and read the whole response.
    pub async fn send(self) -> HttpResponse {
        let tester = self.tester;
        tester.send(self.into_request()).await
    }

    /// Send with `Accept: text/event-stream` and read the event stream as
    /// it arrives (for subscriptions that do not end by themselves).
    pub async fn sse(self) -> SseStream {
        let tester = self.tester;
        let request = self.accept("text/event-stream").into_request();
        SseStream::new(tester.call(request).await)
    }

    /// Send with `Accept: multipart/mixed` and merge the parts of the
    /// incremental response (a single part when nothing is deferred).
    ///
    /// # Panics
    ///
    /// If the response is not `200 multipart/mixed` with well-formed parts
    /// that merge (see [`merge_incremental`](crate::merge_incremental)).
    #[track_caller]
    pub fn multipart(self) -> impl Future<Output = Incremental> {
        let location = std::panic::Location::caller();
        let request = self.accept("multipart/mixed");
        async move {
            let response = request.send().await;
            if response.status != StatusCode::OK {
                panic!(
                    "expected status 200 for a multipart response (at {location}), got {response:?}"
                );
            }
            let parts = response.multipart_parts_at(location);
            incremental_or_panic(parts, location)
        }
    }
}

/// A response read to the end.
#[derive(Clone)]
pub struct HttpResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

impl fmt::Debug for HttpResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {} {}",
            self.status,
            self.content_type(),
            truncate(&String::from_utf8_lossy(&self.body), 4000)
        )
    }
}

impl HttpResponse {
    /// The status.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// The headers.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// A header's value, if present and text.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    /// The `Content-Type` (empty if absent).
    pub fn content_type(&self) -> &str {
        self.header("content-type").unwrap_or("")
    }

    /// The body.
    pub fn bytes(&self) -> &Bytes {
        &self.body
    }

    /// The body as text.
    ///
    /// # Panics
    ///
    /// If the body is not UTF-8.
    #[track_caller]
    pub fn text(&self) -> &str {
        std::str::from_utf8(&self.body).expect("a UTF-8 body")
    }

    /// Assert the status code.
    ///
    /// # Panics
    ///
    /// If it differs; the message shows the response.
    #[track_caller]
    pub fn assert_status(&self, status: u16) -> &Self {
        assert!(
            self.status.as_u16() == status,
            "expected status {status}, got {self:?}"
        );
        self
    }

    /// The body decoded as one GraphQL response (with the in-process
    /// assertions).
    ///
    /// # Panics
    ///
    /// If the body is not a GraphQL response.
    #[track_caller]
    pub fn graphql(&self) -> TestResponse {
        match std::str::from_utf8(&self.body)
            .map_err(|e| e.to_string())
            .and_then(response_from_json)
        {
            Ok(r) => TestResponse::new(r),
            Err(e) => panic!("the body is not a GraphQL response ({e}): {self:?}"),
        }
    }

    /// The parts of a `multipart/mixed` response, each decoded as a
    /// GraphQL response.
    ///
    /// # Panics
    ///
    /// If the response is not well-formed `multipart/mixed`.
    #[track_caller]
    pub fn multipart_parts(&self) -> Vec<TestResponse> {
        self.multipart_parts_at(std::panic::Location::caller())
    }

    fn multipart_parts_at(&self, location: &std::panic::Location<'_>) -> Vec<TestResponse> {
        match parse_multipart(self.content_type(), self.text()) {
            Ok(parts) => parts.into_iter().map(TestResponse::new).collect(),
            Err(e) => panic!("not a multipart GraphQL response (at {location}): {e}\n{self:?}"),
        }
    }

    /// The events of a `text/event-stream` body (keep-alive comments
    /// skipped).
    ///
    /// # Panics
    ///
    /// If the body ends inside an event (the stream was cut) or an event
    /// is not UTF-8.
    #[track_caller]
    pub fn sse_events(&self) -> Vec<SseEvent> {
        let mut pos = 0;
        let mut events = Vec::new();
        loop {
            match next_sse_block(&self.body, &mut pos, 0) {
                Ok(Some(raw)) => {
                    if let SseItem::Event(e) = parse_block(raw) {
                        events.push(e);
                    }
                }
                Ok(None) => break,
                Err(e) => panic!("{e}: {self:?}"),
            }
        }
        if let Err(e) = finish_sse(&self.body[pos..]) {
            panic!("{e}: {self:?}");
        }
        events
    }

    /// The GraphQL responses of a GraphQL-over-SSE body: the `next`
    /// events' data, decoded.
    ///
    /// # Panics
    ///
    /// Unless the body is a whole GraphQL-over-SSE stream (spec/SseReader.tla):
    /// `next` events (and comments), then `complete`, then nothing; also if
    /// the body ends inside an event, or an event's data is not a GraphQL
    /// response.
    #[track_caller]
    pub fn sse_responses(&self) -> Vec<TestResponse> {
        // The whole body is split into events first, so that a framing
        // error (an event that is not UTF-8, a body cut inside an event) is
        // reported before anything the GraphQL-over-SSE checks would refuse.
        let mut pos = 0;
        let mut blocks = Vec::new();
        loop {
            match next_sse_block(&self.body, &mut pos, 0) {
                Ok(Some(raw)) => blocks.push(raw),
                Ok(None) => break,
                Err(e) => panic!("{e}: {self:?}"),
            }
        }
        if let Err(e) = finish_sse(&self.body[pos..]) {
            panic!("{e}: {self:?}");
        }
        let mut state = SseState::Open;
        let mut out = Vec::new();
        let mut i = 0usize;
        for block in blocks {
            let item = parse_block_ref(block);
            let input = SseInput::of_ref(&item);
            state = match sse_transition(state, input) {
                Ok(next) => next,
                Err(e) => panic!("{e} (item {i}): {self:?}"),
            };
            if let SseItemRef::Event { event, data } = item
                && input == SseInput::Next
            {
                match response_from_json(&data) {
                    Ok(r) => out.push(TestResponse::new(r)),
                    Err(e) => {
                        let ev = SseEvent {
                            event: event.map(str::to_owned),
                            data: data.into_owned(),
                        };
                        panic!("event data is not a GraphQL response ({e}): {ev:?}");
                    }
                }
            }
            i += 1;
        }
        if let Err(e) = sse_transition(state, SseInput::End) {
            panic!("{e} (item {i}): {self:?}");
        }
        out
    }
}

/// One Server-Sent Event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    /// The `event:` field.
    pub event: Option<String>,
    /// The `data:` lines, joined with `\n`.
    pub data: String,
}

impl SseEvent {
    /// The data decoded as a GraphQL response.
    ///
    /// # Panics
    ///
    /// If it is not one.
    #[track_caller]
    pub fn graphql(&self) -> TestResponse {
        match response_from_json(&self.data) {
            Ok(r) => TestResponse::new(r),
            Err(e) => panic!("event data is not a GraphQL response ({e}): {self:?}"),
        }
    }
}

/// An event or a comment (a block of `:` lines, or of fields this reader
/// ignores) of an event stream.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SseItem {
    Event(SseEvent),
    Comment,
}

/// Borrowed counterpart of [`SseItem`], avoiding String allocations on the
/// hot path of `sse_responses` and `SseStream::next_response`.
enum SseItemRef<'a> {
    Event {
        event: Option<&'a str>,
        data: Cow<'a, str>,
    },
    Comment,
}

impl SseItemRef<'_> {
    fn into_owned(self) -> SseItem {
        match self {
            Self::Comment => SseItem::Comment,
            Self::Event { event, data } => SseItem::Event(SseEvent {
                event: event.map(str::to_owned),
                data: data.into_owned(),
            }),
        }
    }
}

/// Find the offset of the first `b"\n\n"` in `bytes`, starting at `from`.
#[inline]
fn find_blank_line(bytes: &[u8], from: usize) -> Option<usize> {
    let mut i = from;
    let len = bytes.len();
    if len.saturating_sub(i) < 32 {
        while i + 1 < len {
            if bytes[i] == b'\n' && bytes[i + 1] == b'\n' {
                return Some(i);
            }
            i += 1;
        }
        return None;
    }
    while i + 1 < len {
        // Scan for `\n`, then check the following byte.
        let rel = bytes[i..len - 1].iter().position(|&b| b == b'\n')?;
        let at = i + rel;
        if bytes[at + 1] == b'\n' {
            return Some(at);
        }
        i = at + 1;
    }
    None
}

/// Slice the next complete SSE block (up to and including its trailing
/// `\n\n`) out of `bytes[*pos..]`, starting the search at `scan_from.max(*pos)`.
fn next_sse_block<'a>(
    bytes: &'a [u8],
    pos: &mut usize,
    scan_from: usize,
) -> Result<Option<&'a str>, String> {
    let start = scan_from.max(*pos);
    let Some(end) = find_blank_line(bytes, start) else {
        return Ok(None);
    };
    let block_start = *pos;
    let next_pos = end + 2;
    *pos = next_pos;
    std::str::from_utf8(&bytes[block_start..next_pos])
        .map(Some)
        .map_err(|e| format!("an event is not UTF-8 ({e})"))
}

fn finish_sse(remaining: &[u8]) -> Result<(), String> {
    if remaining.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "the body ends inside an event ({:?} left)",
            String::from_utf8_lossy(remaining)
        ))
    }
}

/// Splits event stream bytes into items. Bytes are buffered until a blank
/// line ends the block, so a frame boundary may fall anywhere, inside a
/// line or a multi-byte character (E-3).
///
/// Tracks a read cursor (`pos`) and a scan high-water mark (`scanned`) so
/// every incoming byte is scanned once and the buffer is compacted at most
/// amortized O(1) times instead of draining on every event.
#[derive(Debug, Default)]
struct SseDecoder {
    buf: Vec<u8>,
    pos: usize,
    scanned: usize,
}

impl SseDecoder {
    fn push(&mut self, bytes: &[u8]) {
        if self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
            self.scanned = 0;
        } else if self.pos >= 4096 && self.pos * 2 >= self.buf.len() {
            let remaining = self.buf.len() - self.pos;
            self.buf.copy_within(self.pos.., 0);
            self.buf.truncate(remaining);
            self.scanned = self.scanned.saturating_sub(self.pos);
            self.pos = 0;
        }
        self.buf.extend_from_slice(bytes);
    }

    /// The next complete block as a borrowed `&str`, if the buffer holds one.
    fn next_block(&mut self) -> Result<Option<&str>, String> {
        let scan_from = self.scanned.saturating_sub(1).max(self.pos);
        match next_sse_block(&self.buf, &mut self.pos, scan_from) {
            Ok(Some(block)) => {
                self.scanned = self.pos;
                Ok(Some(block))
            }
            Ok(None) => {
                self.scanned = self.buf.len();
                Ok(None)
            }
            Err(e) => {
                self.scanned = self.pos;
                Err(e)
            }
        }
    }

    /// The body ended: nothing may be left (E-1: an event cut off by the
    /// end of the body).
    fn finish(&self) -> Result<(), String> {
        debug_assert!(self.pos <= self.scanned && self.scanned <= self.buf.len());
        finish_sse(&self.buf[self.pos..])
    }
}

/// Where a GraphQL-over-SSE stream is (spec/SseReader.tla).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SseState {
    /// Before `complete`.
    Open,
    /// `complete` was read; only the end of the body may follow.
    Completed,
    /// The body ended after `complete`.
    Ended,
}

/// What the reader gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SseInput {
    /// A comment (the opening one, keep-alives).
    Comment,
    Next,
    Complete,
    /// Any other event.
    Other,
    /// The end of the body (at an event boundary; a cut inside an event is
    /// the decoder's error).
    End,
}

impl SseInput {
    fn of_ref(item: &SseItemRef<'_>) -> Self {
        match item {
            SseItemRef::Comment => Self::Comment,
            SseItemRef::Event { event, .. } => match *event {
                Some("next") => Self::Next,
                Some("complete") => Self::Complete,
                _ => Self::Other,
            },
        }
    }
}

/// The only place the stream's state changes.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn sse_transition(state: SseState, input: SseInput) -> Result<SseState, &'static str> {
    match state {
        SseState::Open => match input {
            SseInput::Comment | SseInput::Next => Ok(SseState::Open),
            SseInput::Complete => Ok(SseState::Completed),
            SseInput::Other => Err("an event that is neither `next` nor `complete`"),
            SseInput::End => Err("the body ended without `complete`"),
        },
        SseState::Completed => match input {
            SseInput::End => Ok(SseState::Ended),
            SseInput::Comment | SseInput::Next | SseInput::Complete | SseInput::Other => {
                Err("something after `complete`")
            }
        },
        SseState::Ended => match input {
            SseInput::Comment
            | SseInput::Next
            | SseInput::Complete
            | SseInput::Other
            | SseInput::End => Err("the body already ended"),
        },
    }
}

/// Explicit lifecycle of [`SseStream`] across both `next_event()` / `collect()`
/// and `next_response()` (spec/SseReader.tla).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SseStreamState {
    /// Body is still open and everything seen so far is valid GraphQL-over-SSE.
    Open,
    /// `complete` was read; only the end of the body may follow.
    Completed,
    /// Body is still open, and a raw `next_event()` read an item that violates
    /// GraphQL-over-SSE; retained so a later `next_response()` reports it.
    ProtocolError(&'static str),
    /// Body ended cleanly after `complete`: both `next_response` and
    /// `next_event` are fused and return `None`.
    Ended,
    /// Body ended cleanly at an event boundary without a valid GraphQL-over-SSE
    /// sequence: `next_event` is fused (`None`); `next_response` panics with
    /// the recorded error.
    EndedInvalid(&'static str),
    /// A framing error occurred (non-UTF-8 block or a truncated trailing event).
    FramingError,
}

/// One event fed into [`sse_stream_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SseStreamEvent {
    Input(SseInput),
    FramingError,
}

/// The only place [`SseStream`]'s state changes.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn sse_stream_transition(
    state: SseStreamState,
    event: SseStreamEvent,
) -> SseStreamState {
    match event {
        SseStreamEvent::FramingError => match state {
            SseStreamState::Open
            | SseStreamState::Completed
            | SseStreamState::ProtocolError(_)
            | SseStreamState::Ended
            | SseStreamState::EndedInvalid(_)
            | SseStreamState::FramingError => SseStreamState::FramingError,
        },
        SseStreamEvent::Input(input) => match state {
            SseStreamState::Open => match sse_transition(SseState::Open, input) {
                Ok(SseState::Open) => SseStreamState::Open,
                Ok(SseState::Completed) => SseStreamState::Completed,
                Ok(SseState::Ended) => SseStreamState::Ended,
                Err(e) if input == SseInput::End => SseStreamState::EndedInvalid(e),
                Err(e) => SseStreamState::ProtocolError(e),
            },
            SseStreamState::Completed => match sse_transition(SseState::Completed, input) {
                Ok(SseState::Open) => SseStreamState::Open,
                Ok(SseState::Completed) => SseStreamState::Completed,
                Ok(SseState::Ended) => SseStreamState::Ended,
                Err(e) if input == SseInput::End => SseStreamState::EndedInvalid(e),
                Err(e) => SseStreamState::ProtocolError(e),
            },
            SseStreamState::ProtocolError(e) => match input {
                SseInput::End => SseStreamState::EndedInvalid(e),
                SseInput::Comment | SseInput::Next | SseInput::Complete | SseInput::Other => {
                    SseStreamState::ProtocolError(e)
                }
            },
            state @ (SseStreamState::Ended
            | SseStreamState::EndedInvalid(_)
            | SseStreamState::FramingError) => match input {
                SseInput::Comment
                | SseInput::Next
                | SseInput::Complete
                | SseInput::Other
                | SseInput::End => state,
            },
        },
    }
}

/// Parse one block (up to and including its blank line) without allocating
/// when there is at most one `data:` line.
fn parse_block_ref(raw: &str) -> SseItemRef<'_> {
    // Fast paths for the exact shapes GraphQL-over-SSE emits.
    if raw == ":\n\n" {
        return SseItemRef::Comment;
    }
    if raw == "event: complete\ndata:\n\n" {
        return SseItemRef::Event {
            event: Some("complete"),
            data: Cow::Borrowed(""),
        };
    }
    if let Some(rest) = raw.strip_prefix("event: next\ndata: ")
        && let Some(data) = rest.strip_suffix("\n\n")
        && !data.as_bytes().iter().any(|&b| b == b'\n' || b == b'\r')
    {
        return SseItemRef::Event {
            event: Some("next"),
            data: Cow::Borrowed(data),
        };
    }
    let mut event: Option<&str> = None;
    let mut data: Option<Cow<'_, str>> = None;
    for line in raw.lines() {
        if line.starts_with(':') || line.is_empty() {
            continue;
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => event = Some(value),
            "data" => match &mut data {
                Some(d) => {
                    let owned = d.to_mut();
                    owned.push('\n');
                    owned.push_str(value);
                }
                None => data = Some(Cow::Borrowed(value)),
            },
            _ => {}
        }
    }
    if event.is_none() && data.is_none() {
        return SseItemRef::Comment;
    }
    SseItemRef::Event {
        event,
        data: data.unwrap_or(Cow::Borrowed("")),
    }
}

/// Parse one block (up to and including its blank line).
fn parse_block(raw: &str) -> SseItem {
    parse_block_ref(raw).into_owned()
}

/// An event stream being read as it arrives.
pub struct SseStream {
    status: StatusCode,
    headers: HeaderMap,
    body: Body,
    decoder: SseDecoder,
    /// The explicit stream lifecycle shared by `next_event` and `next_response`.
    state: SseStreamState,
}

impl fmt::Debug for SseStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SseStream")
            .field("status", &self.status)
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl SseStream {
    fn new(response: http::Response<Body>) -> Self {
        let (parts, body) = response.into_parts();
        Self {
            status: parts.status,
            headers: parts.headers,
            body,
            decoder: SseDecoder::default(),
            state: SseStreamState::Open,
        }
    }

    /// The status.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// The headers.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The next item, or `None` once the body ends.
    async fn next_item(&mut self, location: &std::panic::Location<'_>) -> Option<SseItem> {
        match self.state {
            SseStreamState::Ended | SseStreamState::EndedInvalid(_) => return None,
            SseStreamState::FramingError => {
                panic!(
                    "event stream already failed framing ({} event stream, at {location})",
                    self.status
                );
            }
            SseStreamState::Open | SseStreamState::Completed | SseStreamState::ProtocolError(_) => {
            }
        }
        loop {
            match self.decoder.next_block() {
                Ok(Some(block)) => {
                    let item = parse_block_ref(block);
                    let input = SseInput::of_ref(&item);
                    self.state = sse_stream_transition(self.state, SseStreamEvent::Input(input));
                    return Some(item.into_owned());
                }
                Ok(None) => {}
                Err(e) => {
                    self.state = sse_stream_transition(self.state, SseStreamEvent::FramingError);
                    panic!("{e} ({} event stream, at {location})", self.status);
                }
            }
            let Some(frame) = self.body.frame().await else {
                if let Err(e) = self.decoder.finish() {
                    self.state = sse_stream_transition(self.state, SseStreamEvent::FramingError);
                    panic!("{e} ({} event stream, at {location})", self.status);
                }
                self.state =
                    sse_stream_transition(self.state, SseStreamEvent::Input(SseInput::End));
                return None;
            };
            let frame =
                frame.unwrap_or_else(|e| panic!("reading the event stream (at {location}): {e}"));
            if let Ok(data) = frame.into_data() {
                self.decoder.push(&data);
            }
        }
    }

    /// The next event (keep-alive comments skipped), or `None` once the
    /// body ends.
    ///
    /// # Panics
    ///
    /// If the body ends inside an event, or an event is not UTF-8.
    #[track_caller]
    pub fn next_event(&mut self) -> impl Future<Output = Option<SseEvent>> + '_ {
        let location = std::panic::Location::caller();
        async move { self.next_event_at(location).await }
    }

    async fn next_event_at(&mut self, location: &std::panic::Location<'_>) -> Option<SseEvent> {
        loop {
            match self.next_item(location).await? {
                SseItem::Event(e) => return Some(e),
                SseItem::Comment => {}
            }
        }
    }

    /// The next GraphQL response (`next` event), or `None` once `complete`
    /// and the end of the body have been read (fused thereafter).
    ///
    /// # Panics
    ///
    /// If the body ends without `complete` (the stream was cut, or the
    /// response is not an event stream), on anything after `complete`, on
    /// another event, or on data that is not a GraphQL response.
    #[track_caller]
    pub fn next_response(&mut self) -> impl Future<Output = Option<TestResponse>> + '_ {
        let location = std::panic::Location::caller();
        async move {
            match self.state {
                SseStreamState::Ended => return None,
                SseStreamState::ProtocolError(e) | SseStreamState::EndedInvalid(e) => {
                    panic!("{e}: {} event stream (at {location})", self.status);
                }
                SseStreamState::FramingError => {
                    panic!(
                        "event stream already failed framing ({} event stream, at {location})",
                        self.status
                    );
                }
                SseStreamState::Open | SseStreamState::Completed => {}
            }
            loop {
                match self.decoder.next_block() {
                    Ok(Some(block)) => {
                        let item = parse_block_ref(block);
                        let input = SseInput::of_ref(&item);
                        self.state =
                            sse_stream_transition(self.state, SseStreamEvent::Input(input));
                        match self.state {
                            SseStreamState::Open => {
                                if let (SseInput::Next, SseItemRef::Event { event, data }) =
                                    (input, item)
                                {
                                    match response_from_json(&data) {
                                        Ok(r) => return Some(TestResponse::new(r)),
                                        Err(e) => {
                                            let ev = SseEvent {
                                                event: event.map(str::to_owned),
                                                data: data.into_owned(),
                                            };
                                            panic!(
                                                "event data is not a GraphQL response ({e}) (at {location}): {ev:?}"
                                            );
                                        }
                                    }
                                }
                            }
                            // Drain to EOF after `complete` so trailing events,
                            // comments, or truncated frames are reported instead
                            // of silently accepted (spec/SseReader.tla).
                            SseStreamState::Completed => {}
                            SseStreamState::ProtocolError(e) | SseStreamState::EndedInvalid(e) => {
                                let owned = Some(item.into_owned());
                                panic!(
                                    "{e}: {} event stream (at {location}), got {owned:?}",
                                    self.status
                                );
                            }
                            SseStreamState::Ended => return None,
                            SseStreamState::FramingError => {
                                panic!(
                                    "event stream already failed framing ({} event stream, at {location})",
                                    self.status
                                );
                            }
                        }
                        continue;
                    }
                    Ok(None) => {}
                    Err(e) => {
                        self.state =
                            sse_stream_transition(self.state, SseStreamEvent::FramingError);
                        panic!("{e} ({} event stream, at {location})", self.status);
                    }
                }
                let Some(frame) = self.body.frame().await else {
                    if let Err(e) = self.decoder.finish() {
                        self.state =
                            sse_stream_transition(self.state, SseStreamEvent::FramingError);
                        panic!("{e} ({} event stream, at {location})", self.status);
                    }
                    self.state =
                        sse_stream_transition(self.state, SseStreamEvent::Input(SseInput::End));
                    match self.state {
                        SseStreamState::Ended => return None,
                        SseStreamState::EndedInvalid(e) | SseStreamState::ProtocolError(e) => {
                            let none: Option<SseItem> = None;
                            panic!(
                                "{e}: {} event stream (at {location}), got {none:?}",
                                self.status
                            );
                        }
                        SseStreamState::Open
                        | SseStreamState::Completed
                        | SseStreamState::FramingError => {
                            unreachable!(
                                "End always leaves Open/Completed in Ended or EndedInvalid"
                            )
                        }
                    }
                };
                let frame = frame
                    .unwrap_or_else(|e| panic!("reading the event stream (at {location}): {e}"));
                if let Ok(data) = frame.into_data() {
                    self.decoder.push(&data);
                }
            }
        }
    }

    /// Every remaining event, until the body ends.
    ///
    /// # Panics
    ///
    /// As [`next_event`](Self::next_event).
    #[track_caller]
    pub fn collect(mut self) -> impl Future<Output = Vec<SseEvent>> {
        let location = std::panic::Location::caller();
        async move {
            let mut out = Vec::new();
            while let Some(e) = self.next_event_at(location).await {
                out.push(e);
            }
            out
        }
    }
}

/// Split a `multipart/mixed` GraphQL body into its decoded parts.
fn parse_multipart(
    content_type: &str,
    body: &str,
) -> Result<Vec<artemis_server::Response>, String> {
    const JSON_CT_PREFIX: &[u8] = b"content-type: application/json";
    let (mime, params) = content_type.split_once(';').unwrap_or((content_type, ""));
    if mime.trim() != "multipart/mixed" {
        return Err(format!(
            "content type {content_type:?} is not multipart/mixed"
        ));
    }
    let boundary = params
        .split(';')
        .filter_map(|p| p.trim().strip_prefix("boundary="))
        .map(|b| b.trim_matches('"'))
        .next()
        .ok_or("no boundary parameter")?;
    let delimiter = format!("\r\n--{boundary}");
    let mut chunks = body.split(delimiter.as_str());
    let preamble = chunks.next().unwrap_or("");
    if !preamble.is_empty() {
        return Err(format!("unexpected preamble {preamble:?}"));
    }
    let mut parts = Vec::new();
    let mut closed = false;
    for chunk in chunks {
        if closed {
            return Err("a part follows the close delimiter".to_owned());
        }
        if let Some(rest) = chunk.strip_prefix("--") {
            if rest != "\r\n" && !rest.is_empty() {
                return Err(format!("unexpected epilogue {rest:?}"));
            }
            closed = true;
            continue;
        }
        let chunk = chunk
            .strip_prefix("\r\n")
            .ok_or_else(|| format!("a delimiter is not followed by CRLF: {chunk:?}"))?;
        let (headers, payload) = split_crlf_crlf(chunk)
            .ok_or_else(|| format!("a part has no blank line after its headers: {chunk:?}"))?;
        if !headers.lines().any(|h| {
            h.as_bytes()
                .get(..JSON_CT_PREFIX.len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(JSON_CT_PREFIX))
        }) {
            return Err(format!("a part is not application/json: {headers:?}"));
        }
        parts.push(response_from_json(payload)?);
    }
    if !closed {
        return Err("the body has no close delimiter".to_owned());
    }
    Ok(parts)
}

#[inline]
fn split_crlf_crlf(s: &str) -> Option<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i + 3 < bytes.len() {
        let rel = bytes[i..bytes.len() - 3].iter().position(|&b| b == b'\r')?;
        let at = i + rel;
        if &bytes[at..at + 4] == b"\r\n\r\n" {
            return Some((&s[..at], &s[at + 4..]));
        }
        i = at + 1;
    }
    None
}

/// Percent-encode a query-string value directly into `out` (everything but
/// unreserved characters).
fn percent_encode_into(out: &mut String, s: &str) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(b >> 4)]));
            out.push(char::from(HEX[usize::from(b & 0x0f)]));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Verify `SseDecoder` maintains `0 <= pos <= scanned <= buf.len()` across
    /// split delimiters, compaction at >= 4096 bytes, and non-UTF-8 block errors.
    #[test]
    fn sse_decoder_cursor_invariants() {
        let mut dec = SseDecoder::default();
        let assert_invariants = |d: &SseDecoder| {
            assert!(
                d.pos <= d.scanned && d.scanned <= d.buf.len(),
                "cursor invariant violated: pos={}, scanned={}, len={}",
                d.pos,
                d.scanned,
                d.buf.len()
            );
        };
        assert_invariants(&dec);

        // Split `\n\n` across two pushes.
        dec.push(b"event: next\ndata: 1\n");
        assert_eq!(dec.next_block().unwrap(), None);
        assert_invariants(&dec);
        dec.push(b"\n");
        assert_eq!(dec.next_block().unwrap(), Some("event: next\ndata: 1\n\n"));
        assert_invariants(&dec);

        // Push a large payload plus trailing partial bytes to trigger the
        // `pos >= 4096 && pos * 2 >= buf.len()` compaction branch.
        let big = format!(
            "event: next\ndata: {}\n\nevent: next\ndata: ",
            "x".repeat(4100)
        );
        dec.push(big.as_bytes());
        assert!(dec.next_block().unwrap().is_some());
        assert_invariants(&dec);
        assert_eq!(dec.next_block().unwrap(), None);
        assert_invariants(&dec);
        assert!(dec.pos >= 4096);
        dec.push(b"tail\n\n");
        assert_invariants(&dec);
        assert_eq!(dec.pos, 0, "buffer should have compacted");
        assert_eq!(
            dec.next_block().unwrap(),
            Some("event: next\ndata: tail\n\n")
        );
        assert_invariants(&dec);

        // Invalid UTF-8 block advances `pos` and keeps `scanned == pos`.
        dec.push(b"data: \xFF\xFE\n\nevent: complete\ndata:\n\n");
        assert!(dec.next_block().is_err());
        assert_invariants(&dec);
        assert_eq!(
            dec.next_block().unwrap(),
            Some("event: complete\ndata:\n\n")
        );
        assert_invariants(&dec);
        assert!(dec.finish().is_ok());
    }

    #[test]
    fn parse_block_ref_fast_and_fallback_paths() {
        // Fast paths.
        assert!(matches!(parse_block_ref(":\n\n"), SseItemRef::Comment));
        assert!(matches!(
            parse_block_ref("event: complete\ndata:\n\n"),
            SseItemRef::Event {
                event: Some("complete"),
                ref data,
            } if data.is_empty()
        ));
        assert!(matches!(
            parse_block_ref("event: next\ndata: {\"data\":{}}\n\n"),
            SseItemRef::Event {
                event: Some("next"),
                ref data,
            } if data == "{\"data\":{}}"
        ));

        // Fallback paths: CRLF, multi-line data, comment with text.
        assert!(matches!(
            parse_block_ref("event: next\ndata: line1\ndata: line2\n\n"),
            SseItemRef::Event {
                event: Some("next"),
                ref data,
            } if data == "line1\nline2"
        ));
        assert!(matches!(
            parse_block_ref("event: next\r\ndata: {\"a\":1}\r\n\r\n"),
            SseItemRef::Event {
                event: Some("next"),
                ref data,
            } if data == "{\"a\":1}"
        ));
        assert!(matches!(
            parse_block_ref(": keep-alive\n\n"),
            SseItemRef::Comment
        ));
    }

    #[test]
    fn percent_encode_matches_unreserved_rfc3986() {
        let mut out = String::new();
        percent_encode_into(&mut out, r#"aZ09-._~ {"k":"é"}"#);
        assert_eq!(out, "aZ09-._~%20%7B%22k%22%3A%22%C3%A9%22%7D");
    }
}
