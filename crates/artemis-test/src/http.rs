//! In-process HTTP against an `artemis-axum` service (feature `http`).
//!
//! [`HttpTester`] calls any `tower::Service` taking `http::Request<Body>` —
//! an [`artemis_axum::GraphQL`] service or an axum `Router` with it mounted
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

use artemis_axum::GRAPHQL_RESPONSE_JSON;
use artemis_core::{OrderedMap, Value};
use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use http_body_util::BodyExt;
use tower::Service;

use crate::decode::response_from_json;
use crate::incremental::Incremental;
use crate::path::truncate;
use crate::response::TestResponse;
use crate::stream::incremental_or_panic;

/// Sends GraphQL-over-HTTP requests to a `tower::Service` in process.
#[derive(Debug, Clone)]
pub struct HttpTester<S> {
    service: S,
    path: String,
}

impl<S> HttpTester<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible> + Clone,
{
    /// A tester sending requests to `service` at `/graphql`.
    pub fn new(service: S) -> Self {
        Self {
            service,
            path: "/graphql".to_owned(),
        }
    }

    /// Send requests to `path` (with its query string, if any) instead of
    /// `/graphql`.
    #[must_use]
    pub fn at(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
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
            inner: HttpRequestInner::new(method, query.into()),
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

/// Non-generic request builder state so [`HttpRequest`] methods compile once
/// rather than once per `tower::Service` type `S`.
struct HttpRequestInner {
    method: Method,
    query: String,
    operation_name: Option<String>,
    variables: Option<OrderedMap<String, Value>>,
    extensions: Option<OrderedMap<String, Value>>,
    accept: HeaderValue,
    extra_headers: Vec<(HeaderName, HeaderValue)>,
    body: Option<String>,
}

impl HttpRequestInner {
    fn new(method: Method, query: String) -> Self {
        Self {
            method,
            query,
            operation_name: None,
            variables: None,
            extensions: None,
            accept: HeaderValue::from_static(GRAPHQL_RESPONSE_JSON),
            extra_headers: Vec::new(),
            body: None,
        }
    }

    fn variable(&mut self, name: String, value: Value) {
        self.variables
            .get_or_insert_with(OrderedMap::new)
            .insert(name, value);
    }

    #[track_caller]
    fn variables_json(&mut self, json: &str) {
        match Value::from_json(json) {
            Ok(Value::Object(map)) => self.variables = Some(map),
            _ => panic!("variables must be a JSON object: {json}"),
        }
    }

    fn extension(&mut self, name: String, value: Value) {
        self.extensions
            .get_or_insert_with(OrderedMap::new)
            .insert(name, value);
    }

    #[track_caller]
    fn header(&mut self, name: &str, value: &str) {
        let name = HeaderName::try_from(name).expect("a valid header name");
        let value = HeaderValue::try_from(value).expect("a valid header value");
        if name == http::header::ACCEPT {
            self.accept = value;
        } else {
            self.extra_headers.push((name, value));
        }
    }

    #[track_caller]
    fn accept(&mut self, value: &str) {
        self.accept = HeaderValue::try_from(value).expect("a valid header value");
    }

    #[track_caller]
    fn into_request(self, path: &str) -> http::Request<Body> {
        let mut builder = http::Request::builder().method(self.method.clone());
        let body = if self.method == Method::GET {
            let mut uri = String::with_capacity(path.len() + self.query.len() * 2 + 16);
            uri.push_str(path);
            uri.push(if uri.contains('?') { '&' } else { '?' });
            uri.push_str("query=");
            push_percent_encoded(&mut uri, &self.query);
            if let Some(name) = &self.operation_name {
                uri.push_str("&operationName=");
                push_percent_encoded(&mut uri, name);
            }
            if let Some(v) = self.variables {
                uri.push_str("&variables=");
                let json = Value::Object(v).to_json_string();
                push_percent_encoded(&mut uri, &json);
            }
            if let Some(e) = self.extensions {
                uri.push_str("&extensions=");
                let json = Value::Object(e).to_json_string();
                push_percent_encoded(&mut uri, &json);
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
                push_json_escaped(&mut out, &self.query);
                if let Some(name) = &self.operation_name {
                    out.push_str(r#","operationName":"#);
                    push_json_escaped(&mut out, name);
                }
                if let Some(v) = self.variables {
                    out.push_str(r#","variables":"#);
                    out.push_str(&Value::Object(v).to_json_string());
                }
                if let Some(e) = self.extensions {
                    out.push_str(r#","extensions":"#);
                    out.push_str(&Value::Object(e).to_json_string());
                }
                out.push('}');
                out
            });
            Body::from(json)
        };
        builder = builder.header(http::header::ACCEPT, self.accept);
        for (name, value) in self.extra_headers {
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
        self.inner.variable(name.into(), value.into());
        self
    }

    /// Set all variables from a JSON object.
    ///
    /// # Panics
    ///
    /// If `json` is not a JSON object.
    #[track_caller]
    pub fn variables_json(mut self, json: &str) -> Self {
        self.inner.variables_json(json);
        self
    }

    /// Select the operation to run.
    pub fn operation_name(mut self, name: impl Into<String>) -> Self {
        self.inner.operation_name = Some(name.into());
        self
    }

    /// Set one entry of `extensions`.
    pub fn extension(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.inner.extension(name.into(), value.into());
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
        self.inner.header(name, value);
        self
    }

    /// Set `Accept`.
    #[track_caller]
    pub fn accept(mut self, value: &str) -> Self {
        self.inner.accept(value);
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
    pub async fn sse(mut self) -> SseStream {
        let tester = self.tester;
        self.inner.accept = HeaderValue::from_static("text/event-stream");
        let request = self.into_request();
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
    pub fn multipart(mut self) -> impl Future<Output = Incremental> {
        let location = std::panic::Location::caller();
        self.inner.accept = HeaderValue::from_static("multipart/mixed");
        async move {
            let response = self.send().await;
            finish_multipart_response(response, location)
        }
    }
}

fn finish_multipart_response(
    response: HttpResponse,
    location: &std::panic::Location<'_>,
) -> Incremental {
    if response.status != StatusCode::OK {
        panic!("expected status 200 for a multipart response (at {location}), got {response:?}");
    }
    let parts = response.multipart_parts_at(location);
    incremental_or_panic(parts, location)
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
        if let Ok(text) = std::str::from_utf8(&self.body) {
            let bytes = text.as_bytes();
            let mut pos = 0usize;
            let mut events = Vec::new();
            while let Some(end) = find_blank_line(bytes, pos) {
                let next_pos = end + 2;
                if let SseItem::Event(e) = parse_block(&text[pos..next_pos]) {
                    events.push(e);
                }
                pos = next_pos;
            }
            if let Err(e) = finish_sse(&bytes[pos..]) {
                panic!("{e}: {self:?}");
            }
            return events;
        }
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
        // Fast path: when the whole body is valid UTF-8, validate and decode in
        // a single pass without buffering block slices. On any protocol error,
        // verify the rest of the body's framing first so framing errors always
        // take precedence over protocol errors.
        if let Ok(text) = std::str::from_utf8(&self.body) {
            let bytes = text.as_bytes();
            let mut pos = 0usize;
            let mut state = SseState::Open;
            let mut out = Vec::new();
            let mut i = 0usize;
            while let Some(end) = find_blank_line(bytes, pos) {
                let next_pos = end + 2;
                let item = parse_block_ref(&text[pos..next_pos]);
                pos = next_pos;
                let input = SseInput::of_ref(&item);
                state = match sse_transition(state, input) {
                    Ok(next) => next,
                    Err(e) => {
                        let mut rem = pos;
                        while let Some(end) = find_blank_line(bytes, rem) {
                            rem = end + 2;
                        }
                        if let Err(framing) = finish_sse(&bytes[rem..]) {
                            panic!("{framing}: {self:?}");
                        }
                        panic!("{e} (item {i}): {self:?}");
                    }
                };
                if let SseItemRef::Event { event, data } = item
                    && input == SseInput::Next
                {
                    match response_from_json(&data) {
                        Ok(r) => out.push(TestResponse::new(r)),
                        Err(e) => {
                            let mut rem = pos;
                            while let Some(end) = find_blank_line(bytes, rem) {
                                rem = end + 2;
                            }
                            if let Err(framing) = finish_sse(&bytes[rem..]) {
                                panic!("{framing}: {self:?}");
                            }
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
            if let Err(e) = finish_sse(&bytes[pos..]) {
                panic!("{e}: {self:?}");
            }
            if let Err(e) = sse_transition(state, SseInput::End) {
                panic!("{e} (item {i}): {self:?}");
            }
            return out;
        }

        // Slow path (non-UTF-8 body): scan blocks to report the first framing
        // error before anything else.
        let mut pos = 0;
        loop {
            match next_sse_block(&self.body, &mut pos, 0) {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(e) => panic!("{e}: {self:?}"),
            }
        }
        if let Err(e) = finish_sse(&self.body[pos..]) {
            panic!("{e}: {self:?}");
        }
        unreachable!("invalid UTF-8 body must fail next_sse_block or finish_sse")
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

/// Find the index of the first `needle` byte in `bytes[from..]`, scanning
/// eight bytes at a time via SWAR.
#[inline]
fn find_byte(bytes: &[u8], mut i: usize, needle: u8) -> Option<usize> {
    const LO: u64 = 0x0101_0101_0101_0101;
    const HI: u64 = 0x8080_8080_8080_8080;
    let mask = LO * u64::from(needle);
    while let Some(chunk) = bytes.get(i..i + 8) {
        let mut word = [0u8; 8];
        word.copy_from_slice(chunk);
        let x = u64::from_le_bytes(word) ^ mask;
        let hit = x.wrapping_sub(LO) & !x & HI;
        if hit != 0 {
            return Some(i + (hit.trailing_zeros() / 8) as usize);
        }
        i += 8;
    }
    while i < bytes.len() {
        if bytes[i] == needle {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Find the offset of the first `b"\n\n"` in `bytes`, starting at `from`.
#[inline]
fn find_blank_line(bytes: &[u8], from: usize) -> Option<usize> {
    let mut i = from;
    let limit = bytes.len().saturating_sub(1);
    while i < limit {
        let at = find_byte(&bytes[..limit], i, b'\n')?;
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
pub(crate) fn sse_transition(state: SseState, input: SseInput) -> Result<SseState, &'static str> {
    match (state, input) {
        (SseState::Open, SseInput::Comment | SseInput::Next) => Ok(SseState::Open),
        (SseState::Open, SseInput::Complete) => Ok(SseState::Completed),
        (SseState::Open, SseInput::Other) => Err("an event that is neither `next` nor `complete`"),
        (SseState::Open, SseInput::End) => Err("the body ended without `complete`"),
        (SseState::Completed, SseInput::End) => Ok(SseState::Ended),
        (SseState::Completed, _) => Err("something after `complete`"),
        (SseState::Ended, _) => Err("the body already ended"),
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
#[allow(clippy::match_same_arms)] // one row per transition rule
pub(crate) fn sse_stream_transition(
    state: SseStreamState,
    event: SseStreamEvent,
) -> SseStreamState {
    match (state, event) {
        (_, SseStreamEvent::FramingError) | (SseStreamState::FramingError, _) => {
            SseStreamState::FramingError
        }
        (SseStreamState::Open, SseStreamEvent::Input(input)) => {
            match sse_transition(SseState::Open, input) {
                Ok(SseState::Open) => SseStreamState::Open,
                Ok(SseState::Completed) => SseStreamState::Completed,
                Ok(SseState::Ended) => SseStreamState::Ended,
                Err(e) if input == SseInput::End => SseStreamState::EndedInvalid(e),
                Err(e) => SseStreamState::ProtocolError(e),
            }
        }
        (SseStreamState::Completed, SseStreamEvent::Input(input)) => {
            match sse_transition(SseState::Completed, input) {
                Ok(SseState::Ended) => SseStreamState::Ended,
                Ok(SseState::Open) => SseStreamState::Open,
                Ok(SseState::Completed) => SseStreamState::Completed,
                Err(e) if input == SseInput::End => SseStreamState::EndedInvalid(e),
                Err(e) => SseStreamState::ProtocolError(e),
            }
        }
        (SseStreamState::ProtocolError(e), SseStreamEvent::Input(SseInput::End)) => {
            SseStreamState::EndedInvalid(e)
        }
        (SseStreamState::ProtocolError(e), SseStreamEvent::Input(_)) => {
            SseStreamState::ProtocolError(e)
        }
        (SseStreamState::Ended, SseStreamEvent::Input(_)) => SseStreamState::Ended,
        (SseStreamState::EndedInvalid(e), SseStreamEvent::Input(_)) => {
            SseStreamState::EndedInvalid(e)
        }
    }
}

/// Parse one block (up to and including its blank line) without allocating
/// when there is at most one `data:` line.
#[inline]
fn parse_block_ref(raw: &str) -> SseItemRef<'_> {
    let mut event: Option<&str> = None;
    let mut data: Option<Cow<'_, str>> = None;
    let bytes = raw.as_bytes();
    let mut start = 0usize;
    while start < bytes.len() {
        let end = find_byte(bytes, start, b'\n').unwrap_or(bytes.len());
        let line_end = if end > start && bytes[end - 1] == b'\r' {
            end - 1
        } else {
            end
        };
        let line = &raw[start..line_end];
        start = if end < bytes.len() { end + 1 } else { end };

        if let Some(rest) = line.strip_prefix("data") {
            let value = if rest.is_empty() {
                ""
            } else if let Some(v) = rest.strip_prefix(':') {
                v.strip_prefix(' ').unwrap_or(v)
            } else {
                continue;
            };
            match &mut data {
                Some(d) => {
                    let owned = d.to_mut();
                    owned.push('\n');
                    owned.push_str(value);
                }
                None => data = Some(Cow::Borrowed(value)),
            }
        } else if let Some(rest) = line.strip_prefix("event") {
            let value = if rest.is_empty() {
                ""
            } else if let Some(v) = rest.strip_prefix(':') {
                v.strip_prefix(' ').unwrap_or(v)
            } else {
                continue;
            };
            event = Some(value);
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

/// Find the first occurrence of `needle` (non-empty, starting with `needle[0]`)
/// in `haystack[from..]`.
#[inline]
fn find_subslice(haystack: &[u8], mut from: usize, needle: &[u8]) -> Option<usize> {
    let first = needle[0];
    let nlen = needle.len();
    if haystack.len() < nlen {
        return None;
    }
    let limit = haystack.len() - nlen + 1;
    while from < limit {
        let at = find_byte(&haystack[..limit], from, first)?;
        if &haystack[at..at + nlen] == needle {
            return Some(at);
        }
        from = at + 1;
    }
    None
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
    let mut stack_delim = [0u8; 128];
    let heap_delim;
    let delim: &[u8] = if 4 + boundary.len() <= stack_delim.len() {
        stack_delim[..4].copy_from_slice(b"\r\n--");
        stack_delim[4..4 + boundary.len()].copy_from_slice(boundary.as_bytes());
        &stack_delim[..4 + boundary.len()]
    } else {
        heap_delim = format!("\r\n--{boundary}");
        heap_delim.as_bytes()
    };

    let bytes = body.as_bytes();
    let Some(first_delim) = find_subslice(bytes, 0, delim) else {
        if !body.is_empty() {
            return Err(format!("unexpected preamble {body:?}"));
        }
        return Err("the body has no close delimiter".to_owned());
    };
    if first_delim != 0 {
        return Err(format!("unexpected preamble {:?}", &body[..first_delim]));
    }

    let mut parts = Vec::new();
    let mut closed = false;
    let mut pos = first_delim + delim.len();
    loop {
        let next_delim = find_subslice(bytes, pos, delim);
        let chunk_end = next_delim.unwrap_or(bytes.len());
        let chunk = &body[pos..chunk_end];
        if closed {
            return Err("a part follows the close delimiter".to_owned());
        }
        if let Some(rest) = chunk.strip_prefix("--") {
            if rest != "\r\n" && !rest.is_empty() {
                return Err(format!("unexpected epilogue {rest:?}"));
            }
            closed = true;
        } else {
            let chunk = chunk
                .strip_prefix("\r\n")
                .ok_or_else(|| format!("a delimiter is not followed by CRLF: {chunk:?}"))?;
            let sep = find_subslice(chunk.as_bytes(), 0, b"\r\n\r\n")
                .ok_or_else(|| format!("a part has no blank line after its headers: {chunk:?}"))?;
            let headers = &chunk[..sep];
            let payload = &chunk[sep + 4..];
            let has_json_ct = headers
                .as_bytes()
                .get(..JSON_CT_PREFIX.len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(JSON_CT_PREFIX))
                || headers.lines().any(|h| {
                    h.as_bytes()
                        .get(..JSON_CT_PREFIX.len())
                        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(JSON_CT_PREFIX))
                });
            if !has_json_ct {
                return Err(format!("a part is not application/json: {headers:?}"));
            }
            parts.push(response_from_json(payload)?);
        }
        let Some(at) = next_delim else {
            break;
        };
        pos = at + delim.len();
    }
    if !closed {
        return Err("the body has no close delimiter".to_owned());
    }
    Ok(parts)
}

/// Append `s` percent-encoded (everything but RFC 3986 unreserved characters).
fn push_percent_encoded(out: &mut String, s: &str) {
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

/// Append `s` as a JSON string literal (with surrounding quotes and escapes).
pub(crate) fn push_json_escaped(out: &mut String, s: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push('"');
    let bytes = s.as_bytes();
    let mut start = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        let esc = match b {
            b'"' => Some(r#"\""#),
            b'\\' => Some(r"\\"),
            b'\x08' => Some(r"\b"),
            b'\x0c' => Some(r"\f"),
            b'\n' => Some(r"\n"),
            b'\r' => Some(r"\r"),
            b'\t' => Some(r"\t"),
            0..=0x1f => None,
            _ => continue,
        };
        out.push_str(&s[start..i]);
        if let Some(e) = esc {
            out.push_str(e);
        } else {
            out.push_str(r"\u00");
            out.push(char::from(HEX[usize::from(b >> 4)]));
            out.push(char::from(HEX[usize::from(b & 0x0f)]));
        }
        start = i + 1;
    }
    out.push_str(&s[start..]);
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Table-driven conformance test pinning `sse_transition` to `spec/SseReader.tla`
    /// (`Step` with `Fixes = TRUE`) across every `(SseState, SseInput)` pair (3 x 5 = 15).
    #[test]
    fn sse_transition_agrees_with_the_model_on_every_pair() {
        use SseInput::{Comment, Complete, End, Next, Other};
        use SseState::{Completed, Ended, Open};

        let cases: &[(SseState, SseInput, Option<SseState>)] = &[
            (Open, Comment, Some(Open)),
            (Open, Next, Some(Open)),
            (Open, Complete, Some(Completed)),
            (Open, Other, None),
            (Open, End, None),
            (Completed, Comment, None),
            (Completed, Next, None),
            (Completed, Complete, None),
            (Completed, Other, None),
            (Completed, End, Some(Ended)),
            (Ended, Comment, None),
            (Ended, Next, None),
            (Ended, Complete, None),
            (Ended, Other, None),
            (Ended, End, None),
        ];

        assert_eq!(cases.len(), 15);
        for &(state, input, expected) in cases {
            assert_eq!(
                sse_transition(state, input).ok(),
                expected,
                "sse_transition({state:?}, {input:?})"
            );
        }
    }

    /// Table-driven conformance test pinning `sse_stream_transition` to
    /// `spec/SseStream.tla` (`Transition`) across every `(SseStreamState, SseStreamEvent)`
    /// pair (6 x 6 = 36).
    #[test]
    #[allow(clippy::match_same_arms)] // mirrors spec/SseStream.tla row for row
    fn sse_stream_transition_agrees_with_the_model_on_every_pair() {
        use SseInput::{Comment, Complete, End, Next, Other};
        use SseStreamEvent::{FramingError as EvFraming, Input};
        use SseStreamState::{Completed, Ended, EndedInvalid, FramingError, Open, ProtocolError};

        let states = [
            Open,
            Completed,
            ProtocolError("prior"),
            Ended,
            EndedInvalid("prior"),
            FramingError,
        ];
        let events = [
            Input(Comment),
            Input(Next),
            Input(Complete),
            Input(Other),
            Input(End),
            EvFraming,
        ];

        let mut checked = 0usize;
        for state in states {
            for event in events {
                let got = sse_stream_transition(state, event);
                let expected = match (state, event) {
                    (_, EvFraming) | (FramingError, _) => FramingError,
                    (Open, Input(Comment | Next)) => Open,
                    (Open, Input(Complete)) => Completed,
                    (Open, Input(Other)) => {
                        ProtocolError("an event that is neither `next` nor `complete`")
                    }
                    (Open, Input(End)) => EndedInvalid("the body ended without `complete`"),
                    (Completed, Input(End)) => Ended,
                    (Completed, Input(Comment | Next | Complete | Other)) => {
                        ProtocolError("something after `complete`")
                    }
                    (ProtocolError(e), Input(End)) => EndedInvalid(e),
                    (ProtocolError(e), Input(Comment | Next | Complete | Other)) => {
                        ProtocolError(e)
                    }
                    (Ended, Input(_)) => Ended,
                    (EndedInvalid(e), Input(_)) => EndedInvalid(e),
                };
                assert_eq!(got, expected, "sse_stream_transition({state:?}, {event:?})");
                checked += 1;
            }
        }
        assert_eq!(checked, 36);
    }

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
}
