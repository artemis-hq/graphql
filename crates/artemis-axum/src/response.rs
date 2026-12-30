//! [`GraphQLResponse`]: an executed GraphQL response encoded for HTTP.

use std::cell::RefCell;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use bytes::{Bytes, BytesMut};
use http::HeaderValue;
use http::header::{
    ALLOW, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, HeaderName,
    TRANSFER_ENCODING,
};
use http_body_util::Full;

use crate::format::ResponseFormat;
use crate::lifecycle::{Delivery, Event, Failure, Reply, Stage};

/// A GraphQL response ready to be sent: the [`artemis_server::Response`]
/// plus the negotiated [`ResponseFormat`]. What is sent is the request
/// lifecycle's reply table (`src/lifecycle.rs`, `spec/HttpRequest.tla`):
/// a result with `data` is `200` in the negotiated media type, a request
/// error `400` in `application/graphql-response+json` (GraphQL-over-HTTP
/// draft §5.1, §5.4); an APQ retry signal (`PERSISTED_QUERY_NOT_FOUND`,
/// `PERSISTED_QUERY_NOT_SUPPORTED`) is `200` in the negotiated media type
/// and a trusted-store miss (`PERSISTED_QUERY_NOT_IN_LIST`) `400`, both
/// with `Cache-Control: private, no-cache, must-revalidate`, as Apollo
/// Server and Apollo Router send them. A GET's mutation is refused with
/// `405` and `Allow: POST`: by [`crate::GraphQLRequest::execute`] when it
/// looks a persisted operation up, and for a response that is the server's
/// refusal by the request's operation types
/// ([`artemis_server::codes::OPERATION_NOT_ALLOWED`] without `data`, which
/// `artemis-axum` asks for on GET and HEAD only): the same status, headers
/// and body as the transport's own check.
///
/// The body is encoded with `artemis-core`'s JSON serializer
/// ([`artemis_server::Response::to_json_string`]).
#[derive(Debug)]
#[non_exhaustive]
pub struct GraphQLResponse {
    /// The executed GraphQL response.
    pub response: artemis_server::Response,
    /// The media type to encode it as.
    pub format: ResponseFormat,
}

impl GraphQLResponse {
    /// Pair `response` with the media type to send it as.
    pub const fn new(response: artemis_server::Response, format: ResponseFormat) -> Self {
        Self { response, format }
    }

    /// The lifecycle's final reply for this response, derived directly from
    /// `(&self.response, self.format)`.
    fn reply(&self) -> Reply {
        match Stage::Executing(Delivery::Single(self.format)).on(Event::of_response(&self.response))
        {
            Stage::Done(reply) => reply,
            stage => unreachable!("after execution: {stage:?}"),
        }
    }

    /// The HTTP status code this response is sent with.
    pub fn status(&self) -> http::StatusCode {
        self.reply().status().unwrap_or(http::StatusCode::OK)
    }

    /// The media type the body is labelled with: [`GraphQLResponse::format`]
    /// for a `200` (including APQ retry signals),
    /// `application/graphql-response+json` otherwise.
    pub fn content_format(&self) -> ResponseFormat {
        self.reply().format().unwrap_or(self.format)
    }
}

impl IntoResponse for GraphQLResponse {
    fn into_response(self) -> Response {
        match self.reply() {
            // Refusal of a GET's mutation (decode-time in
            // `GraphQLRequest::execute` or execution-time by the server):
            // always answered with the transport's canonical 405 rejection.
            Reply::Rejected(Failure::MutationOverGet) => {
                crate::extract::mutation_over_get().into_response()
            }
            reply => reply_response(reply, &self.response),
        }
    }
}

/// Thread-local slab size for single-response JSON encoding (matches
/// `ws/message.rs`'s `LARGE_FRAME_SLAB_MAX`).
const RESPONSE_SLAB_CAP: usize = 64 * 1024;

/// Maximum slab capacity retained in thread-local storage after a response is
/// split off.
const RESPONSE_SLAB_MAX_RETAIN: usize = 64 * 1024;

/// Reclaim threshold before encoding a response into the thread-local slab.
const RESPONSE_SLAB_RECLAIM_AT: usize = 4096;

/// `artemis-core`'s `JsonSink` flushes in 2 KiB chunks, so a first chunk
/// shorter than this is almost always the entire response.
const SINGLE_CHUNK_LIMIT: usize = 2048;

thread_local! {
    static RESPONSE_BUF: RefCell<Option<BytesMut>> = const { RefCell::new(None) };
}

fn encode_response_owned(response: &artemis_server::Response) -> Bytes {
    let mut buf = Vec::with_capacity(response.json_size_hint());
    response.write_json_bytes(|chunk| buf.extend_from_slice(chunk));
    Bytes::from(buf)
}

/// Explicit chunk-encoding state for [`encode_response_bytes`]: guarantees
/// `json_size_hint()` runs at most once per response and oversized payloads
/// stream into a one-shot `Vec<u8>`.
enum EncodeState {
    /// Before the first JSON chunk is received.
    Initial,
    /// First chunk was `< SINGLE_CHUNK_LIMIT` and written into the slab;
    /// `json_size_hint()` has not been consulted yet.
    SmallFirstChunk,
    /// `json_size_hint()` has already been consulted and the slab has been
    /// sized for this response.
    SlabSized,
    /// Payload exceeded [`RESPONSE_SLAB_MAX_RETAIN`]; streaming into a
    /// one-shot `Vec<u8>` without retaining an oversized thread-local slab.
    Overflow(Vec<u8>),
}

#[deny(clippy::wildcard_enum_match_arm)]
fn push_response_chunk(
    state: &mut EncodeState,
    slab: &mut BytesMut,
    response: &artemis_server::Response,
    chunk: &[u8],
) {
    match state {
        EncodeState::Initial => {
            if chunk.len() < SINGLE_CHUNK_LIMIT {
                if slab.capacity() < chunk.len() && !slab.try_reclaim(RESPONSE_SLAB_CAP) {
                    *slab = BytesMut::with_capacity(RESPONSE_SLAB_CAP.max(chunk.len()));
                }
                slab.extend_from_slice(chunk);
                *state = EncodeState::SmallFirstChunk;
                return;
            }
            let est = response.json_size_hint().max(chunk.len());
            if est > RESPONSE_SLAB_MAX_RETAIN {
                let mut vec = Vec::with_capacity(est);
                vec.extend_from_slice(chunk);
                *state = EncodeState::Overflow(vec);
                return;
            }
            if slab.capacity() < est && !slab.try_reclaim(RESPONSE_SLAB_CAP.max(est)) {
                *slab = BytesMut::with_capacity(RESPONSE_SLAB_CAP.max(est));
            }
            slab.extend_from_slice(chunk);
            *state = EncodeState::SlabSized;
        }
        EncodeState::SmallFirstChunk => {
            let est = response.json_size_hint();
            let needed = est.max(slab.len() + chunk.len());
            if needed > RESPONSE_SLAB_MAX_RETAIN {
                let mut vec = Vec::with_capacity(needed);
                vec.extend_from_slice(slab);
                slab.clear();
                vec.extend_from_slice(chunk);
                *state = EncodeState::Overflow(vec);
                return;
            }
            if slab.capacity() < needed {
                slab.reserve(needed - slab.len());
            }
            slab.extend_from_slice(chunk);
            *state = EncodeState::SlabSized;
        }
        EncodeState::SlabSized => {
            slab.extend_from_slice(chunk);
        }
        EncodeState::Overflow(vec) => {
            vec.extend_from_slice(chunk);
        }
    }
}

/// RAII guard for the thread-local [`RESPONSE_BUF`] slab (`spec/ResponseBuf.tla`):
/// guarantees on every exit path — normal slab split, overflow return, and
/// panic unwind — that the retained slab is left empty (`len() == 0`) and
/// bounded by [`RESPONSE_SLAB_MAX_RETAIN`].
struct SlabGuard<'a> {
    buf: &'a mut BytesMut,
}

impl Drop for SlabGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.buf.clear();
        if self.buf.capacity() > RESPONSE_SLAB_MAX_RETAIN {
            *self.buf = BytesMut::new();
        }
    }
}

/// Encode `response` into immutable [`Bytes`] using a per-thread reusable
/// `BytesMut` slab: small and medium responses avoid both `json_size_hint()`
/// (for <= 2 KiB) and per-request heap allocation / `realloc`, while oversized
/// responses (> 64 KiB) use a dedicated buffer so thread-local storage never
/// retains large allocations.
#[deny(clippy::wildcard_enum_match_arm)]
fn encode_response_bytes(response: &artemis_server::Response) -> Bytes {
    RESPONSE_BUF.with(|cell| {
        let Ok(mut guard) = cell.try_borrow_mut() else {
            return encode_response_owned(response);
        };
        let slab = SlabGuard {
            buf: guard.get_or_insert_with(BytesMut::new),
        };
        if slab.buf.capacity() < RESPONSE_SLAB_RECLAIM_AT {
            let _ = slab.buf.try_reclaim(RESPONSE_SLAB_CAP);
        }
        let mut state = EncodeState::Initial;
        response.write_json_bytes(|chunk| {
            push_response_chunk(&mut state, slab.buf, response, chunk);
        });
        match state {
            EncodeState::Overflow(vec) => Bytes::from(vec),
            EncodeState::Initial | EncodeState::SmallFirstChunk | EncodeState::SlabSized => {
                // Check capacity BEFORE `split()`, because `split()` reduces the
                // remaining capacity view even when the underlying `Shared`
                // allocation grew past `RESPONSE_SLAB_MAX_RETAIN`.
                let grew_oversized = slab.buf.capacity() > RESPONSE_SLAB_MAX_RETAIN;
                let bytes = slab.buf.split().freeze();
                if grew_oversized {
                    *slab.buf = BytesMut::new();
                }
                bytes
            }
        }
    })
}

/// Maximum incoming `HeaderMap` capacity to reuse for the response; larger maps
/// are dropped instead of carried across execution.
const MAX_RECYCLED_HEADER_CAP: usize = 32;

/// Clear and return an incoming request's `HeaderMap` so the response can reuse
/// its backing allocation instead of freeing it and allocating a new map.
#[inline]
pub(crate) fn reclaim_headers(mut headers: http::HeaderMap) -> http::HeaderMap {
    let cap = headers.capacity();
    if cap > 0 && cap <= MAX_RECYCLED_HEADER_CAP {
        headers.clear();
        headers
    } else {
        http::HeaderMap::new()
    }
}

/// Encode `response` as `reply` says: status, media type, `Allow` and
/// `Cache-Control` all come from the reply table, the one route from an
/// executed (or refused) request to its HTTP response.
pub(crate) fn reply_response(reply: Reply, response: &artemis_server::Response) -> Response {
    reply_response_with_headers(reply, response, http::HeaderMap::new())
}

/// Metrics captured while encoding a single GraphQL HTTP response body.
///
/// Passed to [`GraphQL::on_response_serialized`](crate::GraphQL::on_response_serialized)
/// and [`GraphQL::and_on_response_serialized`](crate::GraphQL::and_on_response_serialized).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ResponseSerializeMetrics {
    /// Time spent encoding the GraphQL response into JSON bytes.
    pub duration: Duration,
    /// Encoded JSON payload size in bytes.
    pub encoded_bytes: usize,
    /// HTTP status code of the encoded response.
    pub status: http::StatusCode,
}

/// Like [`reply_response`], reusing an already-cleared `HeaderMap` when one is
/// available from the incoming request.
pub(crate) fn reply_response_with_headers(
    reply: Reply,
    response: &artemis_server::Response,
    headers: http::HeaderMap,
) -> Response {
    let (Some(status), Some(format)) = (reply.status(), reply.format()) else {
        unreachable!("not a GraphQL body: {reply:?}")
    };
    let body = encode_response_bytes(response);
    build_reply_response(reply, response, status, format, body, headers)
}

/// Like [`reply_response_with_headers`], timing strictly the JSON body encoding
/// and returning [`ResponseSerializeMetrics`]. Only called when at least one
/// serialization hook is registered.
#[inline(never)]
pub(crate) fn reply_response_with_headers_timed(
    reply: Reply,
    response: &artemis_server::Response,
    headers: http::HeaderMap,
) -> (Response, ResponseSerializeMetrics) {
    let (Some(status), Some(format)) = (reply.status(), reply.format()) else {
        unreachable!("not a GraphQL body: {reply:?}")
    };
    let start = Instant::now();
    let body = encode_response_bytes(response);
    let duration = start.elapsed();
    let metrics = ResponseSerializeMetrics {
        duration,
        encoded_bytes: body.len(),
        status,
    };
    let resp = build_reply_response(reply, response, status, format, body, headers);
    (resp, metrics)
}

#[inline]
fn build_reply_response(
    reply: Reply,
    response: &artemis_server::Response,
    status: http::StatusCode,
    format: ResponseFormat,
    body: Bytes,
    headers: http::HeaderMap,
) -> Response {
    let allow = reply.allow();
    let cache = reply.cache_control();
    let custom = response.headers.as_slice();
    let header_cap = 1 + usize::from(allow.is_some()) + usize::from(cache.is_some()) + custom.len();
    let mut resp = json_response_bytes_with_headers(status, format, body, header_cap, headers);
    if !custom.is_empty() {
        apply_response_headers(resp.headers_mut(), custom, cache.is_some());
    }
    if let Some(allow) = allow {
        resp.headers_mut()
            .insert(ALLOW, HeaderValue::from_static(allow));
    }
    if let Some(cache) = cache {
        resp.headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static(cache));
    }
    resp
}

/// Apply transport-agnostic response headers emitted by resolvers or
/// instrumentations onto the outgoing HTTP `HeaderMap`, protecting
/// transport-owned headers (`Content-Type`, `Allow`, `Content-Length`,
/// `Content-Encoding`, `Transfer-Encoding`, and `Cache-Control` when the
/// transport sets it for persisted-operation errors).
/// Invalid header names or values are silently ignored.
#[cold]
fn apply_response_headers(
    target: &mut http::HeaderMap,
    custom: &[artemis_server::ResponseHeader],
    protect_cache_control: bool,
) {
    for header in custom {
        let Ok(name) = HeaderName::from_bytes(header.name.as_bytes()) else {
            continue;
        };
        if name == CONTENT_TYPE
            || name == ALLOW
            || name == CONTENT_LENGTH
            || name == CONTENT_ENCODING
            || name == TRANSFER_ENCODING
            || (protect_cache_control && name == CACHE_CONTROL)
        {
            continue;
        }
        let Ok(value) = HeaderValue::from_str(&header.value) else {
            continue;
        };
        match header.op {
            artemis_server::HeaderOp::Set => {
                target.insert(name, value);
            }
            artemis_server::HeaderOp::Append => {
                target.append(name, value);
            }
        }
    }
}

/// A response with `body` as its content, labelled `format`: the encoded
/// JSON is handed to the body without a copy, and the only header set is
/// `Content-Type` (HTTP servers derive `Content-Length` from the body's
/// exact size).
#[inline]
pub(crate) fn json_response_bytes_with_headers(
    status: http::StatusCode,
    format: ResponseFormat,
    body: Bytes,
    header_cap: usize,
    mut headers: http::HeaderMap,
) -> Response {
    if headers.capacity() < header_cap {
        headers.reserve(header_cap);
    }
    headers.insert(CONTENT_TYPE, format.header_value());
    let mut response = Response::new(Body::new(Full::new(body)));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;

    use artemis_core::{GraphQLError, ObjectField, OrderedMap, TypedObject, Value, codes};
    use http::StatusCode;
    use http::header::{
        ALLOW, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, TRANSFER_ENCODING,
    };

    use super::*;
    use crate::lifecycle::PERSISTED_ERROR_CACHE_CONTROL;

    /// Pins `GraphQLResponse::status`, `content_format`, `IntoResponse`, and
    /// custom `ResponseHeaders` / `protect_cache_control` to
    /// `spec/ExtractorResponse.tla` for every `(respKind, respFormat)` pair.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn response_reply_table_matches_model() {
        let with_code =
            |code: &str| GraphQLError::new("err").with_extension("code", Value::from(code));
        let cases = [
            (
                "data",
                artemis_server::Response::new(Some(Value::Null), Vec::new()),
                StatusCode::OK,
                true,
                None,
                None,
            ),
            (
                "requestError",
                artemis_server::Response::from_errors(vec![GraphQLError::new("bad")]),
                StatusCode::BAD_REQUEST,
                false,
                None,
                None,
            ),
            (
                "apqRetry",
                artemis_server::Response::from_errors(vec![with_code(
                    codes::PERSISTED_QUERY_NOT_FOUND,
                )]),
                StatusCode::OK,
                true,
                None,
                Some(PERSISTED_ERROR_CACHE_CONTROL),
            ),
            (
                "notInList",
                artemis_server::Response::from_errors(vec![with_code(
                    codes::PERSISTED_QUERY_NOT_IN_LIST,
                )]),
                StatusCode::BAD_REQUEST,
                false,
                None,
                Some(PERSISTED_ERROR_CACHE_CONTROL),
            ),
            (
                "timeout",
                artemis_server::Response::from_errors(vec![with_code(codes::REQUEST_TIMEOUT)]),
                StatusCode::GATEWAY_TIMEOUT,
                false,
                None,
                None,
            ),
            (
                "opNotAllowed",
                artemis_server::Response::from_errors(vec![with_code(
                    codes::OPERATION_NOT_ALLOWED,
                )]),
                StatusCode::METHOD_NOT_ALLOWED,
                false,
                Some("POST"),
                None,
            ),
        ];

        for format in [ResponseFormat::Json, ResponseFormat::GraphQLResponseJson] {
            for (name, body, expected_status, keeps_format, expected_allow, expected_cache) in
                &cases
            {
                let expected_format = if *keeps_format {
                    format
                } else {
                    ResponseFormat::GraphQLResponseJson
                };
                let gql = GraphQLResponse::new(body.clone(), format);
                assert_eq!(gql.status(), *expected_status, "{name} {format:?}");
                assert_eq!(gql.content_format(), expected_format, "{name} {format:?}");

                // Re-wrapping is an identity for every response kind.
                let rebuilt = GraphQLResponse::new(gql.response, gql.format);
                assert_eq!(rebuilt.status(), *expected_status, "rewrap {name}");
                assert_eq!(rebuilt.content_format(), expected_format, "rewrap {name}");

                let http = rebuilt.into_response();
                assert_eq!(http.status(), *expected_status, "http {name} {format:?}");
                assert_eq!(
                    http.headers().get(CONTENT_TYPE).unwrap(),
                    expected_format.header_value(),
                    "ct {name} {format:?}"
                );
                assert_eq!(
                    http.headers().get(ALLOW).and_then(|v| v.to_str().ok()),
                    *expected_allow,
                    "allow {name} {format:?}"
                );
                assert_eq!(
                    http.headers()
                        .get(CACHE_CONTROL)
                        .and_then(|v| v.to_str().ok()),
                    *expected_cache,
                    "cache {name} {format:?}"
                );

                // Custom ResponseHeaders + protect_cache_control pinning.
                let with_custom = body
                    .clone()
                    .with_header("content-type", "text/plain")
                    .with_header("allow", "DELETE")
                    .with_header("content-length", "999999")
                    .with_header("content-encoding", "gzip")
                    .with_header("transfer-encoding", "chunked")
                    .with_header("cache-control", "max-age=60, public")
                    .with_header("x-custom", "kept");
                let http_custom = GraphQLResponse::new(with_custom, format).into_response();
                assert_eq!(
                    http_custom.headers().get(CONTENT_TYPE).unwrap(),
                    expected_format.header_value(),
                    "protected ct {name} {format:?}"
                );
                assert_eq!(
                    http_custom
                        .headers()
                        .get(ALLOW)
                        .and_then(|v| v.to_str().ok()),
                    *expected_allow,
                    "protected allow {name} {format:?}"
                );
                assert!(http_custom.headers().get(CONTENT_LENGTH).is_none());
                assert!(http_custom.headers().get(CONTENT_ENCODING).is_none());
                assert!(http_custom.headers().get(TRANSFER_ENCODING).is_none());
                let expected_custom_cache = if *expected_status == StatusCode::METHOD_NOT_ALLOWED {
                    None
                } else if expected_cache.is_some() {
                    *expected_cache
                } else {
                    Some("max-age=60, public")
                };
                assert_eq!(
                    http_custom
                        .headers()
                        .get(CACHE_CONTROL)
                        .and_then(|v| v.to_str().ok()),
                    expected_custom_cache,
                    "custom cache {name} {format:?}"
                );
                let expected_other = if *expected_status == StatusCode::METHOD_NOT_ALLOWED {
                    None
                } else {
                    Some("kept")
                };
                assert_eq!(
                    http_custom
                        .headers()
                        .get("x-custom")
                        .and_then(|v| v.to_str().ok()),
                    expected_other,
                    "custom x-custom {name} {format:?}"
                );
            }
        }
    }

    struct PanickingTyped;
    impl TypedObject for PanickingTyped {
        fn type_name(&self) -> &'static str {
            "PanickingTyped"
        }
        fn field(&self, _name: &str) -> Option<ObjectField<'_>> {
            None
        }
        fn to_value_object(&self) -> OrderedMap<String, Value> {
            panic!("boom during serialization");
        }
        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }
        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    /// Pins `SlabGuard` (`spec/ResponseBuf.tla`): a mid-serialization panic
    /// (both within the slab and after oversized growth) leaves `RESPONSE_BUF`
    /// empty (`len == 0`) and bounded (`capacity <= RESPONSE_SLAB_MAX_RETAIN`),
    /// and never corrupts the next encoded response.
    #[test]
    fn response_buf_slab_guard_cleans_up_after_panic() {
        let panicking = artemis_server::Response::new(
            Some(Value::object([
                ("pad", Value::from("a".repeat(3000))),
                (
                    "boom",
                    Value::Typed(Arc::new(PanickingTyped) as Arc<dyn TypedObject>),
                ),
            ])),
            Vec::new(),
        );
        assert!(catch_unwind(AssertUnwindSafe(|| encode_response_bytes(&panicking))).is_err());

        RESPONSE_BUF.with(|cell| {
            let guard = cell.borrow();
            let buf = guard.as_ref().expect("slab initialized");
            assert_eq!(buf.len(), 0, "slab must be empty after unwind");
            assert!(
                buf.capacity() <= RESPONSE_SLAB_MAX_RETAIN,
                "slab capacity {} exceeds max retain {}",
                buf.capacity(),
                RESPONSE_SLAB_MAX_RETAIN
            );
        });

        let clean = artemis_server::Response::new(
            Some(Value::object([("ok", Value::from(true))])),
            Vec::new(),
        );
        assert_eq!(
            encode_response_bytes(&clean).as_ref(),
            br#"{"data":{"ok":true}}"#
        );

        // Oversized slab capacity also dropped on panic unwind.
        let oversized_panic = catch_unwind(AssertUnwindSafe(|| {
            RESPONSE_BUF.with(|cell| {
                let mut guard = cell.borrow_mut();
                let slab = SlabGuard {
                    buf: guard.get_or_insert_with(BytesMut::new),
                };
                slab.buf.reserve(RESPONSE_SLAB_MAX_RETAIN + 4096);
                slab.buf.extend_from_slice(b"partial-oversized");
                panic!("unwind while oversized");
            });
        }));
        assert!(oversized_panic.is_err());
        RESPONSE_BUF.with(|cell| {
            let guard = cell.borrow();
            let buf = guard.as_ref().expect("slab present");
            assert_eq!(buf.len(), 0);
            assert!(buf.capacity() <= RESPONSE_SLAB_MAX_RETAIN);
        });
    }

    struct LargeTyped(usize);
    impl TypedObject for LargeTyped {
        fn type_name(&self) -> &'static str {
            "LargeTyped"
        }
        fn field(&self, _name: &str) -> Option<ObjectField<'_>> {
            None
        }
        fn to_value_object(&self) -> OrderedMap<String, Value> {
            let mut map = OrderedMap::new();
            map.insert("blob".to_owned(), Value::from("x".repeat(self.0)));
            map
        }
        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }
        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    /// Underestimated oversized responses (`TypedObject` reports a 128-byte
    /// `json_size_hint` but serializes > 64 KiB) must drop the overgrown TLS
    /// slab before returning rather than leaking it via post-`split()` capacity.
    #[test]
    fn underestimated_oversized_response_drops_oversized_tls_slab() {
        let resp = artemis_server::Response::new(
            Some(Value::object([
                ("lead", Value::from("a".repeat(3000))),
                (
                    "big",
                    Value::Typed(Arc::new(LargeTyped(RESPONSE_SLAB_MAX_RETAIN + 8192))
                        as Arc<dyn TypedObject>),
                ),
            ])),
            Vec::new(),
        );
        assert!(resp.json_size_hint() <= RESPONSE_SLAB_MAX_RETAIN);
        let encoded = encode_response_bytes(&resp);
        assert_eq!(encoded.as_ref(), resp.to_json_string().as_bytes());
        assert!(encoded.len() > RESPONSE_SLAB_MAX_RETAIN);

        RESPONSE_BUF.with(|cell| {
            let guard = cell.borrow();
            let buf = guard.as_ref().expect("slab present");
            assert_eq!(buf.len(), 0);
            assert_eq!(
                buf.capacity(),
                0,
                "overgrown slab must be dropped rather than retained in TLS"
            );
        });

        // Also verify medium (2 KiB..64 KiB) and upfront-oversized (>64 KiB) paths.
        let medium = artemis_server::Response::new(
            Some(Value::object([("blob", Value::from("m".repeat(12_000)))])),
            Vec::new(),
        );
        assert_eq!(
            encode_response_bytes(&medium).as_ref(),
            medium.to_json_string().as_bytes()
        );
        let upfront_big = artemis_server::Response::new(
            Some(Value::object([(
                "blob",
                Value::from("b".repeat(RESPONSE_SLAB_MAX_RETAIN + 16_384)),
            )])),
            Vec::new(),
        );
        assert_eq!(
            encode_response_bytes(&upfront_big).as_ref(),
            upfront_big.to_json_string().as_bytes()
        );
    }
}
