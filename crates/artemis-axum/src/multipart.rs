//! Incremental delivery over HTTP: the `multipart/mixed` response body a
//! [`crate::GraphQL`] request negotiated with `Accept: multipart/mixed` is
//! answered with, and its lifecycle ([`Stage`], [`Event`], [`transition`]).
//!
//! The format is the GraphQL-over-HTTP incremental delivery RFC's
//! (`rfcs/IncrementalDelivery.md` in `graphql/graphql-over-http`, as
//! implemented by graphql-helix / GraphQL Yoga and read by Apollo Client's
//! and Relay's multipart parsers; first written from memory of those, then
//! checked against the RFC text quoted below): `Content-Type: multipart/mixed; boundary="-"`; every
//! payload is a part preceded by the delimiter `\r\n---` and carrying
//! `Content-Type: application/json; charset=utf-8`; the body ends with the
//! close delimiter `\r\n-----\r\n`:
//!
//! ```text
//! \r\n---\r\nContent-Type: application/json; charset=utf-8\r\n\r\n{"data":…,"hasNext":true}
//! \r\n---\r\nContent-Type: application/json; charset=utf-8\r\n\r\n{"incremental":…,"hasNext":false}
//! \r\n-----\r\n
//! ```
//!
//! Each payload's JSON is one line (the serializer escapes every control
//! character), so the delimiter can never occur inside a part.
//!
//! Checked against the RFC text (fetched 2026-12-05,
//! `https://raw.githubusercontent.com/graphql/graphql-over-http/main/rfcs/IncrementalDelivery.md`):
//! "Before each part of the multi-part response, a boundary (`CRLF`, `---`,
//! `CRLF`) is sent", "Each part of the multipart response must contain a
//! `Content-Type` header", "After all headers for each part, an additional
//! `CRLF` is sent, followed by the payload", and "After the final payload,
//! the terminating boundary of `CRLF` followed by `-----` followed by
//! `CRLF` is sent". The RFC defines no keep-alive part and no `Accept`
//! parameter (`deferSpec=20220824` is Apollo Client's).
//!
//! A [`crate::Shutdown`] given to the service closes an open
//! multipart response like its stream ending would (the close delimiter),
//! dropping its pending work, so that a graceful shutdown waiting for
//! in-flight responses finishes (`spec/MultipartBody.tla`, `ShutdownEnds`).
//!
//! The payloads are [`artemis_server::Server::execute_incremental`]'s, in
//! the format of [`artemis_core::incremental`]. A query without an active
//! directive is one part. Dropping the body (the client went away) drops
//! the response stream, which cancels all pending deferred and streamed
//! work at once.

use std::convert::Infallible;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};

use artemis_core::GraphQLError;
use artemis_server::stream::Stream;
use artemis_server::{Response as GraphQLResponseBody, ResponseStream};
use axum::body::Body;
use axum::response::Response;
use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, StatusCode};
use http_body::Frame;

use crate::frame_buf::{FrameBuf, ReservePolicy};

/// `Content-Type` of a multipart response.
pub(crate) const MULTIPART_CONTENT_TYPE: &str = "multipart/mixed; boundary=\"-\"";

/// What precedes each part's JSON: the delimiter and the part's headers.
const PART_HEAD: &[u8] = b"\r\n---\r\nContent-Type: application/json; charset=utf-8\r\n\r\n";

/// The close delimiter.
const CLOSE: &[u8] = b"\r\n-----\r\n";

/// Where a multipart response body is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    /// Writing one part per payload.
    Streaming,
    /// The close delimiter was written; the body ends. Terminal.
    Done,
    /// The client went away (the body was dropped) before the end: the
    /// response stream, and all pending work, is dropped. Terminal.
    Aborted,
}

/// What the body observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// The response stream yielded a payload.
    Payload,
    /// The response stream ended (or panicked, after a last part carrying
    /// the error).
    Ended,
    /// The body was dropped.
    Dropped,
    /// The server's [`crate::Shutdown`] was triggered.
    Shutdown,
}

/// What the body writes on a transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Write {
    Nothing,
    /// A part with the payload.
    Part,
    /// The close delimiter.
    Close,
}

/// The multipart body's transition table; `None` for pairs that cannot
/// happen.
#[deny(clippy::wildcard_enum_match_arm)]
#[allow(clippy::match_same_arms)]
pub(crate) const fn transition(stage: Stage, event: Event) -> Option<(Stage, Write)> {
    use Event as E;
    use Stage as S;
    Some(match stage {
        S::Streaming => match event {
            E::Payload => (S::Streaming, Write::Part),
            E::Ended | E::Shutdown => (S::Done, Write::Close),
            E::Dropped => (S::Aborted, Write::Nothing),
        },
        S::Done => match event {
            E::Dropped => (S::Done, Write::Nothing),
            E::Payload | E::Ended | E::Shutdown => return None,
        },
        S::Aborted => match event {
            E::Payload | E::Ended | E::Shutdown | E::Dropped => return None,
        },
    })
}

impl Stage {
    #[track_caller]
    fn on(self, event: Event) -> (Self, Write) {
        match transition(self, event) {
            Some(next) => next,
            None => unreachable!("no multipart transition from {self:?} on {event:?}"),
        }
    }
}

/// One part: the delimiter, its headers and the payload's JSON.
fn part_into(
    frame_buf: &mut FrameBuf,
    parts_emitted: &mut u8,
    response: &GraphQLResponseBody,
) -> Bytes {
    let emitted = *parts_emitted;
    let frame = frame_buf.write_frame(
        ReservePolicy::Multipart {
            parts_emitted: emitted,
        },
        true,
        |hint| {
            if hint == 0 {
                PART_HEAD.len() + response.json_size_hint()
            } else {
                hint as usize
            }
        },
        |buf| {
            buf.extend_from_slice(PART_HEAD);
            response.write_json_bytes(|chunk| buf.extend_from_slice(chunk));
        },
    );
    *parts_emitted = parts_emitted.saturating_add(1);
    frame
}

struct MultipartBody {
    stage: Stage,
    parts_emitted: u8,
    stream: ResponseStream,
    shutdown: crate::shutdown::StreamShutdown,
    frame_buf: FrameBuf,
}

impl MultipartBody {
    fn on(&mut self, event: Event, response: Option<&GraphQLResponseBody>) -> Option<Bytes> {
        let (stage, write) = self.stage.on(event);
        self.stage = stage;
        match write {
            Write::Nothing => None,
            Write::Part => response.map(|r| self.encode_part(r)),
            Write::Close => {
                self.stream = ResponseStream::finished();
                self.shutdown.release_wait();
                self.frame_buf.release();
                Some(Bytes::from_static(CLOSE))
            }
        }
    }

    /// Encode one part, catching a mid-serialization panic (e.g. a user
    /// `TypedObject::to_value_object()`) symmetrically with [`Self::poll_payload`]:
    /// finishes the stream and emits a clean terminal `Internal server error`
    /// part into the already-cleaned framing buffer.
    fn encode_part(&mut self, response: &GraphQLResponseBody) -> Bytes {
        if let Ok(frame) = std::panic::catch_unwind(AssertUnwindSafe(|| {
            part_into(&mut self.frame_buf, &mut self.parts_emitted, response)
        })) {
            return frame;
        }
        let old = std::mem::replace(&mut self.stream, ResponseStream::finished());
        let _ = std::panic::catch_unwind(AssertUnwindSafe(move || drop(old)));
        let err =
            GraphQLResponseBody::from_errors(vec![GraphQLError::new("Internal server error")]);
        part_into(&mut self.frame_buf, &mut self.parts_emitted, &err)
    }

    /// Poll the response stream, turning a panic into a last payload
    /// carrying an error (the stream is finished after a panic).
    fn poll_payload(&mut self, cx: &mut Context<'_>) -> Poll<Option<GraphQLResponseBody>> {
        if self.stream.is_finished() {
            return Poll::Ready(None);
        }
        if let Ok(poll) = std::panic::catch_unwind(AssertUnwindSafe(|| {
            Pin::new(&mut self.stream).poll_next(cx)
        })) {
            return poll;
        }
        let old = std::mem::replace(&mut self.stream, ResponseStream::finished());
        let _ = std::panic::catch_unwind(AssertUnwindSafe(move || drop(old)));
        Poll::Ready(Some(GraphQLResponseBody::from_errors(vec![
            GraphQLError::new("Internal server error"),
        ])))
    }
}

impl http_body::Body for MultipartBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let this = &mut *self;
        if this.stage != Stage::Streaming {
            return Poll::Ready(None);
        }
        // Check shutdown first (one relaxed atomic load when armed) so a
        // response whose work never finishes still ends. Only register a
        // `Notify` waiter when actually parking (`Poll::Pending`).
        if this.shutdown.is_triggered() {
            let data = this.on(Event::Shutdown, None);
            return Poll::Ready(data.map(|bytes| Ok(Frame::data(bytes))));
        }
        let data = match this.poll_payload(cx) {
            Poll::Ready(Some(payload)) => this.on(Event::Payload, Some(&payload)),
            Poll::Ready(None) => this.on(Event::Ended, None),
            Poll::Pending => {
                if this.shutdown.poll_triggered(cx) {
                    this.on(Event::Shutdown, None)
                } else {
                    return Poll::Pending;
                }
            }
        };
        Poll::Ready(data.map(|bytes| Ok(Frame::data(bytes))))
    }

    fn is_end_stream(&self) -> bool {
        self.stage != Stage::Streaming
    }
}

impl Drop for MultipartBody {
    fn drop(&mut self) {
        if let Some((stage, _)) = transition(self.stage, Event::Dropped) {
            self.stage = stage;
        }
        self.frame_buf.release();
    }
}

/// The `200 multipart/mixed` response for `stream`, closed early by
/// `shutdown`.
pub(crate) fn response(stream: ResponseStream, shutdown: Option<&crate::Shutdown>) -> Response {
    let body = MultipartBody {
        stage: Stage::Streaming,
        parts_emitted: 0,
        stream,
        shutdown: crate::shutdown::StreamShutdown::from_shutdown(shutdown),
        frame_buf: FrameBuf::new(),
    };
    let mut response = Response::new(Body::new(body));
    *response.status_mut() = StatusCode::OK;
    let mut headers = HeaderMap::with_capacity(1);
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(MULTIPART_CONTENT_TYPE),
    );
    *response.headers_mut() = headers;
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins the slab buffer rows of `spec/MultipartBody.tla` (`WritePart`):
    /// reclaiming when no frame is kept, allocating a fresh slab (at least
    /// `MULTIPART_SLAB_MIN` once two parts were sent) when a frame is kept,
    /// reusing spare capacity, and never mutating kept frames (`FramesIntact`).
    #[test]
    fn part_buffer_rows() {
        const PART_SLAB_MIN: usize = 4096;
        let part =
            |n: usize| GraphQLResponseBody::from_errors(vec![GraphQLError::new("x".repeat(n))]);
        let mut buf = FrameBuf::new();
        let mut emitted = 0;

        let first = part_into(&mut buf, &mut emitted, &part(10));
        let slab = first.as_ptr();
        let first_copy = first.to_vec();
        assert!(first.len() + buf.capacity() < PART_SLAB_MIN);

        drop(first);
        let second = part_into(&mut buf, &mut emitted, &part(10));
        assert_eq!(second.as_ptr(), slab);
        assert_eq!(second.to_vec(), first_copy);

        let third = part_into(&mut buf, &mut emitted, &part(10));
        assert_ne!(third.as_ptr(), second.as_ptr());
        assert!(third.len() + buf.capacity() >= PART_SLAB_MIN);

        let fourth = part_into(&mut buf, &mut emitted, &part(10));
        assert_eq!(fourth.as_ptr(), third.as_ptr().wrapping_add(third.len()));

        let big = part_into(&mut buf, &mut emitted, &part(9000));
        assert!(big.ends_with(format!("{}\"}}]}}", "x".repeat(9000)).as_bytes()));

        for frame in [&second, &third, &fourth] {
            assert_eq!(frame.to_vec(), first_copy);
        }
    }

    #[test]
    fn part_into_bounds_oversized_hint_and_cleans_up_on_panic() {
        use std::any::Any;
        use std::panic::{AssertUnwindSafe, catch_unwind};
        use std::sync::Arc;

        use artemis_core::{ObjectField, OrderedMap, TypedObject, Value};

        use crate::frame_buf::FRAME_SLAB_MAX_RETAIN;

        struct PanickingTyped;
        impl TypedObject for PanickingTyped {
            fn type_name(&self) -> &'static str {
                "PanickingTyped"
            }
            fn field(&self, _name: &str) -> Option<ObjectField<'_>> {
                None
            }
            fn to_value_object(&self) -> OrderedMap<String, Value> {
                panic!("multipart panic");
            }
            fn as_any(&self) -> &(dyn Any + Send + Sync) {
                self
            }
            fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
                self
            }
        }

        let mut frame_buf = FrameBuf::new();
        let mut emitted = 0u8;
        let ok = GraphQLResponseBody::new(Some(Value::object([("a", Value::from(1))])), vec![]);
        let _ = part_into(&mut frame_buf, &mut emitted, &ok);
        assert_eq!(emitted, 1);

        let bad = GraphQLResponseBody::new(
            Some(Value::object([
                ("pad", Value::from("a".repeat(3000))),
                (
                    "boom",
                    Value::Typed(Arc::new(PanickingTyped) as Arc<dyn TypedObject>),
                ),
            ])),
            vec![],
        );
        assert!(
            catch_unwind(AssertUnwindSafe(|| part_into(
                &mut frame_buf,
                &mut emitted,
                &bad
            )))
            .is_err()
        );
        assert_eq!(emitted, 1);
        assert_eq!(frame_buf.len(), 0);
        assert!(frame_buf.capacity() <= FRAME_SLAB_MAX_RETAIN);

        let clean = part_into(&mut frame_buf, &mut emitted, &ok);
        assert_eq!(emitted, 2);
        assert_eq!(
            &clean[..],
            b"\r\n---\r\nContent-Type: application/json; charset=utf-8\r\n\r\n{\"data\":{\"a\":1}}"
        );

        // Oversized part does not retain oversized slab or unbounded hint.
        let big = GraphQLResponseBody::new(
            Some(Value::object([(
                "blob",
                Value::from("x".repeat(FRAME_SLAB_MAX_RETAIN + 8192)),
            )])),
            vec![],
        );
        let big_frame = part_into(&mut frame_buf, &mut emitted, &big);
        assert!(big_frame.len() > FRAME_SLAB_MAX_RETAIN);
        assert!((frame_buf.hint() as usize) <= FRAME_SLAB_MAX_RETAIN);
        assert!(frame_buf.capacity() <= FRAME_SLAB_MAX_RETAIN);
    }

    #[tokio::test]
    async fn shutdown_ends_always_ready_multipart_stream_and_drains() {
        use artemis_core::Value;
        use http_body_util::BodyExt;

        use crate::Shutdown;

        struct AlwaysReady;
        impl Stream for AlwaysReady {
            type Item = GraphQLResponseBody;
            fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                Poll::Ready(Some(GraphQLResponseBody::new(
                    Some(Value::object([("n", Value::from(1))])),
                    vec![],
                )))
            }
        }

        let shutdown = Shutdown::new();
        let resp = response(ResponseStream::new(AlwaysReady), Some(&shutdown));
        let mut body = resp.into_body();
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(first.ends_with(b"{\"data\":{\"n\":1}}"));
        shutdown.trigger();
        let close = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(&close[..], CLOSE);
        assert!(body.frame().await.is_none());
        drop(body);
        assert!(shutdown.is_drained());
    }
}
