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
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};

use artemis_core::GraphQLError;
use artemis_server::stream::Stream;
use artemis_server::{Response as GraphQLResponseBody, ResponseStream};
use axum::body::Body;
use axum::response::Response;
use bytes::{Bytes, BytesMut};
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, StatusCode};
use http_body::Frame;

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
pub(crate) const fn transition(stage: Stage, event: Event) -> Option<(Stage, Write)> {
    use Event as E;
    use Stage as S;
    Some(match (stage, event) {
        (S::Streaming, E::Payload) => (S::Streaming, Write::Part),
        (S::Streaming, E::Ended | E::Shutdown) => (S::Done, Write::Close),
        (S::Streaming, E::Dropped) => (S::Aborted, Write::Nothing),
        (S::Done, E::Dropped) => (S::Done, Write::Nothing),
        _ => return None,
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

/// Minimum slab size reserved when a consumer retains previous parts in flight
/// (e.g. HTTP/2 pipelining or `BodyExt::collect`), amortizing allocations past
/// the first two parts without growing 1-2 part responses or streaming bodies
/// that reclaim their single buffer.
const PART_SLAB_MIN: usize = 4096;

/// One part: the delimiter, its headers and the payload's JSON.
fn part_into(
    buf: &mut BytesMut,
    frame_hint: &mut u32,
    parts_emitted: &mut u8,
    response: &GraphQLResponseBody,
) -> Bytes {
    let needed = if *frame_hint == 0 {
        PART_HEAD.len() + response.json_size_hint()
    } else {
        *frame_hint as usize
    };
    if buf.capacity() < needed && !buf.try_reclaim(needed) {
        let reserve = if *parts_emitted >= 2 {
            needed.max(PART_SLAB_MIN)
        } else {
            needed
        };
        buf.reserve(reserve);
    }
    buf.extend_from_slice(PART_HEAD);
    response.write_json_bytes(|chunk| buf.extend_from_slice(chunk));
    let frame = buf.split().freeze();
    *frame_hint = (*frame_hint).max(u32::try_from(frame.len()).unwrap_or(u32::MAX));
    *parts_emitted = parts_emitted.saturating_add(1);
    frame
}

struct MultipartBody {
    stage: Stage,
    parts_emitted: u8,
    frame_hint: u32,
    stream: ResponseStream,
    shutdown: Option<Box<crate::shutdown::ShutdownWait>>,
    buf: BytesMut,
}

impl MultipartBody {
    fn on(&mut self, event: Event, response: Option<&GraphQLResponseBody>) -> Option<Bytes> {
        let (stage, write) = self.stage.on(event);
        self.stage = stage;
        match write {
            Write::Nothing => None,
            Write::Part => response.map(|r| {
                part_into(
                    &mut self.buf,
                    &mut self.frame_hint,
                    &mut self.parts_emitted,
                    r,
                )
            }),
            Write::Close => {
                self.stream = ResponseStream::finished();
                self.shutdown = None;
                self.buf = BytesMut::new();
                Some(Bytes::from_static(CLOSE))
            }
        }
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
        self.stream = ResponseStream::finished();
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
        // The shutdown signal first, as the event stream does: a response
        // whose work never finishes still ends.
        if this
            .shutdown
            .as_mut()
            .is_some_and(|shutdown| Pin::new(&mut **shutdown).poll(cx).is_ready())
        {
            let data = this.on(Event::Shutdown, None);
            return Poll::Ready(data.map(|bytes| Ok(Frame::data(bytes))));
        }
        let data = match this.poll_payload(cx) {
            Poll::Ready(Some(payload)) => this.on(Event::Payload, Some(&payload)),
            Poll::Ready(None) => this.on(Event::Ended, None),
            Poll::Pending => return Poll::Pending,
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
    }
}

/// The `200 multipart/mixed` response for `stream`, closed early by
/// `shutdown`.
pub(crate) fn response(stream: ResponseStream, shutdown: Option<&crate::Shutdown>) -> Response {
    let body = MultipartBody {
        stage: Stage::Streaming,
        parts_emitted: 0,
        frame_hint: 0,
        stream,
        shutdown: shutdown.map(|s| Box::new(s.wait())),
        buf: BytesMut::new(),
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

    /// Pins every pair of the 3 × 4 `(Stage, Event)` transition table
    /// to `spec/MultipartBody.tla`.
    #[test]
    fn transition_table_is_pinned() {
        let stages = [Stage::Streaming, Stage::Done, Stage::Aborted];
        let events = [
            Event::Payload,
            Event::Ended,
            Event::Shutdown,
            Event::Dropped,
        ];
        for stage in stages {
            for event in events {
                let expected = match (stage, event) {
                    (Stage::Streaming, Event::Payload) => Some((Stage::Streaming, Write::Part)),
                    (Stage::Streaming, Event::Ended | Event::Shutdown) => {
                        Some((Stage::Done, Write::Close))
                    }
                    (Stage::Streaming, Event::Dropped) => Some((Stage::Aborted, Write::Nothing)),
                    (Stage::Done, Event::Dropped) => Some((Stage::Done, Write::Nothing)),
                    _ => None,
                };
                assert_eq!(
                    transition(stage, event),
                    expected,
                    "mismatch for ({stage:?}, {event:?})"
                );
            }
        }
    }

    /// Pins the slab buffer rows of `spec/MultipartBody.tla` (`WritePart`):
    /// reclaiming when no frame is kept, allocating a fresh slab (at least
    /// `PART_SLAB_MIN` once two parts were sent) when a frame is kept,
    /// reusing spare capacity, and never mutating kept frames (`FramesIntact`).
    #[test]
    fn part_buffer_rows() {
        let part =
            |n: usize| GraphQLResponseBody::from_errors(vec![GraphQLError::new("x".repeat(n))]);
        let mut buf = BytesMut::new();
        let mut hint = 0;
        let mut emitted = 0;

        let first = part_into(&mut buf, &mut hint, &mut emitted, &part(10));
        let slab = first.as_ptr();
        let first_copy = first.to_vec();
        assert!(first.len() + buf.capacity() < PART_SLAB_MIN);

        drop(first);
        let second = part_into(&mut buf, &mut hint, &mut emitted, &part(10));
        assert_eq!(second.as_ptr(), slab);
        assert_eq!(second.to_vec(), first_copy);

        let third = part_into(&mut buf, &mut hint, &mut emitted, &part(10));
        assert_ne!(third.as_ptr(), second.as_ptr());
        assert!(third.len() + buf.capacity() >= PART_SLAB_MIN);

        let fourth = part_into(&mut buf, &mut hint, &mut emitted, &part(10));
        assert_eq!(fourth.as_ptr(), third.as_ptr().wrapping_add(third.len()));

        let big = part_into(&mut buf, &mut hint, &mut emitted, &part(9000));
        assert!(big.ends_with(format!("{}\"}}]}}", "x".repeat(9000)).as_bytes()));

        for frame in [&second, &third, &fourth] {
            assert_eq!(frame.to_vec(), first_copy);
        }
    }
}
