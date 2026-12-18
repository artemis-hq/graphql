//! GraphQL over Server-Sent Events, distinct connections mode (feature
//! `sse`): the `text/event-stream` response body a [`crate::GraphQL`]
//! request negotiated with `Accept: text/event-stream` is answered with,
//! and its lifecycle ([`Stage`], [`Event`], [`transition`]).
//!
//! "GraphQL over SSE" is the `graphql-sse` protocol
//! (<https://github.com/enisdenjo/graphql-sse/blob/master/PROTOCOL.md>):
//! the response's `Content-Type` "MUST always be `text/event-stream`"; each
//! result is a `next` event whose data is the execution result, and the
//! stream ends with a `complete` event, sent with an empty `data:` field so
//! that `EventSource` listeners see it. Framing follows the reference
//! implementation's `print` (`event: <name>\ndata: <json>\n\n`;
//! `event: complete\ndata:\n\n`) and its keep-alive (a `:` comment, first
//! when the stream opens so headers reach the client at once, then every
//! 12 seconds by default).
//!
//! The request side (negotiation, decoding, the context hook) is the HTTP
//! request lifecycle (`src/lifecycle.rs`); this is what happens once the
//! request reached `Reply::EventStream`: negotiating → streaming →
//! done (or aborted, when the client goes away and the body is dropped).
//! A [`crate::Shutdown`] given to the service ends a stream like its source
//! ending would (`complete`), so that a graceful server shutdown, which
//! waits for in-flight responses, can finish.
//!
//! A disconnected client is noticed by hyper, which drops the body: on
//! HTTP/1 it watches the connection's read side while the response is
//! written, so this does not wait for the next event or keep-alive
//! (checked over loopback by `tests/sse.rs`, also for a half-closed
//! connection); a peer that vanishes without closing its TCP connection is
//! only noticed when a write fails, within a keep-alive interval plus the
//! kernel's retransmission timeout.

use std::convert::Infallible;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use artemis_core::GraphQLError;
use artemis_server::stream::Stream;
use artemis_server::{Response as GraphQLResponseBody, ResponseStream};
use axum::body::Body;
use axum::response::Response;
use bytes::{Bytes, BytesMut};
use http::header::{CACHE_CONTROL, CONTENT_TYPE};
use http::{HeaderMap, HeaderValue, StatusCode};
use http_body::Frame;
use tokio::time::{Instant, Interval, MissedTickBehavior};

/// `Content-Type` of an event stream.
pub(crate) const EVENT_STREAM_CONTENT_TYPE: &str = "text/event-stream; charset=utf-8";

/// The keep-alive comment (and the opening one).
const COMMENT: &[u8] = b":\n\n";

/// The `complete` event.
const COMPLETE: &[u8] = b"event: complete\ndata:\n\n";

/// Where an event stream response is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    /// Headers sent; the opening comment is written first.
    Opening,
    /// Writing one `next` per response, and keep-alive comments.
    Streaming,
    /// `complete` written; the body ends. Terminal.
    Done,
    /// The client went away (the body was dropped) before `complete`: the
    /// response stream, and with it the source, is dropped. Terminal.
    Aborted,
}

/// What the body observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// The body was polled for the first time.
    Polled,
    /// The response stream yielded a response.
    Response,
    /// The keep-alive interval elapsed while waiting for one.
    KeepAlive,
    /// The response stream ended (or panicked, after a last `next`
    /// carrying the error).
    Ended,
    /// The server is shutting down ([`crate::Shutdown`]); checked before
    /// the response stream on every poll while streaming.
    Shutdown,
    /// The body was dropped (the client disconnected, or the server is
    /// done with the connection).
    Dropped,
}

/// What the body writes on a transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Write {
    /// Nothing.
    Nothing,
    /// A `:` comment.
    Comment,
    /// `event: next` with the response.
    Next,
    /// `event: complete`.
    Complete,
}

/// The event stream's transition table; `None` for pairs that cannot
/// happen.
#[allow(clippy::match_same_arms)] // one row per rule
pub(crate) const fn transition(stage: Stage, event: Event) -> Option<(Stage, Write)> {
    use Event as E;
    use Stage as S;
    Some(match (stage, event) {
        (S::Opening, E::Polled) => (S::Streaming, Write::Comment),
        (S::Streaming, E::Response) => (S::Streaming, Write::Next),
        (S::Streaming, E::KeepAlive) => (S::Streaming, Write::Comment),
        (S::Streaming, E::Ended | E::Shutdown) => (S::Done, Write::Complete),
        (S::Opening | S::Streaming, E::Dropped) => (S::Aborted, Write::Nothing),
        (S::Done, E::Dropped) => (S::Done, Write::Nothing),
        _ => return None,
    })
}

impl Stage {
    #[track_caller]
    fn on(self, event: Event) -> (Self, Write) {
        match transition(self, event) {
            Some(next) => next,
            None => unreachable!("no event stream transition from {self:?} on {event:?}"),
        }
    }
}

/// `event: next\ndata: <response>\n\n`. The serializer escapes every
/// control character, so the JSON is one line. Writes into `buf` and splits
/// off an immutable `Bytes` frame so subsequent frames reuse the buffer once
/// the previous frame is dropped. `frame_hint` avoids walking the response
/// tree with `json_size_hint` on every frame after the first.
pub(crate) fn next_event_into(
    buf: &mut BytesMut,
    frame_hint: &mut u32,
    response: &GraphQLResponseBody,
) -> Bytes {
    let needed = if *frame_hint == 0 {
        20 + response.json_size_hint()
    } else {
        *frame_hint as usize
    };
    buf.reserve(needed);
    buf.extend_from_slice(b"event: next\ndata: ");
    response.write_json_bytes(|chunk| buf.extend_from_slice(chunk));
    buf.extend_from_slice(b"\n\n");
    let frame = buf.split().freeze();
    let len = u32::try_from(frame.len()).unwrap_or(u32::MAX);
    *frame_hint = (*frame_hint).max(len);
    frame
}

/// Keep-alive timer state for an event stream: avoids storing a ~144-byte
/// `tokio::time::Interval` inline when keep-alive is disabled.
enum KeepAlive {
    Off,
    Pending(Duration),
    Active(Box<Interval>),
}

/// The response body: the response stream as events.
struct EventStreamBody {
    stage: Stage,
    /// Largest frame written so far; packs into `stage`'s padding and avoids
    /// re-walking `json_size_hint` per frame.
    frame_hint: u32,
    stream: ResponseStream,
    keep_alive: KeepAlive,
    shutdown: Option<Box<crate::shutdown::ShutdownWait>>,
    /// Reusable framing buffer; starts empty so idle streams allocate nothing.
    buf: BytesMut,
}

impl EventStreamBody {
    fn on(&mut self, event: Event, response: Option<&GraphQLResponseBody>) -> Option<Bytes> {
        let (stage, write) = self.stage.on(event);
        self.stage = stage;
        match write {
            Write::Nothing => None,
            Write::Comment => Some(Bytes::from_static(COMMENT)),
            Write::Next => {
                response.map(|r| next_event_into(&mut self.buf, &mut self.frame_hint, r))
            }
            Write::Complete => {
                self.stream = ResponseStream::finished();
                self.keep_alive = KeepAlive::Off;
                self.shutdown = None;
                self.buf = BytesMut::new();
                Some(Bytes::from_static(COMPLETE))
            }
        }
    }

    /// Poll the response stream, turning a panic into a last response
    /// carrying an error (the stream is finished after a panic).
    fn poll_response(&mut self, cx: &mut Context<'_>) -> Poll<Option<GraphQLResponseBody>> {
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

impl http_body::Body for EventStreamBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let this = &mut *self;
        let data = match this.stage {
            Stage::Done | Stage::Aborted => return Poll::Ready(None),
            Stage::Opening => {
                if let KeepAlive::Pending(period) = this.keep_alive {
                    let mut interval = tokio::time::interval_at(Instant::now() + period, period);
                    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
                    this.keep_alive = KeepAlive::Active(Box::new(interval));
                }
                this.on(Event::Polled, None)
            }
            Stage::Streaming
                if this
                    .shutdown
                    .as_mut()
                    .is_some_and(|shutdown| Pin::new(&mut **shutdown).poll(cx).is_ready()) =>
            {
                this.on(Event::Shutdown, None)
            }
            Stage::Streaming => match this.poll_response(cx) {
                Poll::Ready(Some(response)) => this.on(Event::Response, Some(&response)),
                Poll::Ready(None) => this.on(Event::Ended, None),
                Poll::Pending => {
                    let tick = match &mut this.keep_alive {
                        KeepAlive::Active(interval) => interval.poll_tick(cx).is_ready(),
                        KeepAlive::Off | KeepAlive::Pending(_) => false,
                    };
                    if !tick {
                        return Poll::Pending;
                    }
                    this.on(Event::KeepAlive, None)
                }
            },
        };
        Poll::Ready(data.map(|bytes| Ok(Frame::data(bytes))))
    }

    fn is_end_stream(&self) -> bool {
        matches!(self.stage, Stage::Done | Stage::Aborted)
    }
}

impl Drop for EventStreamBody {
    fn drop(&mut self) {
        // The client went away (or the response finished): the response
        // stream, and with it the source, is dropped with the body.
        if let Some((stage, _)) = transition(self.stage, Event::Dropped) {
            self.stage = stage;
        }
    }
}

/// The `200 text/event-stream` response for `stream`, with a `:` comment
/// every `keep_alive` while no event is ready, ended early by `shutdown`.
pub(crate) fn response(
    stream: ResponseStream,
    keep_alive: Option<Duration>,
    shutdown: Option<&crate::Shutdown>,
) -> Response {
    let body = EventStreamBody {
        stage: Stage::Opening,
        stream,
        keep_alive: keep_alive.map_or(KeepAlive::Off, KeepAlive::Pending),
        shutdown: shutdown.map(|s| Box::new(s.wait())),
        buf: BytesMut::new(),
        frame_hint: 0,
    };
    let mut response = Response::new(Body::new(body));
    *response.status_mut() = StatusCode::OK;
    let mut headers = HeaderMap::with_capacity(2);
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(EVENT_STREAM_CONTENT_TYPE),
    );
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    *response.headers_mut() = headers;
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins every pair of the 4 × 6 `(Stage, Event)` transition table
    /// to `spec/SseResponse.tla`.
    #[test]
    #[allow(clippy::match_same_arms)]
    fn transition_agrees_with_the_model_on_every_pair() {
        use Event as E;
        use Stage as S;
        let stages = [S::Opening, S::Streaming, S::Done, S::Aborted];
        let events = [
            E::Polled,
            E::Response,
            E::KeepAlive,
            E::Ended,
            E::Shutdown,
            E::Dropped,
        ];
        let spec = |s: Stage, e: Event| -> Option<(Stage, Write)> {
            match (s, e) {
                (S::Opening, E::Polled) => Some((S::Streaming, Write::Comment)),
                (S::Streaming, E::Response) => Some((S::Streaming, Write::Next)),
                (S::Streaming, E::KeepAlive) => Some((S::Streaming, Write::Comment)),
                (S::Streaming, E::Ended | E::Shutdown) => Some((S::Done, Write::Complete)),
                (S::Opening | S::Streaming, E::Dropped) => Some((S::Aborted, Write::Nothing)),
                (S::Done, E::Dropped) => Some((S::Done, Write::Nothing)),
                _ => None,
            }
        };
        let mut defined = 0;
        for s in stages {
            for e in events {
                assert_eq!(transition(s, e), spec(s, e), "({s:?}, {e:?})");
                defined += usize::from(spec(s, e).is_some());
            }
        }
        assert_eq!(defined, 8);
    }
}
