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
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use artemis_server::{Response as GraphQLResponseBody, ResponseStream};
use axum::body::Body;
use axum::response::Response;
use bytes::Bytes;
use http::header::{CACHE_CONTROL, CONTENT_TYPE};
use http::{HeaderMap, HeaderValue, StatusCode};
use http_body::Frame;
use tokio::time::{Instant, Interval, MissedTickBehavior};

use crate::frame_buf::{FrameBuf, encode_frame_isolated, poll_response_isolated};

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
#[deny(clippy::wildcard_enum_match_arm)]
#[allow(clippy::match_same_arms)] // one row per rule
pub(crate) const fn transition(stage: Stage, event: Event) -> Option<(Stage, Write)> {
    use Event as E;
    use Stage as S;
    Some(match stage {
        S::Opening => match event {
            E::Polled => (S::Streaming, Write::Comment),
            E::Dropped => (S::Aborted, Write::Nothing),
            E::Response | E::KeepAlive | E::Ended | E::Shutdown => return None,
        },
        S::Streaming => match event {
            E::Response => (S::Streaming, Write::Next),
            E::KeepAlive => (S::Streaming, Write::Comment),
            E::Ended | E::Shutdown => (S::Done, Write::Complete),
            E::Dropped => (S::Aborted, Write::Nothing),
            E::Polled => return None,
        },
        S::Done => match event {
            E::Dropped => (S::Done, Write::Nothing),
            E::Polled | E::Response | E::KeepAlive | E::Ended | E::Shutdown => return None,
        },
        S::Aborted => match event {
            E::Polled | E::Response | E::KeepAlive | E::Ended | E::Shutdown | E::Dropped => {
                return None;
            }
        },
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

/// Prefix and suffix framing a `next` SSE event.
const NEXT_PREFIX: &[u8] = b"event: next\ndata: ";
const NEXT_SUFFIX: &[u8] = b"\n\n";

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
    events_emitted: u8,
    stream: ResponseStream,
    keep_alive: KeepAlive,
    shutdown: crate::shutdown::StreamShutdown,
    /// Reusable framing buffer; starts empty and is released on completion or drop.
    frame_buf: FrameBuf,
}

impl EventStreamBody {
    fn on(&mut self, event: Event, response: Option<&GraphQLResponseBody>) -> Option<Bytes> {
        let (stage, write) = self.stage.on(event);
        self.stage = stage;
        match write {
            Write::Nothing => None,
            Write::Comment => Some(Bytes::from_static(COMMENT)),
            Write::Next => response.map(|r| {
                encode_frame_isolated(
                    &mut self.stream,
                    &mut self.frame_buf,
                    &mut self.events_emitted,
                    NEXT_PREFIX,
                    r,
                    NEXT_SUFFIX,
                )
            }),
            Write::Complete => {
                self.stream = ResponseStream::finished();
                self.keep_alive = KeepAlive::Off;
                self.shutdown.release_wait();
                self.frame_buf.release();
                Some(Bytes::from_static(COMPLETE))
            }
        }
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
            Stage::Opening => this.on(Event::Polled, None),
            Stage::Streaming if this.shutdown.is_triggered() => this.on(Event::Shutdown, None),
            Stage::Streaming => match poll_response_isolated(&mut this.stream, cx) {
                Poll::Ready(Some(response)) => this.on(Event::Response, Some(&response)),
                Poll::Ready(None) => this.on(Event::Ended, None),
                Poll::Pending => {
                    if this.shutdown.poll_triggered(cx) {
                        this.on(Event::Shutdown, None)
                    } else {
                        let tick = match &mut this.keep_alive {
                            KeepAlive::Off => false,
                            KeepAlive::Pending(period) => {
                                let period = *period;
                                arm_keep_alive(&mut this.keep_alive, period, cx)
                            }
                            KeepAlive::Active(interval) => interval.poll_tick(cx).is_ready(),
                        };
                        if !tick {
                            return Poll::Pending;
                        }
                        this.on(Event::KeepAlive, None)
                    }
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
        self.frame_buf.release();
    }
}

/// Cold first-park path: arm the SSE keep-alive interval on the first
/// `Poll::Pending` so non-parking streams never allocate a `tokio::time::Interval`.
#[cold]
fn arm_keep_alive(keep_alive: &mut KeepAlive, period: Duration, cx: &mut Context<'_>) -> bool {
    let mut interval = Box::new(tokio::time::interval_at(Instant::now() + period, period));
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let ready = interval.poll_tick(cx).is_ready();
    *keep_alive = KeepAlive::Active(interval);
    ready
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
        events_emitted: 0,
        stream,
        keep_alive: keep_alive.map_or(KeepAlive::Off, KeepAlive::Pending),
        shutdown: crate::shutdown::StreamShutdown::from_shutdown(shutdown),
        frame_buf: FrameBuf::new(),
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
    use artemis_core::GraphQLError;
    use artemis_server::stream::Stream;

    use super::*;
    use crate::frame_buf::ReservePolicy;

    fn next_event_into(
        frame_buf: &mut FrameBuf,
        events_emitted: &mut u8,
        response: &GraphQLResponseBody,
    ) -> Bytes {
        let emitted = *events_emitted;
        let frame = frame_buf.write_json_frame(
            ReservePolicy::StreamAmortized {
                frames_emitted: emitted,
            },
            NEXT_PREFIX,
            response,
            NEXT_SUFFIX,
        );
        *events_emitted = events_emitted.saturating_add(1);
        frame
    }

    #[test]
    fn next_event_into_amortizes_slabs_when_frames_stay_in_flight() {
        const EVENT_SLAB_MIN: usize = 4096;
        let event =
            |n: usize| GraphQLResponseBody::from_errors(vec![GraphQLError::new("x".repeat(n))]);
        let mut buf = FrameBuf::new();
        let mut emitted = 0u8;

        let first = next_event_into(&mut buf, &mut emitted, &event(10));
        let slab = first.as_ptr();
        let first_copy = first.to_vec();
        assert!(first.len() + buf.capacity() < EVENT_SLAB_MIN);

        drop(first);
        let second = next_event_into(&mut buf, &mut emitted, &event(10));
        assert_eq!(second.as_ptr(), slab);
        assert_eq!(second.to_vec(), first_copy);

        // With `second` still in flight after 2 events, allocate a 4 KiB slab
        // and pack subsequent events contiguously into it.
        let third = next_event_into(&mut buf, &mut emitted, &event(10));
        assert_ne!(third.as_ptr(), second.as_ptr());
        assert!(third.len() + buf.capacity() >= EVENT_SLAB_MIN);

        let fourth = next_event_into(&mut buf, &mut emitted, &event(10));
        assert_eq!(fourth.as_ptr(), third.as_ptr().wrapping_add(third.len()));

        for frame in [&second, &third, &fourth] {
            assert_eq!(frame.to_vec(), first_copy);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn lazy_keep_alive_and_shutdown_on_ready_stream() {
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

        struct OnceThenPending(bool);
        impl Stream for OnceThenPending {
            type Item = GraphQLResponseBody;
            fn poll_next(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                if self.0 {
                    Poll::Pending
                } else {
                    self.0 = true;
                    Poll::Ready(Some(GraphQLResponseBody::new(
                        Some(Value::object([("n", Value::from(1))])),
                        vec![],
                    )))
                }
            }
        }

        // 1. Always-ready stream with shutdown + keep-alive: triggering
        // shutdown before ever parking still terminates with `complete`.
        let shutdown = Shutdown::new();
        let resp = response(
            ResponseStream::new(AlwaysReady),
            Some(Duration::from_secs(12)),
            Some(&shutdown),
        );
        let mut body = resp.into_body();
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            &b":\n\n"[..]
        );
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            &b"event: next\ndata: {\"data\":{\"n\":1}}\n\n"[..]
        );
        shutdown.trigger();
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            &b"event: complete\ndata:\n\n"[..]
        );
        assert!(body.frame().await.is_none());
        drop(body);
        assert!(shutdown.is_drained());

        // 2. Stream yielding one immediate item then going idle lazily arms
        // the keep-alive interval on first Pending and emits `:\n\n` after period.
        let resp = response(
            ResponseStream::new(OnceThenPending(false)),
            Some(Duration::from_secs(5)),
            None,
        );
        let mut body = resp.into_body();
        let start = Instant::now();
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            &b":\n\n"[..]
        );
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            &b"event: next\ndata: {\"data\":{\"n\":1}}\n\n"[..]
        );
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            &b":\n\n"[..]
        );
        assert_eq!(start.elapsed(), Duration::from_secs(5));
    }
}
