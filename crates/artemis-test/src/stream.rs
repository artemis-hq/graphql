//! [`TestStream`]: collecting subscription and incremental response
//! streams deterministically.

use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use artemis_core::Stream;
use artemis_server::ResponseStream;

use crate::incremental::{Incremental, merge_incremental_refs};
use crate::response::TestResponse;

/// A response stream ([`Server::subscribe`](artemis_server::Server::subscribe)
/// or [`Server::execute_incremental`](artemis_server::Server::execute_incremental))
/// with helpers to collect it.
///
/// Two ways to drive it, neither with timers:
///
/// - **Await** ([`next`](Self::next), [`take`](Self::take),
///   [`collect`](Self::collect)): wait for responses as the source
///   produces them; with [`block_on`](crate::block_on) in a plain `#[test]`
///   or `.await` under `#[tokio::test]`.
/// - **Poll without waiting** ([`next_ready`](Self::next_ready),
///   [`drain_ready`](Self::drain_ready)): what is ready *now*, for
///   asserting that an event produced nothing (yet) — the noop-waker
///   pattern this workspace's own stream tests use.
///
/// ```
/// use artemis_server::{Server, stream};
/// use artemis_test::{Tester, block_on};
///
/// let server = Server::builder()
///     .sdl("type Query { ok: Boolean } type Subscription { count(to: Int!): Int! }")
///     .query("ok", |_| Ok(true))
///     .subscription("count", |ctx| Ok(stream::iter(1..=ctx.arg::<i64>("to")?)))
///     .build()
///     .unwrap();
/// let tester = Tester::new(server);
///
/// block_on(async {
///     let mut events = tester.query("subscription { count(to: 3) }").subscribe().await.unwrap();
///     let first = events.take(2).await;
///     first[1].assert_data(r#"{"count":2}"#);
///     let rest = events.collect().await;
///     assert_eq!(rest.len(), 1);
/// });
/// ```
#[must_use = "streams do nothing unless polled"]
pub struct TestStream {
    inner: ResponseStream,
    seen: usize,
    observed: Observed,
}

/// What the test has seen of the stream (spec/TestStream.tla).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Observed {
    /// No end seen yet: the stream may still yield.
    Open,
    /// The stream returned `None`, or was closed.
    Ended,
}

/// One observation of the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Polled {
    /// A poll returned a response.
    Item,
    /// A poll returned `None`.
    End,
    /// A poll returned `Pending`.
    Pending,
    /// [`TestStream::close`].
    Close,
}

/// The only place the observation changes. A response or `Pending` after
/// the end is a stream that is not fused (`ResponseStream` is): reported.
pub(crate) fn observe(observed: Observed, polled: Polled) -> Result<Observed, &'static str> {
    match (observed, polled) {
        (Observed::Open, Polled::Item | Polled::Pending) => Ok(Observed::Open),
        (Observed::Open | Observed::Ended, Polled::End | Polled::Close) => Ok(Observed::Ended),
        (Observed::Ended, Polled::Item) => Err("the stream yielded a response after it ended"),
        (Observed::Ended, Polled::Pending) => Err("the stream was pending after it ended"),
    }
}

impl std::fmt::Debug for TestStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TestStream")
            .field("seen", &self.seen)
            .field("finished", &self.inner.is_finished())
            .field("observed", &self.observed)
            .finish()
    }
}

impl TestStream {
    /// Wrap a response stream.
    pub fn new(inner: ResponseStream) -> Self {
        Self {
            inner,
            seen: 0,
            observed: Observed::Open,
        }
    }

    /// Poll the stream and record what was seen.
    #[inline]
    #[track_caller]
    fn poll_inner(&mut self, cx: &mut Context<'_>) -> Poll<Option<TestResponse>> {
        let poll = Pin::new(&mut self.inner).poll_next(cx);
        let polled = match &poll {
            Poll::Ready(Some(_)) => Polled::Item,
            Poll::Ready(None) => Polled::End,
            Poll::Pending => Polled::Pending,
        };
        match observe(self.observed, polled) {
            Ok(observed) => self.observed = observed,
            Err(e) => panic_observe(e, self.seen),
        }
        if polled == Polled::Item {
            self.seen += 1;
        }
        poll.map(|r| r.map(TestResponse::new))
    }

    /// The next response, or `None` once the stream has ended.
    pub async fn next(&mut self) -> Option<TestResponse> {
        std::future::poll_fn(|cx| self.poll_inner(cx)).await
    }

    /// Poll once without waiting: `Ready(Some)` if a response is ready
    /// now, `Ready(None)` if the stream has ended, `Pending` otherwise.
    #[track_caller]
    pub fn poll_ready(&mut self) -> Poll<Option<TestResponse>> {
        self.poll_inner(&mut Context::from_waker(Waker::noop()))
    }

    /// The next response if one is ready now (`None` if none is ready or
    /// the stream has ended; see [`is_finished`](Self::is_finished)).
    #[track_caller]
    pub fn next_ready(&mut self) -> Option<TestResponse> {
        match self.poll_ready() {
            Poll::Ready(r) => r,
            Poll::Pending => None,
        }
    }

    /// Every response ready now, without waiting.
    #[track_caller]
    pub fn drain_ready(&mut self) -> Vec<TestResponse> {
        let mut out = Vec::new();
        while let Poll::Ready(Some(r)) = self.poll_ready() {
            out.push(r);
        }
        out
    }

    /// Assert that no response is ready now and the stream is still open
    /// (an event that should produce nothing, or nothing published yet).
    /// Responses that were ready are consumed.
    ///
    /// # Panics
    ///
    /// Showing the responses that were ready; or if the stream has ended
    /// (a stream that ended where it should have stayed open is not
    /// "nothing ready").
    #[track_caller]
    pub fn assert_nothing_ready(&mut self) -> &mut Self {
        let ready = self.drain_ready();
        if !ready.is_empty() {
            panic!(
                "expected no response to be ready, got {}:\n{}",
                ready.len(),
                render(&ready)
            );
        }
        if self.observed == Observed::Ended {
            panic!(
                "expected no response to be ready on an open stream, but the stream ended (after {} responses)",
                self.seen
            );
        }
        self
    }

    /// The next `n` responses.
    ///
    /// # Panics
    ///
    /// If the stream ends first; the message shows what it yielded.
    #[track_caller]
    pub fn take(&mut self, n: usize) -> impl Future<Output = Vec<TestResponse>> + '_ {
        let location = std::panic::Location::caller();
        async move {
            let mut out = Vec::with_capacity(n);
            std::future::poll_fn(|cx| {
                while out.len() < n {
                    match self.poll_inner(cx) {
                        Poll::Ready(Some(r)) => out.push(r),
                        Poll::Ready(None) => panic_short_stream(n, &out, location),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                Poll::Ready(())
            })
            .await;
            out
        }
    }

    /// Every remaining response, until the stream ends (a subscription
    /// whose source never ends never completes: use
    /// [`take`](Self::take)).
    pub async fn collect(mut self) -> Vec<TestResponse> {
        let mut out = Vec::new();
        std::future::poll_fn(|cx| {
            loop {
                match self.poll_inner(cx) {
                    Poll::Ready(Some(r)) => out.push(r),
                    Poll::Ready(None) => return Poll::Ready(()),
                    Poll::Pending => return Poll::Pending,
                }
            }
        })
        .await;
        out
    }

    /// Every remaining payload of an incremental response, and their merge
    /// into the complete result (see [`crate::merge_incremental`]).
    ///
    /// # Panics
    ///
    /// If the payloads are not a well-formed incremental response (see
    /// [`crate::merge_incremental`]); the message shows them.
    #[track_caller]
    pub fn collect_incremental(self) -> impl Future<Output = Incremental> {
        let location = std::panic::Location::caller();
        async move {
            let payloads = self.collect().await;
            incremental_or_panic(payloads, location)
        }
    }

    /// Cancel the stream now (its source and any work in flight are
    /// dropped).
    pub fn close(&mut self) {
        self.inner.close();
        self.observed = observe(self.observed, Polled::Close).unwrap_or(Observed::Ended);
    }

    /// `true` once the stream has ended or been closed.
    pub fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }

    /// How many responses this stream has yielded.
    pub fn seen(&self) -> usize {
        self.seen
    }

    /// The underlying stream.
    pub fn into_response_stream(self) -> ResponseStream {
        self.inner
    }
}

impl Stream for TestStream {
    type Item = TestResponse;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<TestResponse>> {
        self.poll_inner(cx)
    }
}

#[cold]
#[inline(never)]
#[track_caller]
fn panic_observe(reason: &'static str, seen: usize) -> ! {
    panic!("{reason} (after {seen} responses)")
}

#[cold]
#[inline(never)]
fn panic_short_stream(
    expected: usize,
    out: &[TestResponse],
    location: &std::panic::Location<'_>,
) -> ! {
    panic!(
        "expected {expected} more responses, the stream ended after {} (at {location}):\n{}",
        out.len(),
        render(out)
    )
}

/// Merge `payloads`, panicking with them on failure.
pub(crate) fn incremental_or_panic(
    payloads: Vec<TestResponse>,
    location: &std::panic::Location<'_>,
) -> Incremental {
    match merge_incremental_refs(payloads.iter().map(TestResponse::response)) {
        Ok(merged) => Incremental::new(payloads, TestResponse::new(merged)),
        Err(e) => panic!(
            "the payloads do not merge (at {location}): {e}\n{}",
            render(&payloads)
        ),
    }
}

pub(crate) fn render(responses: &[TestResponse]) -> String {
    let mut out = String::new();
    for (i, r) in responses.iter().enumerate() {
        out.push_str(&format!(
            "  [{i}] {}\n",
            crate::path::truncate(&r.to_json_string(), 2000)
        ));
    }
    if out.is_empty() {
        out.push_str("  (nothing)\n");
    }
    out
}

#[cfg(test)]
mod tests {
    use artemis_server::{Server, stream};

    use super::{Observed, TestStream};
    use crate::{Tester, block_on, test_panic};

    fn ended_stream_with_ready_item() -> TestStream {
        let server = Server::builder()
            .sdl("type Query { ok: Boolean } type Subscription { count: Int! }")
            .query("ok", |_| Ok(true))
            .subscription("count", |_| Ok(stream::iter(1..=2_i64)))
            .build()
            .unwrap();
        let tester = Tester::new(server);
        let mut s = block_on(tester.query("subscription { count }").subscribe()).unwrap();
        // Force an unfused-stream violation so `poll_inner` panics on the next poll.
        s.observed = Observed::Ended;
        s
    }

    #[test]
    fn poll_ready_next_ready_and_drain_ready_report_caller_location() {
        let mut s = ended_stream_with_ready_item();
        let mut expected_line = 0;
        let (msg, file, line) = test_panic::capture(|| {
            expected_line = line!() + 1;
            let _ = s.poll_ready();
        });
        assert!(msg.contains("after it ended"), "{msg}");
        assert_eq!(file, file!());
        assert_eq!(line, expected_line);

        let mut s = ended_stream_with_ready_item();
        let mut expected_line = 0;
        let (msg, file, line) = test_panic::capture(|| {
            expected_line = line!() + 1;
            let _ = s.next_ready();
        });
        assert!(msg.contains("after it ended"), "{msg}");
        assert_eq!(file, file!());
        assert_eq!(line, expected_line);

        let mut s = ended_stream_with_ready_item();
        let mut expected_line = 0;
        let (msg, file, line) = test_panic::capture(|| {
            expected_line = line!() + 1;
            let _ = s.drain_ready();
        });
        assert!(msg.contains("after it ended"), "{msg}");
        assert_eq!(file, file!());
        assert_eq!(line, expected_line);
    }
}
