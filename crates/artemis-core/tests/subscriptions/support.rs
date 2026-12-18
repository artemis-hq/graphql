//! Source event streams for subscription tests: a runtime-agnostic channel
//! (the graphql-js tests' `SimplePubSub`) that records when its receiving end
//! is dropped, so cancellation can be asserted.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use std::ops::Deref;

use artemis_core::subscription::__private::SubscriptionPlanProbe;
use artemis_core::{
    EventStream, ExecutionRequest, FieldError, Schema, Stream, StreamResult, Value,
};

/// [`artemis_core::subscribe`], with every event forced through the general
/// executor when `force_executor` is `true` (the `on_executor` module re-runs
/// the subscription suites that way, so their pinned responses check both the
/// compiled plan and the executor).
#[allow(clippy::result_large_err)] // mirrors `artemis_core::subscribe`
pub(crate) async fn subscribe_with_mode<'s, S>(
    force_executor: bool,
    schema: S,
    mut request: ExecutionRequest,
) -> StreamResult<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    if force_executor {
        request.data.insert(SubscriptionPlanProbe::force_dynamic());
    }
    artemis_core::subscribe(schema, request).await
}

#[derive(Default)]
struct ChannelState {
    queue: VecDeque<Result<Value, FieldError>>,
    closed: bool,
    waker: Option<Waker>,
}

/// The sending end of a [`channel`].
#[derive(Clone)]
pub(crate) struct Sender {
    state: Arc<Mutex<ChannelState>>,
    receiver_dropped: Arc<AtomicBool>,
}

impl Sender {
    /// Queue an event; `false` once the receiver is gone.
    pub(crate) fn send(&self, event: Value) -> bool {
        self.push(Ok(event))
    }

    /// Queue an error (ends the subscription).
    pub(crate) fn fail(&self, error: FieldError) -> bool {
        self.push(Err(error))
    }

    fn push(&self, item: Result<Value, FieldError>) -> bool {
        if self.receiver_dropped.load(Ordering::SeqCst) {
            return false;
        }
        let mut state = self.state.lock().unwrap();
        state.queue.push_back(item);
        if let Some(w) = state.waker.take() {
            w.wake();
        }
        true
    }

    /// Complete the stream after the queued events.
    pub(crate) fn close(&self) {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        if let Some(w) = state.waker.take() {
            w.wake();
        }
    }

    /// `true` once the receiving stream has been dropped.
    pub(crate) fn receiver_dropped(&self) -> bool {
        self.receiver_dropped.load(Ordering::SeqCst)
    }
}

/// The receiving end: a source event stream.
pub(crate) struct Receiver {
    state: Arc<Mutex<ChannelState>>,
    dropped: Arc<AtomicBool>,
}

impl Stream for Receiver {
    type Item = Result<Value, FieldError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut state = self.state.lock().unwrap();
        if let Some(item) = state.queue.pop_front() {
            return Poll::Ready(Some(item));
        }
        if state.closed {
            return Poll::Ready(None);
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// A single-subscriber event channel.
pub(crate) fn channel() -> (Sender, Receiver) {
    let state = Arc::new(Mutex::new(ChannelState::default()));
    let dropped = Arc::new(AtomicBool::new(false));
    (
        Sender {
            state: Arc::clone(&state),
            receiver_dropped: Arc::clone(&dropped),
        },
        Receiver { state, dropped },
    )
}

/// A fan-out publisher: every subscriber gets every event published after
/// it subscribed (graphql-js' `SimplePubSub`).
#[derive(Clone, Default)]
pub(crate) struct PubSub {
    subscribers: Arc<Mutex<Vec<Sender>>>,
    subscribed: Arc<AtomicUsize>,
}

impl PubSub {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// A new subscriber's source stream.
    pub(crate) fn subscribe(&self) -> EventStream {
        let (tx, rx) = channel();
        self.subscribers.lock().unwrap().push(tx);
        self.subscribed.fetch_add(1, Ordering::SeqCst);
        artemis_core::subscription::event_stream(rx)
    }

    /// Publish to every live subscriber; returns how many received it.
    pub(crate) fn publish(&self, event: &Value) -> usize {
        let mut subs = self.subscribers.lock().unwrap();
        subs.retain(|s| !s.receiver_dropped());
        subs.iter().filter(|s| s.send(event.clone())).count()
    }

    /// Number of live subscribers.
    pub(crate) fn live(&self) -> usize {
        let mut subs = self.subscribers.lock().unwrap();
        subs.retain(|s| !s.receiver_dropped());
        subs.len()
    }

    /// Number of subscribe calls so far.
    pub(crate) fn subscribe_calls(&self) -> usize {
        self.subscribed.load(Ordering::SeqCst)
    }
}

/// Poll `stream` once without waiting: `Some(item)` if it is ready.
pub(crate) fn poll_once<S: Stream + Unpin>(stream: &mut S) -> Poll<Option<S::Item>> {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    Pin::new(stream).poll_next(&mut cx)
}
