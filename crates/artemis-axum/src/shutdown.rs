//! The graceful-shutdown signal and awaitable stream drain tracker of the
//! streaming transports.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Waker};

use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;

/// Explicit lifecycle state of a [`Shutdown`] signal and its tracked streams.
///
/// Invariants:
/// - In `Draining { active }`, `active >= 1` always holds (dropping to `0`
///   transitions immediately to `Drained`).
/// - `Drained` is terminal: no event transitions out of `Drained`.
/// - `active <= ACTIVE_MASK`, so the state packs into one word
///   ([`DrainState::encode`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainState {
    /// Normal operation; `active` streams/connections are open.
    Running { active: usize },
    /// Shutdown was triggered while `active` (> 0) streams/connections were open.
    Draining { active: usize },
    /// Shutdown was triggered and all tracked streams/connections have finished.
    Drained,
}

/// Bits of the packed word above the active count: the phase tag.
const PHASE_SHIFT: u32 = usize::BITS - 2;
/// Bits of the packed word holding the active count.
const ACTIVE_MASK: usize = (1 << PHASE_SHIFT) - 1;
const PHASE_RUNNING: usize = 0;
const PHASE_DRAINING: usize = 1;
const PHASE_DRAINED: usize = 2;

impl DrainState {
    /// Pack into one word (phase tag in the top two bits, active count
    /// below), so the whole state lives behind a single atomic and every
    /// check-and-transition is one compare-and-swap.
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn encode(self) -> usize {
        match self {
            Self::Running { active } => (PHASE_RUNNING << PHASE_SHIFT) | active,
            Self::Draining { active } => (PHASE_DRAINING << PHASE_SHIFT) | active,
            Self::Drained => PHASE_DRAINED << PHASE_SHIFT,
        }
    }

    /// Inverse of [`encode`](Self::encode). Only words produced by `encode`
    /// are ever stored, so the unused fourth tag cannot occur.
    const fn decode(word: usize) -> Self {
        let active = word & ACTIVE_MASK;
        match word >> PHASE_SHIFT {
            PHASE_RUNNING => Self::Running { active },
            PHASE_DRAINING => Self::Draining { active },
            PHASE_DRAINED => Self::Drained,
            _ => panic!("invalid DrainState phase tag"),
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn is_triggered(self) -> bool {
        match self {
            Self::Running { .. } => false,
            Self::Draining { .. } | Self::Drained => true,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn is_drained(self) -> bool {
        match self {
            Self::Running { .. } | Self::Draining { .. } => false,
            Self::Drained => true,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn active(self) -> usize {
        match self {
            Self::Running { active } | Self::Draining { active } => active,
            Self::Drained => 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainEvent {
    Register,
    Release,
    Trigger,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainEffect {
    None,
    Registered,
    NotifyTriggered,
    NotifyTriggeredAndDrained,
    NotifyDrained,
}

/// Pure transition table for [`Shutdown`]'s drain state machine.
#[deny(clippy::wildcard_enum_match_arm)]
const fn transition(state: DrainState, event: DrainEvent) -> (DrainState, DrainEffect) {
    match state {
        DrainState::Running { active } => match event {
            DrainEvent::Register => {
                assert!(active < ACTIVE_MASK, "active stream count overflow");
                (
                    DrainState::Running { active: active + 1 },
                    DrainEffect::Registered,
                )
            }
            DrainEvent::Release => (
                DrainState::Running {
                    active: active.saturating_sub(1),
                },
                DrainEffect::None,
            ),
            DrainEvent::Trigger => {
                if active == 0 {
                    (DrainState::Drained, DrainEffect::NotifyTriggeredAndDrained)
                } else {
                    (
                        DrainState::Draining { active },
                        DrainEffect::NotifyTriggered,
                    )
                }
            }
        },
        DrainState::Draining { active } => match event {
            DrainEvent::Register | DrainEvent::Trigger => {
                (DrainState::Draining { active }, DrainEffect::None)
            }
            DrainEvent::Release => {
                if active <= 1 {
                    (DrainState::Drained, DrainEffect::NotifyDrained)
                } else {
                    (
                        DrainState::Draining { active: active - 1 },
                        DrainEffect::None,
                    )
                }
            }
        },
        DrainState::Drained => match event {
            DrainEvent::Register | DrainEvent::Release | DrainEvent::Trigger => {
                (DrainState::Drained, DrainEffect::None)
            }
        },
    }
}

/// A graceful-shutdown signal and awaitable drain tracker for streams and
/// connections that outlive a request: when [triggered](Shutdown::trigger),
/// every WebSocket connection of the `ws::GraphQLWs` services it was given to
/// (feature `ws`) cancels its operations and closes with `1001 Going Away`
/// (new connections close at once), every `multipart/mixed` incremental
/// response of the [`crate::GraphQL`] services it was given to ends with its
/// close delimiter (one opened afterwards closes at once), and every event
/// stream (feature `sse`) ends with a `complete` event (a stream opened
/// afterwards ends at once). Cloning shares the signal and drain tracker.
///
/// Every active SSE stream, `multipart/mixed` response, and WebSocket
/// connection opened before [`trigger`](Shutdown::trigger) holds an
/// unwind-safe RAII guard so callers can await full drain via
/// [`trigger_and_wait`](Shutdown::trigger_and_wait) or
/// [`wait_drained`](Shutdown::wait_drained), or inspect the current count via
/// [`active_streams`](Shutdown::active_streams) and
/// [`is_drained`](Shutdown::is_drained).
///
/// `axum::serve`'s graceful shutdown waits for in-flight HTTP responses,
/// which a subscription's event stream never finishes by itself, and does
/// not track upgraded WebSocket connections at all; trigger this from the
/// same signal:
///
/// ```no_run
/// use artemis_axum::{GraphQL, Shutdown};
/// # async fn ctrl_c() {}
/// # async fn run(server: artemis_server::Server, listener: tokio::net::TcpListener) {
/// let shutdown = Shutdown::new();
/// let drain = shutdown.clone();
/// let app = axum::Router::new()
///     .route_service("/graphql", GraphQL::new(server).shutdown(shutdown.clone()));
/// axum::serve(listener, app)
///     .with_graceful_shutdown(async move {
///         ctrl_c().await; // e.g. `tokio::signal::ctrl_c()`
///         shutdown.trigger();
///     })
///     .await
///     .unwrap();
/// // Wait for all SSE, multipart, and upgraded WebSocket streams to finish draining.
/// drain.wait_drained().await;
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct Shutdown {
    inner: Arc<ShutdownInner>,
}

/// Cache-line padding (`128` bytes covers both Apple Silicon 128-byte lines
/// and x86-64 64-byte lines) so `Arc<ShutdownInner>` refcount traffic and
/// `Notify` locks do not false-share with the packed [`DrainState`] word.
#[repr(align(128))]
#[derive(Debug)]
struct CachePadded<T>(T);

#[derive(Debug)]
struct ShutdownInner {
    /// The [`DrainState`], [packed](DrainState::encode) into one word: the
    /// lifecycle's single synchronization boundary. Every change goes
    /// through [`apply`](Self::apply)'s compare-and-swap over the pure
    /// [`transition`], so check and transition are atomic; reading it (every
    /// poll of every stream checks for shutdown) is one load, never a lock.
    state: CachePadded<AtomicUsize>,
    /// Woken (`notify_waiters`) on the transition out of `Running`.
    trigger_notify: Arc<Notify>,
    /// Woken (`notify_waiters`) on the transition into `Drained`.
    drain_notify: Notify,
}

impl ShutdownInner {
    #[inline]
    fn load_acquire(&self) -> DrainState {
        DrainState::decode(self.state.0.load(Ordering::Acquire))
    }

    #[inline]
    fn load_seqcst(&self) -> DrainState {
        DrainState::decode(self.state.0.load(Ordering::SeqCst))
    }

    #[inline]
    fn is_triggered_relaxed(&self) -> bool {
        DrainState::decode(self.state.0.load(Ordering::Relaxed)).is_triggered()
    }

    #[inline]
    fn is_triggered_seqcst(&self) -> bool {
        self.load_seqcst().is_triggered()
    }

    /// Apply `event` atomically, then wake the waiters its effect names
    /// (after the new state is published, so a woken waiter observes it).
    #[deny(clippy::wildcard_enum_match_arm)]
    fn apply(&self, event: DrainEvent) -> DrainEffect {
        let mut word = self.state.0.load(Ordering::Relaxed);
        let effect = loop {
            let current = DrainState::decode(word);
            let (next, effect) = transition(current, event);
            if next == current {
                break effect;
            }
            let success_ord = match effect {
                DrainEffect::None | DrainEffect::Registered => Ordering::AcqRel,
                DrainEffect::NotifyTriggered
                | DrainEffect::NotifyTriggeredAndDrained
                | DrainEffect::NotifyDrained => Ordering::SeqCst,
            };
            match self.state.0.compare_exchange_weak(
                word,
                next.encode(),
                success_ord,
                Ordering::Relaxed,
            ) {
                Ok(_) => break effect,
                Err(actual) => word = actual,
            }
        };
        match effect {
            DrainEffect::None | DrainEffect::Registered => {}
            DrainEffect::NotifyTriggered => {
                self.trigger_notify.notify_waiters();
            }
            DrainEffect::NotifyTriggeredAndDrained => {
                self.trigger_notify.notify_waiters();
                self.drain_notify.notify_waiters();
            }
            DrainEffect::NotifyDrained => {
                self.drain_notify.notify_waiters();
            }
        }
        effect
    }

    fn is_triggered(&self) -> bool {
        self.load_acquire().is_triggered()
    }

    fn is_drained(&self) -> bool {
        self.load_acquire().is_drained()
    }

    fn is_drained_seqcst(&self) -> bool {
        self.load_seqcst().is_drained()
    }

    fn active_streams(&self) -> usize {
        self.load_acquire().active()
    }
}

impl Default for Shutdown {
    fn default() -> Self {
        Self::new()
    }
}

impl Shutdown {
    /// A signal not yet triggered, with zero active streams.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(ShutdownInner {
                state: CachePadded(AtomicUsize::new(DrainState::Running { active: 0 }.encode())),
                trigger_notify: Arc::new(Notify::new()),
                drain_notify: Notify::new(),
            }),
        }
    }

    /// Close every connection and end every event and multipart stream (see above).
    ///
    /// Idempotent: calling `trigger` more than once has no additional effect.
    pub fn trigger(&self) {
        let _ = self.inner.apply(DrainEvent::Trigger);
    }

    /// Whether [`trigger`](Self::trigger) was called.
    pub fn is_triggered(&self) -> bool {
        self.inner.is_triggered()
    }

    /// The number of currently active streams and WebSocket connections
    /// tracked by this shutdown signal.
    pub fn active_streams(&self) -> usize {
        self.inner.active_streams()
    }

    /// Whether [`trigger`](Self::trigger) has been called and all tracked
    /// streams and WebSocket connections have finished and dropped.
    pub fn is_drained(&self) -> bool {
        self.inner.is_drained()
    }

    /// Wait until [`trigger`](Self::trigger) has been called **and** every
    /// tracked SSE stream, `multipart/mixed` response, and WebSocket
    /// connection has finished and dropped.
    ///
    /// If called before [`trigger`](Self::trigger), this suspends with zero
    /// busy-polling until `trigger` is called and all active streams have
    /// subsequently dropped. If shutdown is already drained (including when
    /// `trigger` was called with zero active streams), this returns
    /// immediately.
    pub async fn wait_drained(&self) {
        loop {
            if self.is_drained() {
                return;
            }
            let notified = self.inner.drain_notify.notified();
            tokio::pin!(notified);
            // Register in `drain_notify`'s waiter list before re-checking the
            // state, so a concurrent transition to `Drained` (which stores the
            // state before `notify_waiters`) cannot be missed between the
            // check and `.await`.
            notified.as_mut().enable();
            if self.inner.is_drained_seqcst() {
                return;
            }
            notified.await;
        }
    }

    /// Trigger graceful shutdown and wait until every tracked SSE stream,
    /// `multipart/mixed` response, and WebSocket connection has finished and
    /// dropped.
    ///
    /// Equivalent to calling [`trigger`](Self::trigger) followed by
    /// [`wait_drained`](Self::wait_drained). The trigger happens when this
    /// is called, not when the returned future is first polled, so dropping
    /// the future (polled or not, e.g. a losing `select!` branch or an
    /// elapsed timeout) still leaves shutdown triggered. The future resolves
    /// at once when no streams are active.
    pub fn trigger_and_wait(&self) -> impl Future<Output = ()> + Send + '_ {
        self.trigger();
        self.wait_drained()
    }

    /// Register a newly opened stream or WebSocket connection with this
    /// shutdown signal.
    ///
    /// If shutdown has not been triggered yet, atomically increments the
    /// active count and returns [`StreamShutdown::ArmedUnregistered`] holding
    /// an unwind-safe RAII [`StreamGuard`] with zero heap allocation (the
    /// `Notify` waiter is allocated lazily only if the stream actually parks).
    /// If shutdown has already been triggered, does not increment the active
    /// count and returns [`StreamShutdown::AlreadyTriggered`] so the stream
    /// closes immediately without preventing drain.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn register(&self) -> StreamShutdown {
        match self.inner.apply(DrainEvent::Register) {
            DrainEffect::Registered => StreamShutdown::ArmedUnregistered(StreamGuard {
                inner: Arc::clone(&self.inner),
            }),
            DrainEffect::None
            | DrainEffect::NotifyTriggered
            | DrainEffect::NotifyTriggeredAndDrained
            | DrainEffect::NotifyDrained => StreamShutdown::AlreadyTriggered,
        }
    }
}

/// Unwind-safe RAII guard representing one active stream or connection
/// tracked by a [`Shutdown`]. Dropping the guard always decrements the active
/// count and wakes [`Shutdown::wait_drained`] waiters once drained.
#[derive(Debug)]
pub(crate) struct StreamGuard {
    inner: Arc<ShutdownInner>,
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        let _ = self.inner.apply(DrainEvent::Release);
    }
}

/// Boxed waiter state held by [`StreamShutdown::ArmedRegistered`] once a
/// stream has actually parked (`Poll::Pending`). Owns the sole [`StreamGuard`]
/// so moving between unregistered, registered, and draining needs zero extra
/// `Arc` refcount operations.
pub(crate) struct RegisteredShutdown {
    guard: StreamGuard,
    notified: Pin<Box<OwnedNotified>>,
    last_waker: Waker,
}

/// Register `cx.waker()` on `notified`, re-arming on spurious readiness before
/// trigger, and perform the post-registration `SeqCst` double-check
/// (`spec/ShutdownWait.tla`, steps `PRegPollN`–`PRegDouble`).
///
/// Returns `Ok(notified)` if still not triggered (with `cx.waker()` now
/// registered), or `Err(())` if shutdown was triggered.
fn poll_and_rearm(
    inner: &ShutdownInner,
    mut notified: Pin<Box<OwnedNotified>>,
    cx: &mut Context<'_>,
) -> Result<Pin<Box<OwnedNotified>>, ()> {
    while notified.as_mut().poll(cx).is_ready() {
        if inner.is_triggered_seqcst() {
            return Err(());
        }
        notified = Box::pin(Arc::clone(&inner.trigger_notify).notified_owned());
    }
    if inner.is_triggered_seqcst() {
        return Err(());
    }
    Ok(notified)
}

/// Explicit per-stream shutdown tracking state shared by SSE, multipart, and
/// WebSocket transports.
pub(crate) enum StreamShutdown {
    /// No [`Shutdown`] handle was attached to the service.
    None,
    /// Registered before [`Shutdown::trigger`] with zero heap allocation:
    /// holds `StreamGuard`, and only allocates a `Notify` waiter if the stream
    /// actually parks (`Poll::Pending`).
    ArmedUnregistered(StreamGuard),
    /// Registered before [`Shutdown::trigger`] and parked on `trigger_notify`.
    ArmedRegistered(Box<RegisteredShutdown>),
    /// The stream is closing/flushing its terminal frame: any `Notify` waiter
    /// has been released, while the [`StreamGuard`] stays held until the body
    /// drops or the connection enters `Closed`.
    Draining(StreamGuard),
    /// Opened after [`Shutdown::trigger`] was already called: ends
    /// immediately without holding a drain guard.
    AlreadyTriggered,
}

impl StreamShutdown {
    /// Attach a newly opened stream/connection to `shutdown`, if configured.
    #[inline]
    pub(crate) fn from_shutdown(shutdown: Option<&Shutdown>) -> Self {
        match shutdown {
            Some(shutdown) => shutdown.register(),
            None => Self::None,
        }
    }

    /// Cheap lock-free check (one relaxed atomic load when armed) for whether
    /// graceful shutdown has been triggered, without registering a waker.
    ///
    /// Call this before polling a stream so shutdown still takes priority over
    /// ready items, and call [`poll_triggered`](Self::poll_triggered) only when
    /// about to return `Poll::Pending` so non-parking streams never allocate a
    /// `Notify` waiter or lock its waitlist.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn is_triggered(&self) -> bool {
        match self {
            Self::None | Self::Draining(_) => false,
            Self::AlreadyTriggered => true,
            Self::ArmedUnregistered(guard) => guard.inner.is_triggered_relaxed(),
            Self::ArmedRegistered(reg) => reg.guard.inner.is_triggered_relaxed(),
        }
    }

    /// Poll whether graceful shutdown has been triggered for this stream,
    /// registering `cx.waker()` with `Notify` if not yet triggered.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn poll_triggered(&mut self, cx: &mut Context<'_>) -> bool {
        match self {
            Self::None | Self::Draining(_) => false,
            Self::AlreadyTriggered => true,
            Self::ArmedUnregistered(guard) => {
                if guard.inner.is_triggered_relaxed() {
                    return true;
                }
                self.register_waiter(cx)
            }
            Self::ArmedRegistered(reg) => {
                if reg.guard.inner.is_triggered_relaxed() {
                    return true;
                }
                if reg.last_waker.will_wake(cx.waker()) {
                    return false;
                }
                Self::reregister_waiter(reg, cx)
            }
        }
    }

    /// Slow path: allocate and register the `OwnedNotified` waiter on first
    /// `Poll::Pending`, transitioning `ArmedUnregistered` -> `ArmedRegistered`.
    #[cold]
    fn register_waiter(&mut self, cx: &mut Context<'_>) -> bool {
        let Self::ArmedUnregistered(guard) = self else {
            unreachable!("register_waiter called outside ArmedUnregistered");
        };
        let notified = Box::pin(Arc::clone(&guard.inner.trigger_notify).notified_owned());
        let Ok(notified) = poll_and_rearm(&guard.inner, notified, cx) else {
            return true;
        };
        let last_waker = cx.waker().clone();
        let Self::ArmedUnregistered(guard) = std::mem::replace(self, Self::None) else {
            unreachable!();
        };
        *self = Self::ArmedRegistered(Box::new(RegisteredShutdown {
            guard,
            notified,
            last_waker,
        }));
        false
    }

    /// Slow path: re-register an already-boxed waiter in place when the task's
    /// waker changed.
    ///
    /// Updates `last_waker` after `reg.notified` has registered `cx.waker()`
    /// (so `last_waker` never leads `reg.notified`) and before the final
    /// `SeqCst` trigger check (so if dropping the previous waker triggers
    /// shutdown, this poll observes it immediately).
    #[cold]
    fn reregister_waiter(reg: &mut RegisteredShutdown, cx: &mut Context<'_>) -> bool {
        while reg.notified.as_mut().poll(cx).is_ready() {
            if reg.guard.inner.is_triggered_seqcst() {
                return true;
            }
            reg.notified = Box::pin(Arc::clone(&reg.guard.inner.trigger_notify).notified_owned());
        }
        reg.last_waker.clone_from(cx.waker());
        reg.guard.inner.is_triggered_seqcst()
    }

    /// Release any `Notify` waiter registration once the stream has emitted
    /// its terminal frame or entered its closing state, while keeping any
    /// [`StreamGuard`] alive until the stream is dropped or fully closed.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn release_wait(&mut self) {
        *self = match std::mem::replace(self, Self::None) {
            Self::ArmedUnregistered(guard) | Self::Draining(guard) => Self::Draining(guard),
            Self::ArmedRegistered(reg) => Self::Draining(reg.guard),
            Self::None | Self::AlreadyTriggered => Self::None,
        };
    }

    /// Release any held waiter and [`StreamGuard`] once the connection has
    /// reached its terminal `Closed` phase.
    #[cfg(feature = "ws")]
    pub(crate) fn release_all(&mut self) {
        *self = Self::None;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Poll, Wake};

    use super::*;

    struct CountWaker(AtomicUsize);

    impl Wake for CountWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn count_waker() -> (Arc<CountWaker>, Waker) {
        let counter = Arc::new(CountWaker(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));
        (counter, waker)
    }

    #[test]
    fn trigger_before_first_poll_completes_immediately() {
        let shutdown = Shutdown::new();
        let mut wait = StreamShutdown::from_shutdown(Some(&shutdown));
        shutdown.trigger();
        let (counter, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(wait.poll_triggered(&mut cx));
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn trigger_after_register_wakes_and_transitions_to_done() {
        let shutdown = Shutdown::new();
        let mut wait = StreamShutdown::from_shutdown(Some(&shutdown));
        let (counter, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(!wait.poll_triggered(&mut cx));
        assert!(matches!(wait, StreamShutdown::ArmedRegistered(_)));

        // Polling again with the same waker stays pending on the fast path.
        assert!(!wait.poll_triggered(&mut cx));
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);

        shutdown.trigger();
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);

        assert!(wait.poll_triggered(&mut cx));

        // Re-polling after completion remains fused in `Done`.
        assert!(wait.poll_triggered(&mut cx));
    }

    #[test]
    fn waker_change_reregisters_and_wakes_new_waker() {
        let shutdown = Shutdown::new();
        let mut wait = StreamShutdown::from_shutdown(Some(&shutdown));
        let (c1, w1) = count_waker();
        let (c2, w2) = count_waker();

        assert!(!wait.poll_triggered(&mut Context::from_waker(&w1)));
        assert!(!wait.poll_triggered(&mut Context::from_waker(&w2)));

        shutdown.trigger();
        assert_eq!(c1.0.load(Ordering::SeqCst), 0);
        assert_eq!(c2.0.load(Ordering::SeqCst), 1);

        assert!(wait.poll_triggered(&mut Context::from_waker(&w2)));
    }

    #[test]
    fn spurious_notify_before_trigger_rearms_cleanly() {
        let shutdown = Shutdown::new();
        // Store a spurious permit in `Notify` without transitioning out of `Running`.
        shutdown.inner.trigger_notify.notify_one();

        let mut wait = StreamShutdown::from_shutdown(Some(&shutdown));
        let (counter, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(!wait.poll_triggered(&mut cx));
        assert!(matches!(wait, StreamShutdown::ArmedRegistered(_)));

        // Triggering afterwards must still wake the re-armed waiter.
        shutdown.trigger();
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
        assert!(wait.poll_triggered(&mut cx));
    }

    #[test]
    fn trigger_during_poll_waker_transition_returns_ready() {
        struct TriggerOnDropWaker {
            shutdown: Shutdown,
            wakes: AtomicUsize,
        }

        impl Wake for TriggerOnDropWaker {
            fn wake(self: Arc<Self>) {
                self.wakes.fetch_add(1, Ordering::SeqCst);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.wakes.fetch_add(1, Ordering::SeqCst);
            }
        }

        impl Drop for TriggerOnDropWaker {
            fn drop(&mut self) {
                self.shutdown.trigger();
            }
        }

        let shutdown = Shutdown::new();
        let mut wait = StreamShutdown::from_shutdown(Some(&shutdown));
        {
            // Dropping the last clone of `w1` inside `poll_triggered` on a
            // waker change triggers `shutdown` AFTER the fast-path atomic
            // load, exercising the in-poll race path.
            let w1 = Waker::from(Arc::new(TriggerOnDropWaker {
                shutdown: shutdown.clone(),
                wakes: AtomicUsize::new(0),
            }));
            assert!(!wait.poll_triggered(&mut Context::from_waker(&w1)));
        }
        assert!(!shutdown.is_triggered());

        let (_, w2) = count_waker();
        assert!(wait.poll_triggered(&mut Context::from_waker(&w2)));
        assert!(shutdown.is_triggered());
    }

    #[test]
    fn drop_while_registered_unregisters_cleanly() {
        let shutdown = Shutdown::new();
        let mut wait = StreamShutdown::from_shutdown(Some(&shutdown));
        let (counter, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(!wait.poll_triggered(&mut cx));
        assert!(matches!(wait, StreamShutdown::ArmedRegistered(_)));

        drop(wait);
        shutdown.trigger();
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn drain_transition_table_exhaustive() {
        assert_eq!(
            transition(DrainState::Running { active: 0 }, DrainEvent::Register),
            (DrainState::Running { active: 1 }, DrainEffect::Registered)
        );
        assert_eq!(
            transition(DrainState::Running { active: 1 }, DrainEvent::Release),
            (DrainState::Running { active: 0 }, DrainEffect::None)
        );
        assert_eq!(
            transition(DrainState::Running { active: 0 }, DrainEvent::Release),
            (DrainState::Running { active: 0 }, DrainEffect::None)
        );
        assert_eq!(
            transition(DrainState::Running { active: 0 }, DrainEvent::Trigger),
            (DrainState::Drained, DrainEffect::NotifyTriggeredAndDrained)
        );
        assert_eq!(
            transition(DrainState::Running { active: 2 }, DrainEvent::Trigger),
            (
                DrainState::Draining { active: 2 },
                DrainEffect::NotifyTriggered
            )
        );
        assert_eq!(
            transition(DrainState::Draining { active: 2 }, DrainEvent::Register),
            (DrainState::Draining { active: 2 }, DrainEffect::None)
        );
        assert_eq!(
            transition(DrainState::Draining { active: 2 }, DrainEvent::Trigger),
            (DrainState::Draining { active: 2 }, DrainEffect::None)
        );
        assert_eq!(
            transition(DrainState::Draining { active: 2 }, DrainEvent::Release),
            (DrainState::Draining { active: 1 }, DrainEffect::None)
        );
        assert_eq!(
            transition(DrainState::Draining { active: 1 }, DrainEvent::Release),
            (DrainState::Drained, DrainEffect::NotifyDrained)
        );
        for event in [
            DrainEvent::Register,
            DrainEvent::Release,
            DrainEvent::Trigger,
        ] {
            assert_eq!(
                transition(DrainState::Drained, event),
                (DrainState::Drained, DrainEffect::None)
            );
        }
    }

    #[test]
    fn trigger_and_wait_returns_immediately_with_zero_active_streams() {
        let shutdown = Shutdown::new();
        assert!(!shutdown.is_triggered());
        assert!(!shutdown.is_drained());
        assert_eq!(shutdown.active_streams(), 0);

        let mut fut = std::pin::pin!(shutdown.trigger_and_wait());
        let (counter, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(()));
        assert!(shutdown.is_triggered());
        assert!(shutdown.is_drained());
        assert_eq!(shutdown.active_streams(), 0);
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn wait_drained_before_trigger_wakes_when_triggered_with_zero_streams() {
        let shutdown = Shutdown::new();
        let mut waiter = std::pin::pin!(shutdown.wait_drained());
        let (counter, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);

        assert_eq!(waiter.as_mut().poll(&mut cx), Poll::Pending);
        assert!(!shutdown.is_drained());

        shutdown.trigger();
        assert!(shutdown.is_drained());
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
        assert_eq!(waiter.as_mut().poll(&mut cx), Poll::Ready(()));
    }

    #[test]
    fn duplicate_triggers_and_concurrent_waiters_all_wake() {
        let shutdown = Shutdown::new();
        let s1 = shutdown.register();
        let s2 = shutdown.register();
        assert_eq!(shutdown.active_streams(), 2);

        let mut w_before = std::pin::pin!(shutdown.wait_drained());
        let (c1, wk1) = count_waker();
        assert_eq!(
            w_before.as_mut().poll(&mut Context::from_waker(&wk1)),
            Poll::Pending
        );

        // First trigger moves Running(2) -> Draining(2); waiters stay pending.
        shutdown.trigger();
        assert!(shutdown.is_triggered());
        assert!(!shutdown.is_drained());
        assert_eq!(shutdown.active_streams(), 2);
        assert_eq!(c1.0.load(Ordering::SeqCst), 0);

        // Additional concurrent waiters after trigger + duplicate triggers.
        let mut w_after1 = std::pin::pin!(shutdown.wait_drained());
        let mut w_after2 = std::pin::pin!(shutdown.trigger_and_wait());
        let (c2, wk2) = count_waker();
        let (c3, wk3) = count_waker();
        assert_eq!(
            w_after1.as_mut().poll(&mut Context::from_waker(&wk2)),
            Poll::Pending
        );
        assert_eq!(
            w_after2.as_mut().poll(&mut Context::from_waker(&wk3)),
            Poll::Pending
        );

        shutdown.trigger();
        shutdown.trigger();
        assert_eq!(shutdown.active_streams(), 2);
        assert!(!shutdown.is_drained());

        // Dropping first stream leaves 1 active; waiters still pending.
        drop(s1);
        assert_eq!(shutdown.active_streams(), 1);
        assert!(!shutdown.is_drained());
        assert_eq!(c1.0.load(Ordering::SeqCst), 0);
        assert_eq!(c2.0.load(Ordering::SeqCst), 0);
        assert_eq!(c3.0.load(Ordering::SeqCst), 0);

        // Dropping last stream transitions to Drained and wakes all 3 waiters.
        drop(s2);
        assert_eq!(shutdown.active_streams(), 0);
        assert!(shutdown.is_drained());
        assert_eq!(c1.0.load(Ordering::SeqCst), 1);
        assert_eq!(c2.0.load(Ordering::SeqCst), 1);
        assert_eq!(c3.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            w_before.as_mut().poll(&mut Context::from_waker(&wk1)),
            Poll::Ready(())
        );
        assert_eq!(
            w_after1.as_mut().poll(&mut Context::from_waker(&wk2)),
            Poll::Ready(())
        );
        assert_eq!(
            w_after2.as_mut().poll(&mut Context::from_waker(&wk3)),
            Poll::Ready(())
        );
    }

    #[test]
    fn register_after_trigger_does_not_prevent_drain() {
        let shutdown = Shutdown::new();
        let pre = shutdown.register();
        assert_eq!(shutdown.active_streams(), 1);

        shutdown.trigger();
        assert!(!shutdown.is_drained());

        // Registering while Draining yields AlreadyTriggered and does not bump active_streams.
        let mut during_drain = shutdown.register();
        assert!(matches!(during_drain, StreamShutdown::AlreadyTriggered));
        assert_eq!(shutdown.active_streams(), 1);
        let (_, wk) = count_waker();
        assert!(during_drain.poll_triggered(&mut Context::from_waker(&wk)));

        // Dropping the pre-trigger stream drains even while `during_drain` is still alive.
        drop(pre);
        assert!(shutdown.is_drained());
        assert_eq!(shutdown.active_streams(), 0);

        // Registering while Drained also yields AlreadyTriggered and preserves Drained.
        let after_drain = shutdown.register();
        assert!(matches!(after_drain, StreamShutdown::AlreadyTriggered));
        assert!(shutdown.is_drained());
        assert_eq!(shutdown.active_streams(), 0);

        let mut immediate = std::pin::pin!(shutdown.wait_drained());
        assert_eq!(
            immediate.as_mut().poll(&mut Context::from_waker(&wk)),
            Poll::Ready(())
        );
        drop(during_drain);
        drop(after_drain);
        assert!(shutdown.is_drained());
    }

    #[test]
    fn guard_dropped_during_panic_unwind_decrements_and_wakes_waiters() {
        let shutdown = Shutdown::new();
        let stream = shutdown.register();
        assert_eq!(shutdown.active_streams(), 1);

        let mut waiter = std::pin::pin!(shutdown.trigger_and_wait());
        let (counter, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);
        assert_eq!(waiter.as_mut().poll(&mut cx), Poll::Pending);

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _held = stream;
            panic!("simulated stream task panic");
        }));
        assert!(panicked.is_err());

        assert_eq!(shutdown.active_streams(), 0);
        assert!(shutdown.is_drained());
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
        assert_eq!(waiter.as_mut().poll(&mut cx), Poll::Ready(()));
    }

    #[test]
    fn drain_state_packs_losslessly() {
        for state in [
            DrainState::Running { active: 0 },
            DrainState::Running { active: 1 },
            DrainState::Running {
                active: ACTIVE_MASK,
            },
            DrainState::Draining { active: 1 },
            DrainState::Draining {
                active: ACTIVE_MASK,
            },
            DrainState::Drained,
        ] {
            assert_eq!(DrainState::decode(state.encode()), state);
        }
        // The phase tag never bleeds into the count, nor the count into the tag.
        assert_ne!(
            DrainState::Running {
                active: ACTIVE_MASK
            }
            .encode(),
            DrainState::Draining { active: 0 }.encode()
        );
    }

    #[test]
    #[should_panic(expected = "active stream count overflow")]
    fn register_at_max_active_panics_instead_of_corrupting_the_phase() {
        let _ = transition(
            DrainState::Running {
                active: ACTIVE_MASK,
            },
            DrainEvent::Register,
        );
    }

    #[test]
    fn trigger_and_wait_triggers_even_if_dropped_unpolled() {
        let shutdown = Shutdown::new();
        let stream = shutdown.register();
        drop(shutdown.trigger_and_wait());
        assert!(shutdown.is_triggered());
        assert!(!shutdown.is_drained());
        drop(stream);
        assert!(shutdown.is_drained());
    }

    #[test]
    fn wait_drained_dropped_mid_await_leaves_other_waiters_intact() {
        let shutdown = Shutdown::new();
        let stream = shutdown.register();
        shutdown.trigger();

        let (dropped_counter, dropped_waker) = count_waker();
        let mut dropped = Box::pin(shutdown.wait_drained());
        assert_eq!(
            dropped
                .as_mut()
                .poll(&mut Context::from_waker(&dropped_waker)),
            Poll::Pending
        );
        let (counter, waker) = count_waker();
        let mut kept = std::pin::pin!(shutdown.wait_drained());
        assert_eq!(
            kept.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Pending
        );
        drop(dropped);

        drop(stream);
        assert!(shutdown.is_drained());
        assert_eq!(dropped_counter.0.load(Ordering::SeqCst), 0);
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            kept.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Ready(())
        );
    }

    /// Streams opened and closed on many threads while another triggers:
    /// the count never tears, registrations after the trigger are never
    /// counted, and the tracker ends `Drained` with every waiter woken.
    #[test]
    fn concurrent_register_release_and_trigger_drain_exactly() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 2_000;

        let shutdown = Shutdown::new();
        let (counter, waker) = count_waker();
        let mut waiter = std::pin::pin!(shutdown.wait_drained());
        assert_eq!(
            waiter.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Pending
        );

        let barrier = Arc::new(std::sync::Barrier::new(THREADS + 1));
        let workers: Vec<_> = (0..THREADS)
            .map(|_| {
                let shutdown = shutdown.clone();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    let mut held = Vec::new();
                    for round in 0..ROUNDS {
                        let stream = shutdown.register();
                        let armed = matches!(
                            stream,
                            StreamShutdown::ArmedUnregistered(_)
                                | StreamShutdown::ArmedRegistered(_)
                        );
                        // Once triggered, nothing registers again.
                        assert!(armed || shutdown.is_triggered());
                        if round % 3 == 0 {
                            held.push(stream);
                        }
                    }
                    held
                })
            })
            .collect();
        barrier.wait();
        shutdown.trigger();
        let held: Vec<_> = workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect();

        let armed = held
            .iter()
            .filter(|stream| {
                matches!(
                    stream,
                    StreamShutdown::ArmedUnregistered(_) | StreamShutdown::ArmedRegistered(_)
                )
            })
            .count();
        assert_eq!(shutdown.active_streams(), armed);
        assert_eq!(shutdown.is_drained(), armed == 0);
        drop(held);
        assert_eq!(shutdown.active_streams(), 0);
        assert!(shutdown.is_drained());
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            waiter.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Ready(())
        );
    }

    #[test]
    fn stream_shutdown_lazy_unregistered_and_reregister_lifecycle() {
        let shutdown = Shutdown::new();

        // 1. Trigger while ArmedUnregistered: is_triggered observes immediately
        // without allocating RegisteredShutdown; release_wait keeps guard until drop.
        let mut s1 = StreamShutdown::from_shutdown(Some(&shutdown));
        assert!(matches!(s1, StreamShutdown::ArmedUnregistered(_)));
        assert!(!s1.is_triggered());
        assert_eq!(shutdown.active_streams(), 1);

        // 2. Spurious notify before parking on a second stream re-arms cleanly,
        // transitions to ArmedRegistered, switches wakers in place, and wakes the new waker.
        let mut s2 = StreamShutdown::from_shutdown(Some(&shutdown));
        shutdown.inner.trigger_notify.notify_one();
        let (c1, w1) = count_waker();
        let (c2, w2) = count_waker();
        assert!(!s2.poll_triggered(&mut Context::from_waker(&w1)));
        assert!(matches!(s2, StreamShutdown::ArmedRegistered(_)));
        // Same-waker fast path stays registered without extra wakes.
        assert!(!s2.poll_triggered(&mut Context::from_waker(&w1)));
        // Switching waker re-registers in place.
        assert!(!s2.poll_triggered(&mut Context::from_waker(&w2)));
        assert_eq!(shutdown.active_streams(), 2);

        shutdown.trigger();
        assert!(s1.is_triggered());
        assert!(matches!(s1, StreamShutdown::ArmedUnregistered(_)));
        assert_eq!(c1.0.load(Ordering::SeqCst), 0);
        assert_eq!(c2.0.load(Ordering::SeqCst), 1);
        assert!(s2.poll_triggered(&mut Context::from_waker(&w2)));

        // Releasing wait keeps StreamGuard alive until dropped.
        s1.release_wait();
        s2.release_wait();
        assert!(matches!(s1, StreamShutdown::Draining(_)));
        assert!(matches!(s2, StreamShutdown::Draining(_)));
        assert!(!s1.is_triggered());
        assert!(!s1.poll_triggered(&mut Context::from_waker(&w2)));
        assert_eq!(shutdown.active_streams(), 2);
        assert!(!shutdown.is_drained());

        drop(s1);
        assert_eq!(shutdown.active_streams(), 1);
        assert!(!shutdown.is_drained());

        drop(s2);
        assert_eq!(shutdown.active_streams(), 0);
        assert!(shutdown.is_drained());
    }

    #[test]
    fn wait_drained_waker_switch_while_draining_still_wakes_new_waker() {
        let shutdown = Shutdown::new();
        let stream = shutdown.register();
        shutdown.trigger();
        assert!(!shutdown.is_drained());

        let mut waiter = std::pin::pin!(shutdown.wait_drained());
        let (c1, w1) = count_waker();
        let (c2, w2) = count_waker();

        assert_eq!(
            waiter.as_mut().poll(&mut Context::from_waker(&w1)),
            Poll::Pending
        );
        // Runtime migrates the task to a new waker while parked in Draining.
        assert_eq!(
            waiter.as_mut().poll(&mut Context::from_waker(&w2)),
            Poll::Pending
        );

        drop(stream);
        assert!(shutdown.is_drained());
        assert_eq!(c1.0.load(Ordering::SeqCst), 0);
        assert_eq!(c2.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            waiter.as_mut().poll(&mut Context::from_waker(&w2)),
            Poll::Ready(())
        );
    }

    #[test]
    fn dropping_unpolled_armed_unregistered_guard_while_draining_completes_drain() {
        let shutdown = Shutdown::new();
        let stream = StreamShutdown::from_shutdown(Some(&shutdown));
        assert!(matches!(stream, StreamShutdown::ArmedUnregistered(_)));
        assert_eq!(shutdown.active_streams(), 1);

        let mut waiter = std::pin::pin!(shutdown.trigger_and_wait());
        let (counter, waker) = count_waker();
        assert_eq!(
            waiter.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Pending
        );
        assert!(!shutdown.is_drained());

        // Simulates an aborted WS upgrade dropping its eagerly-registered
        // StreamShutdown without ever polling it.
        drop(stream);
        assert_eq!(shutdown.active_streams(), 0);
        assert!(shutdown.is_drained());
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            waiter.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Ready(())
        );
    }

    #[test]
    fn reregister_waiter_rearms_after_spurious_notify_and_wakes_new_waker() {
        let shutdown = Shutdown::new();
        let mut wait = StreamShutdown::from_shutdown(Some(&shutdown));
        let (c1, w1) = count_waker();
        let (c2, w2) = count_waker();

        assert!(!wait.poll_triggered(&mut Context::from_waker(&w1)));
        assert!(matches!(wait, StreamShutdown::ArmedRegistered(_)));

        // Inject a spurious notify before the waker switch so `reregister_waiter`
        // enters its re-arm loop (`while reg.notified.as_mut().poll(cx).is_ready()`).
        shutdown.inner.trigger_notify.notify_one();
        assert_eq!(c1.0.load(Ordering::SeqCst), 1);

        // Poll with a new waker: must re-arm and stay pending since not triggered.
        assert!(!wait.poll_triggered(&mut Context::from_waker(&w2)));

        // Real trigger afterwards must wake the new waker `w2`, not `w1`.
        shutdown.trigger();
        assert_eq!(c1.0.load(Ordering::SeqCst), 1);
        assert_eq!(c2.0.load(Ordering::SeqCst), 1);
        assert!(wait.poll_triggered(&mut Context::from_waker(&w2)));
    }

    #[test]
    fn release_wait_transitions_every_stream_shutdown_variant_cleanly() {
        let shutdown = Shutdown::new();
        let (_, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);

        // None -> None
        let mut s_none = StreamShutdown::from_shutdown(None);
        s_none.release_wait();
        assert!(matches!(s_none, StreamShutdown::None));
        assert!(!s_none.is_triggered());
        assert!(!s_none.poll_triggered(&mut cx));

        // ArmedUnregistered -> Draining (keeps guard) -> Draining (idempotent)
        let mut s_unreg = StreamShutdown::from_shutdown(Some(&shutdown));
        assert_eq!(shutdown.active_streams(), 1);
        s_unreg.release_wait();
        assert!(matches!(s_unreg, StreamShutdown::Draining(_)));
        s_unreg.release_wait();
        assert!(matches!(s_unreg, StreamShutdown::Draining(_)));
        assert_eq!(shutdown.active_streams(), 1);

        // ArmedRegistered -> Draining (drops waiter, keeps guard)
        let mut s_reg = StreamShutdown::from_shutdown(Some(&shutdown));
        assert!(!s_reg.poll_triggered(&mut cx));
        assert!(matches!(s_reg, StreamShutdown::ArmedRegistered(_)));
        assert_eq!(shutdown.active_streams(), 2);
        s_reg.release_wait();
        assert!(matches!(s_reg, StreamShutdown::Draining(_)));
        assert_eq!(shutdown.active_streams(), 2);

        shutdown.trigger();
        assert!(!shutdown.is_drained());
        // AlreadyTriggered -> None
        let mut s_already = StreamShutdown::from_shutdown(Some(&shutdown));
        assert!(matches!(s_already, StreamShutdown::AlreadyTriggered));
        assert!(s_already.is_triggered());
        s_already.release_wait();
        assert!(matches!(s_already, StreamShutdown::None));
        assert!(!s_already.is_triggered());
        assert_eq!(shutdown.active_streams(), 2);

        drop(s_unreg);
        assert_eq!(shutdown.active_streams(), 1);
        assert!(!shutdown.is_drained());
        drop(s_reg);
        assert_eq!(shutdown.active_streams(), 0);
        assert!(shutdown.is_drained());
    }
}
