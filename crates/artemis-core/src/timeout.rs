//! Runtime-agnostic request timeout, deadline, and cooperative cancellation
//! primitives.
//!
//! `artemis-core` and `artemis-server` depend on no async runtime. To abort
//! both asynchronous and synchronous work as promptly as possible when a
//! request's timeout expires, this module combines three mechanisms:
//!
//! 1. **Preemptive async abort ([`TimeoutFuture`] + [`Timer`]).** Once an
//!    execution suspends (`Poll::Pending`), a timer wakes the polling task when
//!    the deadline expires and drops the in-flight execution future — dropping
//!    every pending resolver future, entity batch, dataloader batch, incremental
//!    unit, and running `on_execute_cancelled` / `on_request_cancelled` hooks.
//!    Transports such as `artemis-axum` supply a runtime-native [`Timer`]
//!    (e.g. `TokioTimer`); when none is supplied, a lazily-started built-in
//!    `std` timer thread backs the sleep so timeouts work on any executor.
//! 2. **Cooperative executor checks ([`Cancellation`]).** Between synchronous
//!    execution boundaries (parse, validate, resolvers, serial mutation fields,
//!    list items, and dataloader dispatch waves), the executor checks whether
//!    the deadline has elapsed and stops starting new work immediately.
//! 3. **Downstream propagation ([`Cancellation::remaining`],
//!    [`Cancellation::is_cancelled`], [`Cancellation::cancelled`]).** Resolvers
//!    can inspect the remaining time to pass deadlines to downstream SQL, HTTP,
//!    or gRPC calls, or observe cancellation inside spawned or blocking tasks.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::error::{GraphQLError, codes};
use crate::executor::ExecutionResponse;
use crate::incremental::IncrementalParts;
use crate::map::OrderedMap;
use crate::resolver::BoxFuture;
use crate::value::Value;

/// Default GraphQL error message for a timed-out request.
pub const REQUEST_TIMEOUT_MESSAGE: &str = "Request timed out.";

/// Build the standard GraphQL error for a timed-out request.
pub fn request_timeout_error() -> GraphQLError {
    GraphQLError::new(REQUEST_TIMEOUT_MESSAGE)
        .with_extension("code", Value::from(codes::REQUEST_TIMEOUT))
}

/// Build the standard error-only [`ExecutionResponse`] for a timed-out request.
pub fn request_timeout_response() -> ExecutionResponse {
    ExecutionResponse::from_errors(vec![request_timeout_error()])
}

/// Build the terminal incremental payload (`hasNext: false`) emitted when an
/// incremental `@defer` / `@stream` response times out after its initial
/// payload was already sent.
pub(crate) fn incremental_timeout_response() -> ExecutionResponse {
    ExecutionResponse {
        data: None,
        errors: vec![request_timeout_error()],
        extensions: OrderedMap::new(),
        incremental: Some(Box::new(IncrementalParts {
            pending: Vec::new(),
            incremental: Vec::new(),
            completed: Vec::new(),
            has_next: false,
        })),
        headers: crate::ResponseHeaders::new(),
    }
}

/// Return `true` if `response` is a timeout response (`data` is absent and an
/// error carries `extensions.code == codes::REQUEST_TIMEOUT`).
pub fn is_timeout_response(response: &ExecutionResponse) -> bool {
    response.data.is_none()
        && response.errors.iter().any(|e| {
            e.extensions
                .get("code")
                .and_then(Value::as_str)
                .is_some_and(|code| code == codes::REQUEST_TIMEOUT)
        })
}

// ---------------------------------------------------------------------------
// Timer trait and built-in lazy `std` timer
// ---------------------------------------------------------------------------

/// Runtime-agnostic timer source for request timeouts.
///
/// Transports running on an async runtime (such as `artemis-axum` on tokio)
/// implement this trait over the runtime's native timer wheel. When no custom
/// timer is configured, Artemis falls back to a lazily-started `std` timer
/// thread that works with any executor.
pub trait Timer: Send + Sync {
    /// Return a future that resolves after `duration` has elapsed.
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()>;

    /// Convert into a shared trait object without double-wrapping an existing
    /// [`Arc`].
    #[doc(hidden)]
    #[inline]
    fn into_shared(self) -> Arc<dyn Timer>
    where
        Self: Sized + 'static,
    {
        Arc::new(self)
    }
}

impl<T: Timer> Timer for Arc<T> {
    #[inline]
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        (**self).sleep(duration)
    }

    #[inline]
    fn into_shared(self) -> Arc<dyn Timer>
    where
        Self: Sized + 'static,
    {
        self
    }
}

impl Timer for Arc<dyn Timer> {
    #[inline]
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        (**self).sleep(duration)
    }

    #[inline]
    fn into_shared(self) -> Arc<dyn Timer>
    where
        Self: Sized + 'static,
    {
        self
    }
}

/// Create a sleep future using `timer` if provided, or the built-in lazy `std`
/// timer otherwise.
pub fn sleep(timer: Option<&Arc<dyn Timer>>, duration: Duration) -> BoxFuture<'static, ()> {
    if duration.is_zero() {
        return Box::pin(std::future::ready(()));
    }
    if let Some(timer) = timer {
        timer.sleep(duration)
    } else {
        Box::pin(StdSleep::new(Instant::now() + duration))
    }
}

struct StdTimerSlot {
    fired: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

struct StdTimerState {
    entries: Mutex<BTreeMap<(Instant, u64), Arc<StdTimerSlot>>>,
    condvar: Condvar,
}

static STD_TIMER: OnceLock<Arc<StdTimerState>> = OnceLock::new();
static NEXT_TIMER_ID: AtomicU64 = AtomicU64::new(1);

fn std_timer() -> &'static Arc<StdTimerState> {
    STD_TIMER.get_or_init(|| {
        let state = Arc::new(StdTimerState {
            entries: Mutex::new(BTreeMap::new()),
            condvar: Condvar::new(),
        });
        let worker = Arc::clone(&state);
        // Spawn one shared daemon-like background thread; it sleeps on the
        // condvar when no async timed requests are in flight.
        let _ = std::thread::Builder::new()
            .name("artemis-timer".to_owned())
            .spawn(move || std_timer_loop(&worker));
        state
    })
}

fn std_timer_loop(state: &StdTimerState) {
    let mut expired = Vec::new();
    loop {
        {
            let mut entries = state
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            loop {
                let Some((&(deadline, _), _)) = entries.first_key_value() else {
                    entries = state
                        .condvar
                        .wait(entries)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    continue;
                };
                let now = Instant::now();
                if deadline <= now {
                    while let Some((&(d, _), _)) = entries.first_key_value() {
                        if d <= now {
                            if let Some((_, slot)) = entries.pop_first() {
                                expired.push(slot);
                            }
                        } else {
                            break;
                        }
                    }
                    break;
                }
                let wait = deadline.saturating_duration_since(now);
                let (guard, _) = state
                    .condvar
                    .wait_timeout(entries, wait)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                entries = guard;
            }
        }
        // Wake outside the map lock so lock ordering is strictly one-way
        // and user wakers never run under the timer mutex.
        for slot in expired.drain(..) {
            slot.fired.store(true, Ordering::Release);
            let waker = slot
                .waker
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

struct StdSleep {
    id: u64,
    deadline: Instant,
    slot: Arc<StdTimerSlot>,
    registered: bool,
}

impl StdSleep {
    fn new(deadline: Instant) -> Self {
        Self {
            id: NEXT_TIMER_ID.fetch_add(1, Ordering::Relaxed),
            deadline,
            slot: Arc::new(StdTimerSlot {
                fired: AtomicBool::new(false),
                waker: Mutex::new(None),
            }),
            registered: false,
        }
    }
}

impl Future for StdSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.slot.fired.load(Ordering::Acquire) || Instant::now() >= self.deadline {
            self.slot.fired.store(true, Ordering::Release);
            return Poll::Ready(());
        }
        {
            let mut guard = self
                .slot
                .waker
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.as_mut() {
                Some(existing) => existing.clone_from(cx.waker()),
                None => *guard = Some(cx.waker().clone()),
            }
        }
        if !self.registered {
            let state = std_timer();
            let mut entries = state
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let earlier = entries
                .first_key_value()
                .is_none_or(|(&(first, _), _)| self.deadline < first);
            entries.insert((self.deadline, self.id), Arc::clone(&self.slot));
            self.registered = true;
            if earlier {
                state.condvar.notify_one();
            }
        }
        // Recheck after registering waker so a race with the timer thread
        // cannot miss a wakeup.
        if self.slot.fired.load(Ordering::Acquire) || Instant::now() >= self.deadline {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl Drop for StdSleep {
    fn drop(&mut self) {
        if self.registered
            && !self.slot.fired.load(Ordering::Acquire)
            && let Some(state) = STD_TIMER.get()
        {
            let mut entries = state
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            entries.remove(&(self.deadline, self.id));
        }
        let mut guard = self
            .slot
            .waker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = None;
    }
}

// ---------------------------------------------------------------------------
// Cooperative Cancellation & Deadline handle
// ---------------------------------------------------------------------------

struct CancelInner {
    cancelled: AtomicBool,
    deadline: Option<Instant>,
    waiters: Mutex<Vec<Waker>>,
}

impl CancelInner {
    fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::AcqRel) {
            let waiters = {
                let mut guard = self
                    .waiters
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                std::mem::take(&mut *guard)
            };
            for waker in waiters {
                waker.wake();
            }
        }
    }

    #[inline]
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire) || self.deadline.is_some_and(|d| Instant::now() >= d)
    }

    #[inline]
    fn remaining(&self) -> Option<Duration> {
        let deadline = self.deadline?;
        if self.cancelled.load(Ordering::Acquire) {
            return Some(Duration::ZERO);
        }
        Some(deadline.saturating_duration_since(Instant::now()))
    }
}

/// Cooperative cancellation and deadline handle for an in-flight GraphQL
/// request.
///
/// Cheap to clone (`Arc`) and safe to move into async tasks or
/// `spawn_blocking` closures. Resolvers can inspect it via
/// `ResolveContext::cancellation`, `Ctx::cancellation`, or
/// `EntityCtx::cancellation`.
///
/// Cancellation is signalled when the request's timeout expires or when the
/// execution future / [`ResponseStream`](crate::ResponseStream) is dropped
/// (for example, because the client disconnected).
#[derive(Clone)]
pub struct Cancellation {
    inner: Arc<CancelInner>,
}

impl fmt::Debug for Cancellation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cancellation")
            .field("cancelled", &self.is_cancelled())
            .field("deadline", &self.inner.deadline)
            .finish()
    }
}

impl Cancellation {
    /// Return `true` if this request has been cancelled or its deadline has
    /// elapsed.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.inner.is_cancelled()
    }

    /// The request's deadline, if a timeout was configured.
    #[inline]
    pub fn deadline(&self) -> Option<Instant> {
        self.inner.deadline
    }

    /// Remaining time until the request's deadline (`Some(Duration::ZERO)` once
    /// cancelled or expired, `None` if no timeout is set).
    ///
    /// Useful for propagating a bounded timeout to downstream SQL queries,
    /// HTTP requests, or gRPC calls.
    #[inline]
    pub fn remaining(&self) -> Option<Duration> {
        self.inner.remaining()
    }

    /// Return a future that completes once this request is cancelled (either
    /// because the timeout expired or because the request future was dropped).
    pub fn cancelled(&self) -> CancelledFuture {
        CancelledFuture {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Explicitly mark this cancellation handle cancelled (used internally
    /// when a cooperative check aborts execution before returning).
    #[inline]
    pub(crate) fn trigger(&self) {
        self.inner.cancel();
    }
}

/// Future returned by [`Cancellation::cancelled`], resolving once the request
/// is cancelled or timed out.
pub struct CancelledFuture {
    inner: Arc<CancelInner>,
}

impl fmt::Debug for CancelledFuture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancelledFuture")
            .field("cancelled", &self.inner.is_cancelled())
            .finish()
    }
}

impl Future for CancelledFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.inner.is_cancelled() {
            return Poll::Ready(());
        }
        {
            let mut guard = self
                .inner
                .waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // Recheck under the lock so `cancel()` cannot drain waiters
            // between the atomic load and the push.
            if self.inner.cancelled.load(Ordering::Acquire) {
                return Poll::Ready(());
            }
            if !guard.iter().any(|w| w.will_wake(cx.waker())) {
                guard.push(cx.waker().clone());
            }
        }
        if self.inner.is_cancelled() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// RAII guard that triggers [`Cancellation`] on drop unless disarmed on normal
/// completion.
pub(crate) struct CancelGuard {
    inner: Arc<CancelInner>,
    armed: bool,
}

impl CancelGuard {
    pub(crate) fn new(deadline: Option<Instant>) -> (Self, Cancellation) {
        let inner = Arc::new(CancelInner {
            cancelled: AtomicBool::new(false),
            deadline,
            waiters: Mutex::new(Vec::new()),
        });
        let handle = Cancellation {
            inner: Arc::clone(&inner),
        };
        (Self { inner, armed: true }, handle)
    }

    #[inline]
    pub(crate) fn is_cancelled(&self) -> bool {
        self.inner.is_cancelled()
    }

    #[inline]
    pub(crate) fn cancel(&mut self) {
        self.armed = false;
        self.inner.cancel();
    }

    #[inline]
    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CancelGuard {
    fn drop(&mut self) {
        if self.armed {
            self.inner.cancel();
        }
    }
}

// ---------------------------------------------------------------------------
// Timeout budget resolution & TimeoutFuture combinator
// ---------------------------------------------------------------------------

/// Resolved timeout budget for one request: both the wall-clock `deadline` and
/// the initial `duration` (used when arming a runtime [`Timer`] so virtual
/// clocks such as `tokio::time::pause` advance accurately).
#[derive(Debug, Clone, Copy)]
pub struct TimeoutBudget {
    /// Absolute wall-clock deadline.
    pub deadline: Instant,
    /// Duration remaining when this budget was resolved.
    pub duration: Duration,
}

impl TimeoutBudget {
    /// Return `true` if this budget has already expired.
    #[inline]
    pub fn is_expired(self) -> bool {
        self.duration.is_zero() || Instant::now() >= self.deadline
    }

    /// Remaining duration from `now` until `self.deadline`.
    #[inline]
    pub fn remaining(self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }
}

/// Combine an optional explicit `deadline` and an optional `timeout` duration.
///
/// When both are present, the stricter (earlier) deadline wins.
#[inline]
pub fn resolve_timeout(
    deadline: Option<Instant>,
    timeout: Option<Duration>,
) -> Option<TimeoutBudget> {
    if deadline.is_none() && timeout.is_none() {
        return None;
    }
    resolve_timeout_slow(deadline, timeout)
}

#[cold]
#[inline(never)]
fn resolve_timeout_slow(
    deadline: Option<Instant>,
    timeout: Option<Duration>,
) -> Option<TimeoutBudget> {
    let now = Instant::now();
    match (deadline, timeout) {
        (Some(d), Some(t)) => {
            let from_timeout = now.checked_add(t).unwrap_or(d);
            let effective = d.min(from_timeout);
            let duration = if effective == from_timeout {
                t
            } else {
                effective.saturating_duration_since(now)
            };
            Some(TimeoutBudget {
                deadline: effective,
                duration,
            })
        }
        (Some(d), None) => Some(TimeoutBudget {
            deadline: d,
            duration: d.saturating_duration_since(now),
        }),
        (None, Some(t)) => {
            let d = now.checked_add(t)?;
            Some(TimeoutBudget {
                deadline: d,
                duration: t,
            })
        }
        (None, None) => None,
    }
}

/// Sentinel error returned by [`TimeoutFuture`] when the deadline expires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimedOut;

impl fmt::Display for TimedOut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REQUEST_TIMEOUT_MESSAGE)
    }
}

impl std::error::Error for TimedOut {}

/// Future combinator racing an inner future against a [`TimeoutBudget`].
///
/// The sleep timer is created **lazily** on the first `Poll::Pending` of the
/// inner future, so requests that complete synchronously pay zero timer
/// overhead. When the deadline expires, `inner` is dropped immediately and
/// any attached [`Cancellation`] handle is triggered.
pub struct TimeoutFuture<F> {
    state: TimeoutState<F>,
}

enum TimeoutState<F> {
    Running {
        inner: Pin<Box<F>>,
        sleep: Option<BoxFuture<'static, ()>>,
        budget: TimeoutBudget,
        timer: Option<Arc<dyn Timer>>,
        cancel: Option<CancelGuard>,
    },
    Done,
}

impl<F> Unpin for TimeoutFuture<F> {}

impl<F: Future> TimeoutFuture<F> {
    /// Wrap `inner` with `budget` and an optional `timer` (without an
    /// accompanying [`Cancellation`] handle, e.g. for transport-level body
    /// reads or context hooks).
    pub fn new(inner: F, budget: TimeoutBudget, timer: Option<Arc<dyn Timer>>) -> Self {
        Self {
            state: TimeoutState::Running {
                inner: Box::pin(inner),
                sleep: None,
                budget,
                timer,
                cancel: None,
            },
        }
    }

    pub(crate) fn with_cancel_guard(
        inner: F,
        budget: TimeoutBudget,
        timer: Option<Arc<dyn Timer>>,
        cancel: CancelGuard,
    ) -> Self {
        Self {
            state: TimeoutState::Running {
                inner: Box::pin(inner),
                sleep: None,
                budget,
                timer,
                cancel: Some(cancel),
            },
        }
    }

    fn abort(&mut self) -> Poll<Result<F::Output, TimedOut>> {
        // Trigger cancellation before dropping `inner` so any spawned tasks or
        // Drop impls inside `inner` immediately observe `is_cancelled() == true`.
        if let TimeoutState::Running {
            cancel: Some(guard),
            ..
        } = &mut self.state
        {
            guard.cancel();
        }
        self.state = TimeoutState::Done;
        Poll::Ready(Err(TimedOut))
    }
}

impl<F: Future> Future for TimeoutFuture<F> {
    type Output = Result<F::Output, TimedOut>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let poll_res = match &mut this.state {
            TimeoutState::Done => panic!("TimeoutFuture polled after completion"),
            TimeoutState::Running {
                inner,
                sleep: sleep_slot,
                budget,
                timer,
                cancel,
            } => {
                if budget.is_expired() {
                    return this.abort();
                }
                if let Some(sleep_fut) = sleep_slot.as_mut()
                    && sleep_fut.as_mut().poll(cx).is_ready()
                {
                    return this.abort();
                }
                match inner.as_mut().poll(cx) {
                    Poll::Ready(output) => {
                        if let Some(guard) = cancel.as_mut() {
                            if guard.is_cancelled() {
                                guard.cancel();
                            } else {
                                guard.disarm();
                            }
                        }
                        Poll::Ready(Ok(output))
                    }
                    Poll::Pending => {
                        if budget.is_expired() {
                            return this.abort();
                        }
                        if sleep_slot.is_none() {
                            // Use the original duration when a custom timer is
                            // installed and negligible real time elapsed (keeps
                            // `tokio::time::pause()` deterministic), otherwise
                            // use the remaining wall-clock duration.
                            let rem = if timer.is_some() {
                                budget.remaining().min(budget.duration)
                            } else {
                                budget.remaining()
                            };
                            let mut sleep_fut = sleep(timer.as_ref(), rem);
                            if sleep_fut.as_mut().poll(cx).is_ready() {
                                return this.abort();
                            }
                            *sleep_slot = Some(sleep_fut);
                        }
                        return Poll::Pending;
                    }
                }
            }
        };
        this.state = TimeoutState::Done;
        poll_res
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_timeout_picks_stricter_deadline() {
        let now = Instant::now();
        let soon = now + Duration::from_secs(2);
        let later = now + Duration::from_secs(20);

        let b1 = resolve_timeout(Some(soon), Some(Duration::from_secs(10))).unwrap();
        assert!(b1.deadline <= soon + Duration::from_millis(5));
        assert!(b1.duration <= Duration::from_secs(2));

        let b2 = resolve_timeout(Some(later), Some(Duration::from_secs(1))).unwrap();
        assert!(b2.deadline < later);
        assert_eq!(b2.duration, Duration::from_secs(1));

        assert!(resolve_timeout(None, None).is_none());
    }

    #[test]
    fn timeout_response_helpers() {
        let resp = request_timeout_response();
        assert!(resp.data.is_none());
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(resp.errors[0].message, REQUEST_TIMEOUT_MESSAGE);
        assert_eq!(
            resp.errors[0].extensions.get("code"),
            Some(&Value::String(codes::REQUEST_TIMEOUT.to_owned()))
        );
        assert!(is_timeout_response(&resp));
        assert!(!is_timeout_response(&ExecutionResponse::new(
            Some(Value::Null),
            vec![request_timeout_error()]
        )));
    }

    #[tokio::test]
    async fn std_timer_wakes_and_drops_inner_future() {
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = DropFlag(Arc::clone(&dropped));
        let budget = resolve_timeout(None, Some(Duration::from_millis(25))).unwrap();
        let (guard, cancel) = CancelGuard::new(Some(budget.deadline));
        let cancelled_fut = cancel.cancelled();
        let res = TimeoutFuture::with_cancel_guard(
            async move {
                let _flag = flag;
                std::future::pending::<i32>().await
            },
            budget,
            None,
            guard,
        )
        .await;
        assert_eq!(res, Err(TimedOut));
        assert!(dropped.load(Ordering::SeqCst));
        assert!(cancel.is_cancelled());
        assert_eq!(cancel.remaining(), Some(Duration::ZERO));
        // `cancelled()` resolves immediately once triggered.
        cancelled_fut.await;
    }

    #[tokio::test]
    async fn timeout_future_zero_duration_never_polls_inner() {
        let polled = Arc::new(AtomicBool::new(false));
        let p = Arc::clone(&polled);
        let budget = resolve_timeout(None, Some(Duration::ZERO)).unwrap();
        let res = TimeoutFuture::new(
            async move {
                p.store(true, Ordering::SeqCst);
                42
            },
            budget,
            None,
        )
        .await;
        assert_eq!(res, Err(TimedOut));
        assert!(!polled.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn timeout_future_fast_sync_completes_without_arming_timer() {
        let budget = resolve_timeout(None, Some(Duration::from_secs(10))).unwrap();
        let (guard, cancel) = CancelGuard::new(Some(budget.deadline));
        let res =
            TimeoutFuture::with_cancel_guard(std::future::ready(7), budget, None, guard).await;
        assert_eq!(res, Ok(7));
        assert!(!cancel.is_cancelled());
    }

    #[tokio::test]
    async fn dropping_timeout_future_triggers_cancellation() {
        let budget = resolve_timeout(None, Some(Duration::from_secs(30))).unwrap();
        let (guard, cancel) = CancelGuard::new(Some(budget.deadline));
        let fut =
            TimeoutFuture::with_cancel_guard(std::future::pending::<()>(), budget, None, guard);
        let waiter = tokio::spawn({
            let cancel = cancel.clone();
            async move {
                cancel.cancelled().await;
            }
        });
        tokio::task::yield_now().await;
        assert!(!cancel.is_cancelled());
        drop(fut);
        assert!(cancel.is_cancelled());
        waiter.await.unwrap();
    }
}
