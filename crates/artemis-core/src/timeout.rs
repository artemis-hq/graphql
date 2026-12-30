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
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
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
/// thread that works with any executor. If the OS refuses to start that thread,
/// polling the sleep panics instead of waiting for a wakeup that cannot come.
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

/// Whether the built-in timer's worker thread exists.
///
/// The phase shares [`StdTimer::inner`]'s lock with the entries it serves, so
/// an entry can only be inserted while a live worker is there to pop it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum WorkerPhase {
    /// Never started, or every attempt to start it failed so far.
    Stopped,
    /// The thread runs [`StdTimer::run`], which never returns or unwinds.
    Running,
}

/// Events driving [`worker_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum WorkerEvent {
    /// A [`StdSleep`] wants to register its entry.
    Arm,
    /// The worker thread was spawned.
    SpawnOk,
    /// The OS refused to spawn the worker thread.
    SpawnErr,
}

/// Side effect prescribed by [`worker_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum WorkerAction {
    /// Spawn the worker thread and feed the result back as an event.
    Spawn,
    /// Insert the entry; the worker will wake it.
    Insert,
    /// Insert nothing and report the failure. The next `Arm` spawns again.
    Fail,
}

/// Pure transition table for the timer worker (6 `(WorkerPhase, WorkerEvent)` pairs).
///
/// Mirrors `WorkerTransition(p, ev)` in `spec/TimerWorker.tla`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn worker_transition(
    phase: WorkerPhase,
    event: WorkerEvent,
) -> (WorkerPhase, WorkerAction) {
    match phase {
        WorkerPhase::Stopped => match event {
            WorkerEvent::Arm => (WorkerPhase::Stopped, WorkerAction::Spawn),
            WorkerEvent::SpawnOk => (WorkerPhase::Running, WorkerAction::Insert),
            WorkerEvent::SpawnErr => (WorkerPhase::Stopped, WorkerAction::Fail),
        },
        WorkerPhase::Running => match event {
            WorkerEvent::Arm | WorkerEvent::SpawnOk | WorkerEvent::SpawnErr => {
                (WorkerPhase::Running, WorkerAction::Insert)
            }
        },
    }
}

struct StdTimerSlot {
    fired: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl StdTimerSlot {
    /// Mark the slot fired and wake its task, containing any panic.
    ///
    /// Wakers are user code. The one worker thread serves every built-in timer
    /// in the process, so a panicking waker must not unwind it.
    fn fire(self: Arc<Self>) {
        self.fired.store(true, Ordering::Release);
        let woken = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let waker = self
                .waker
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(waker) = waker {
                waker.wake();
            }
        }));
        if let Err(payload) = woken {
            // The panic hook has reported it. Leak the payload: its `Drop` is
            // user code too and could panic again.
            std::mem::forget(payload);
        }
    }
}

struct StdTimerInner {
    worker: WorkerPhase,
    entries: BTreeMap<(Instant, u64), Arc<StdTimerSlot>>,
    #[cfg(test)]
    shutdown: bool,
    #[cfg(test)]
    worker_handle: Option<std::thread::JoinHandle<()>>,
}

/// Outcome of [`StdTimer::arm`].
enum Armed {
    /// The entry is registered and a live worker will fire it.
    Inserted,
    /// The deadline passed before the entry was registered.
    Expired,
}

#[cfg(not(test))]
type SpawnFn = fn(&'static StdTimer) -> std::io::Result<()>;
#[cfg(test)]
type SpawnFn = fn(&'static StdTimer) -> std::io::Result<std::thread::JoinHandle<()>>;

/// The built-in timer: a deadline queue and the worker thread that serves it.
struct StdTimer {
    inner: Mutex<StdTimerInner>,
    condvar: Condvar,
    /// Starts a thread running [`StdTimer::run`]; replaced in tests.
    spawn: SpawnFn,
}

static STD_TIMER: StdTimer = StdTimer::new(StdTimer::spawn_thread);
static NEXT_TIMER_ID: AtomicU64 = AtomicU64::new(1);

impl StdTimer {
    const fn new(spawn: SpawnFn) -> Self {
        Self {
            inner: Mutex::new(StdTimerInner {
                worker: WorkerPhase::Stopped,
                entries: BTreeMap::new(),
                #[cfg(test)]
                shutdown: false,
                #[cfg(test)]
                worker_handle: None,
            }),
            condvar: Condvar::new(),
            spawn,
        }
    }

    /// Spawn one shared daemon-like background thread; it sleeps on the
    /// condvar when no async timed requests are in flight.
    #[cfg(not(test))]
    fn spawn_thread(&'static self) -> std::io::Result<()> {
        std::thread::Builder::new()
            .name("artemis-timer".to_owned())
            .spawn(move || self.run())
            .map(drop)
    }

    /// Spawn one background thread, returning its handle so test timers can
    /// shut down and join without leaking threads.
    #[cfg(test)]
    fn spawn_thread(&'static self) -> std::io::Result<std::thread::JoinHandle<()>> {
        std::thread::Builder::new()
            .name("artemis-timer".to_owned())
            .spawn(move || self.run())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, StdTimerInner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Register `slot` to fire at `key.0`, starting the worker if needed.
    ///
    /// Checking the worker, spawning it and inserting the entry happen in one
    /// critical section. A failed spawn is retried once, then returned without
    /// inserting anything; the next call tries again.
    fn arm(&'static self, key: (Instant, u64), slot: &Arc<StdTimerSlot>) -> std::io::Result<Armed> {
        let mut inner = self.lock();
        if Instant::now() >= key.0 {
            return Ok(Armed::Expired);
        }
        let (_, action) = worker_transition(inner.worker, WorkerEvent::Arm);
        match action {
            WorkerAction::Insert => {}
            WorkerAction::Spawn => {
                let spawned = (self.spawn)(self).or_else(|_| (self.spawn)(self));
                let event = if spawned.is_ok() {
                    WorkerEvent::SpawnOk
                } else {
                    WorkerEvent::SpawnErr
                };
                (inner.worker, _) = worker_transition(inner.worker, event);
                #[cfg(not(test))]
                spawned?;
                #[cfg(test)]
                {
                    inner.worker_handle = Some(spawned?);
                }
            }
            WorkerAction::Fail => unreachable!("only SpawnErr fails"),
        }
        let earlier = inner
            .entries
            .first_key_value()
            .is_none_or(|(&(first, _), _)| key.0 < first);
        inner.entries.insert(key, Arc::clone(slot));
        if earlier {
            self.condvar.notify_one();
        }
        Ok(Armed::Inserted)
    }

    fn remove(&self, key: (Instant, u64)) {
        self.lock().entries.remove(&key);
    }

    /// Move all queued entries' deadlines to `Instant::now()` and wake the
    /// worker thread immediately, keeping relative `id` ordering intact.
    #[cfg(test)]
    fn expire_entries_now(&self) {
        let mut inner = self.lock();
        let now = Instant::now();
        let old = std::mem::take(&mut inner.entries);
        for ((_, id), slot) in old {
            inner.entries.insert((now, id), slot);
        }
        self.condvar.notify_one();
    }

    /// Signal the worker thread to exit and join it so tests never leak threads.
    #[cfg(test)]
    fn shutdown(&self) {
        let handle = {
            let mut inner = self.lock();
            inner.shutdown = true;
            self.condvar.notify_one();
            inner.worker_handle.take()
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }

    /// The worker loop. Only [`StdTimerSlot::fire`] runs user code, and it
    /// contains panics, so `WorkerPhase::Running` stays true once set.
    #[cfg(not(test))]
    fn run(&self) -> ! {
        let mut expired = Vec::new();
        loop {
            self.wait_for_expired(&mut expired);
            // Wake outside the lock so lock ordering is strictly one-way
            // and user wakers never run under the timer mutex.
            for slot in expired.drain(..) {
                slot.fire();
            }
        }
    }

    #[cfg(test)]
    fn run(&self) {
        let mut expired = Vec::new();
        while self.wait_for_expired(&mut expired) {
            // Wake outside the lock so lock ordering is strictly one-way
            // and user wakers never run under the timer mutex.
            for slot in expired.drain(..) {
                slot.fire();
            }
        }
    }

    /// Block until at least one entry expires (returning `true`) or test
    /// shutdown is requested (returning `false`).
    fn wait_for_expired(&self, expired: &mut Vec<Arc<StdTimerSlot>>) -> bool {
        let mut inner = self.lock();
        loop {
            #[cfg(test)]
            if inner.shutdown {
                return false;
            }
            let Some((&(deadline, _), _)) = inner.entries.first_key_value() else {
                inner = self
                    .condvar
                    .wait(inner)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                continue;
            };
            let now = Instant::now();
            if deadline <= now {
                while let Some((&(d, _), _)) = inner.entries.first_key_value() {
                    if d <= now {
                        if let Some((_, slot)) = inner.entries.pop_first() {
                            expired.push(slot);
                        }
                    } else {
                        break;
                    }
                }
                return true;
            }
            let wait = deadline.saturating_duration_since(now);
            let (guard, _) = self
                .condvar
                .wait_timeout(inner, wait)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            inner = guard;
        }
    }
}

/// Explicit lifecycle phase of [`StdSleep`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum SleepPhase {
    /// Created, not yet inserted into the timer's `entries`.
    Unregistered,
    /// Inserted into the timer's `entries` and waiting for its deadline.
    Armed,
    /// Completed or dropped; owns no timer entry and no stored waker.
    Done,
}

/// Events driving [`sleep_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum SleepEvent {
    /// Polled before `deadline` while the timer thread has not fired the slot.
    PollPending,
    /// Polled at or after `deadline` while `slot.fired` is still `false`.
    PollExpired,
    /// Polled after the timer thread popped the entry and set `slot.fired`.
    PollFired,
    /// The sleep future is being dropped.
    Drop,
}

/// Side effect prescribed by [`sleep_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum SleepAction {
    /// Store waker, insert into the timer's `entries`, and return `Poll::Pending`.
    RegisterAndPend,
    /// Update stored waker and return `Poll::Pending`.
    UpdateWakerAndPend,
    /// Clear stored waker (if armed) and return `Poll::Ready(())` without touching `entries`.
    CompleteNoRemove,
    /// Remove from the timer's `entries`, clear stored waker, and return `Poll::Ready(())`.
    RemoveAndComplete,
    /// Remove from the timer's `entries` (if `!slot.fired`) and clear stored waker on drop.
    RemoveOnDrop,
    /// No state or timer cleanup needed.
    Noop,
}

/// Pure transition table for [`StdSleep`] (12 `(SleepPhase, SleepEvent)` pairs).
///
/// Mirrors `SleepTransition(p, ev)` in `spec/Timeout.tla`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn sleep_transition(
    phase: SleepPhase,
    event: SleepEvent,
) -> (SleepPhase, SleepAction) {
    use SleepAction as A;
    use SleepEvent as E;
    use SleepPhase as P;
    match phase {
        P::Unregistered => match event {
            E::PollPending => (P::Armed, A::RegisterAndPend),
            E::PollExpired | E::PollFired => (P::Done, A::CompleteNoRemove),
            E::Drop => (P::Done, A::Noop),
        },
        P::Armed => match event {
            E::PollPending => (P::Armed, A::UpdateWakerAndPend),
            E::PollExpired => (P::Done, A::RemoveAndComplete),
            E::PollFired => (P::Done, A::CompleteNoRemove),
            E::Drop => (P::Done, A::RemoveOnDrop),
        },
        P::Done => match event {
            E::PollPending | E::PollExpired | E::PollFired => (P::Done, A::CompleteNoRemove),
            E::Drop => (P::Done, A::Noop),
        },
    }
}

struct StdSleep {
    timer: &'static StdTimer,
    id: u64,
    deadline: Instant,
    slot: Arc<StdTimerSlot>,
    phase: SleepPhase,
}

impl StdSleep {
    fn new(deadline: Instant) -> Self {
        Self::on(&STD_TIMER, deadline)
    }

    fn on(timer: &'static StdTimer, deadline: Instant) -> Self {
        Self {
            timer,
            id: NEXT_TIMER_ID.fetch_add(1, Ordering::Relaxed),
            deadline,
            slot: Arc::new(StdTimerSlot {
                fired: AtomicBool::new(false),
                waker: Mutex::new(None),
            }),
            phase: SleepPhase::Unregistered,
        }
    }

    fn store_waker(&self, waker: &Waker) {
        let mut guard = self
            .slot
            .waker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let displaced = if guard.as_ref().is_some_and(|w| w.will_wake(waker)) {
            None
        } else {
            guard.replace(waker.clone())
        };
        // Unlock before dropping the old waker: its `Drop` is user code, and
        // the timer worker takes this lock to fire the slot.
        drop(guard);
        drop(displaced);
    }

    fn clear_waker(&self) {
        let mut guard = self
            .slot
            .waker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let displaced = guard.take();
        // Unlock before dropping the waker (see `store_waker`).
        drop(guard);
        drop(displaced);
    }

    fn remove_entry(&self) {
        self.timer.remove((self.deadline, self.id));
    }
}

/// A sleep that nothing would ever wake must not return `Poll::Pending`.
#[cold]
#[inline(never)]
fn timer_unavailable(err: &std::io::Error) -> ! {
    panic!(
        "artemis-core: could not start the built-in timer thread, so timeouts cannot fire: {err}"
    )
}

impl Future for StdSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.phase == SleepPhase::Done {
            let (next, action) = sleep_transition(self.phase, SleepEvent::PollFired);
            debug_assert_eq!(
                (next, action),
                (SleepPhase::Done, SleepAction::CompleteNoRemove)
            );
            return Poll::Ready(());
        }

        let event = if self.slot.fired.load(Ordering::Acquire) {
            SleepEvent::PollFired
        } else if Instant::now() >= self.deadline {
            SleepEvent::PollExpired
        } else {
            SleepEvent::PollPending
        };

        let prev_phase = self.phase;
        let (next, action) = sleep_transition(prev_phase, event);
        match action {
            SleepAction::CompleteNoRemove => {
                if prev_phase == SleepPhase::Armed {
                    self.clear_waker();
                }
                self.phase = next;
                Poll::Ready(())
            }
            SleepAction::RemoveAndComplete => {
                self.remove_entry();
                self.clear_waker();
                self.phase = next;
                Poll::Ready(())
            }
            SleepAction::RegisterAndPend => {
                self.store_waker(cx.waker());
                match self.timer.arm((self.deadline, self.id), &self.slot) {
                    Ok(Armed::Inserted) => {}
                    Ok(Armed::Expired) => {
                        let (done, _) =
                            sleep_transition(SleepPhase::Unregistered, SleepEvent::PollExpired);
                        self.clear_waker();
                        self.phase = done;
                        return Poll::Ready(());
                    }
                    Err(err) => {
                        // Still `Unregistered`: polling again retries the spawn.
                        self.clear_waker();
                        timer_unavailable(&err);
                    }
                }
                self.phase = next;
                // Recheck after unlocking `entries` in case the timer thread
                // popped and fired immediately after insertion.
                if self.slot.fired.load(Ordering::Acquire) {
                    let (done, _) = sleep_transition(self.phase, SleepEvent::PollFired);
                    self.clear_waker();
                    self.phase = done;
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }
            SleepAction::UpdateWakerAndPend => {
                self.store_waker(cx.waker());
                // Recheck after updating waker so a race with `std_timer_loop`
                // taking the old waker cannot miss a wakeup.
                if self.slot.fired.load(Ordering::Acquire) {
                    let (done, _) = sleep_transition(self.phase, SleepEvent::PollFired);
                    self.clear_waker();
                    self.phase = done;
                    Poll::Ready(())
                } else if Instant::now() >= self.deadline {
                    let (done, _) = sleep_transition(self.phase, SleepEvent::PollExpired);
                    self.remove_entry();
                    self.clear_waker();
                    self.phase = done;
                    Poll::Ready(())
                } else {
                    self.phase = next;
                    Poll::Pending
                }
            }
            SleepAction::RemoveOnDrop | SleepAction::Noop => {
                unreachable!("drop-only action in StdSleep::poll")
            }
        }
    }
}

impl Drop for StdSleep {
    fn drop(&mut self) {
        let (next, action) = sleep_transition(self.phase, SleepEvent::Drop);
        self.phase = next;
        if action == SleepAction::RemoveOnDrop {
            if !self.slot.fired.load(Ordering::Acquire) {
                self.remove_entry();
            }
            self.clear_waker();
        }
    }
}

// ---------------------------------------------------------------------------
// Cooperative Cancellation & Deadline handle
// ---------------------------------------------------------------------------

/// Explicit lifecycle phase of [`CancelInner`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub(crate) enum CancelPhase {
    /// Request is in flight; cancellation has neither fired nor been disarmed.
    Active = 0,
    /// Request completed normally; cancellation will never fire (even after the
    /// old wall-clock deadline passes). Terminal.
    Disarmed = 1,
    /// Request was cancelled or timed out; all waiters have been woken. Terminal.
    Cancelled = 2,
}

impl CancelPhase {
    #[inline]
    const fn from_u8(raw: u8) -> Self {
        match raw {
            0 => Self::Active,
            1 => Self::Disarmed,
            _ => Self::Cancelled,
        }
    }
}

/// Events driving [`cancel_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CancelEvent {
    /// Explicit cancellation, guard drop while armed, or deadline expiry while active.
    Cancel,
    /// Guard disarmed on normal request completion.
    Disarm,
}

/// Side effect prescribed by [`cancel_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CancelAction {
    /// Drain all registered waiter slots and wake every waker.
    WakeWaiters,
    /// Drain all registered waiter slots and drop them without waking.
    DropWaiters,
    /// Already terminal; no state change.
    Noop,
}

/// Pure transition table for [`CancelInner`] (6 `(CancelPhase, CancelEvent)` pairs).
///
/// Mirrors `CancelTransition(p, ev)` in `spec/Timeout.tla`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn cancel_transition(
    phase: CancelPhase,
    event: CancelEvent,
) -> (CancelPhase, CancelAction) {
    use CancelAction as A;
    use CancelEvent as E;
    use CancelPhase as P;
    match phase {
        P::Active => match event {
            E::Cancel => (P::Cancelled, A::WakeWaiters),
            E::Disarm => (P::Disarmed, A::DropWaiters),
        },
        P::Disarmed => match event {
            E::Cancel | E::Disarm => (P::Disarmed, A::Noop),
        },
        P::Cancelled => match event {
            E::Cancel | E::Disarm => (P::Cancelled, A::Noop),
        },
    }
}

#[derive(Default)]
struct WaiterSlab {
    slots: Vec<Option<Waker>>,
    free: Vec<usize>,
}

impl WaiterSlab {
    #[cfg(test)]
    fn live_count(&self) -> usize {
        self.slots.iter().filter(|s| s.is_some()).count()
    }
}

struct CancelInner {
    phase: AtomicU8,
    deadline: Option<Instant>,
    waiters: Mutex<WaiterSlab>,
}

enum RegisterOutcome {
    Active(usize),
    Disarmed,
    Cancelled,
}

impl CancelInner {
    #[inline]
    fn phase(&self) -> CancelPhase {
        CancelPhase::from_u8(self.phase.load(Ordering::Acquire))
    }

    fn transition(&self, event: CancelEvent) -> CancelPhase {
        let current = self.phase();
        let (next, action) = cancel_transition(current, event);
        if next == current {
            return current;
        }
        if let Err(actual) = self.phase.compare_exchange(
            current as u8,
            next as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            return CancelPhase::from_u8(actual);
        }
        let drained = {
            let mut slab = self
                .waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            slab.free.clear();
            std::mem::take(&mut slab.slots)
        };
        if action == CancelAction::WakeWaiters {
            for waker in drained.into_iter().flatten() {
                waker.wake();
            }
        }
        next
    }

    fn cancel(&self) -> CancelPhase {
        self.transition(CancelEvent::Cancel)
    }

    fn disarm(&self) -> CancelPhase {
        self.transition(CancelEvent::Disarm)
    }

    #[inline]
    fn is_cancelled(&self) -> bool {
        match self.phase() {
            CancelPhase::Cancelled => true,
            CancelPhase::Disarmed => false,
            CancelPhase::Active => {
                if self.deadline.is_some_and(|d| Instant::now() >= d) {
                    // Latch `Active -> Cancelled` atomically so `is_cancelled()`
                    // is monotonic and wakes any parked `CancelledFuture`s.
                    self.cancel() == CancelPhase::Cancelled
                } else {
                    false
                }
            }
        }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn snapshot(&self) -> CancellationSnapshot {
        match self.phase() {
            CancelPhase::Cancelled => CancellationSnapshot::Cancelled,
            CancelPhase::Disarmed => CancellationSnapshot::Disarmed,
            CancelPhase::Active => {
                if self.deadline.is_some_and(|d| Instant::now() >= d) {
                    if self.cancel() == CancelPhase::Cancelled {
                        CancellationSnapshot::Cancelled
                    } else {
                        CancellationSnapshot::Disarmed
                    }
                } else {
                    CancellationSnapshot::Active(self.deadline)
                }
            }
        }
    }

    #[inline]
    fn remaining(&self) -> Option<Duration> {
        let deadline = self.deadline?;
        if self.phase() == CancelPhase::Cancelled {
            return Some(Duration::ZERO);
        }
        Some(deadline.saturating_duration_since(Instant::now()))
    }

    /// Register or overwrite a waiter's slot under the `waiters` lock after
    /// rechecking `phase`, preventing lost wakeups and unbounded waker growth.
    fn register_waiter(&self, existing_slot: Option<usize>, waker: &Waker) -> RegisterOutcome {
        // Declared before `slab` so a replaced waker drops after the lock is
        // released: it may own a task holding another `CancelledFuture` on
        // this same `CancelInner`, whose `Drop` locks `waiters` again.
        let _replaced: Option<Waker>;
        let mut slab = self
            .waiters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match self.phase() {
            CancelPhase::Cancelled => return RegisterOutcome::Cancelled,
            CancelPhase::Disarmed => return RegisterOutcome::Disarmed,
            CancelPhase::Active => {}
        }
        if let Some(idx) = existing_slot
            && idx < slab.slots.len()
        {
            let slot = &mut slab.slots[idx];
            if !slot.as_ref().is_some_and(|w| w.will_wake(waker)) {
                _replaced = slot.replace(waker.clone());
            }
            return RegisterOutcome::Active(idx);
        }
        let idx = if let Some(idx) = slab.free.pop() {
            slab.slots[idx] = Some(waker.clone());
            idx
        } else {
            let idx = slab.slots.len();
            slab.slots.push(Some(waker.clone()));
            idx
        };
        RegisterOutcome::Active(idx)
    }

    /// Unregister a waiter's slot on `CancelledFuture::drop`.
    fn unregister_waiter(&self, idx: usize) {
        let mut slab = self
            .waiters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let removed = slab.slots.get_mut(idx).and_then(Option::take);
        if removed.is_some() {
            slab.free.push(idx);
        }
        // Unlock before dropping the waker (see `register_waiter`).
        drop(slab);
        drop(removed);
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
    /// elapsed while still active.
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
            state: CancelledWaitState::Unregistered,
        }
    }

    /// Explicitly mark this cancellation handle cancelled (used internally
    /// when a cooperative check aborts execution before returning).
    #[inline]
    pub(crate) fn trigger(&self) {
        self.inner.cancel();
    }

    /// Atomically inspect the cancellation lifecycle phase and active deadline,
    /// latching `Active -> Cancelled` if an active deadline has already elapsed.
    #[inline]
    pub(crate) fn snapshot(&self) -> CancellationSnapshot {
        self.inner.snapshot()
    }
}

/// Point-in-time view of a [`Cancellation`] token's lifecycle phase and active
/// deadline (ignoring any stale deadline once disarmed).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CancellationSnapshot {
    Active(Option<Instant>),
    Disarmed,
    Cancelled,
}

enum CancelledWaitState {
    /// Not yet registered in `CancelInner::waiters`.
    Unregistered,
    /// Registered in `CancelInner::waiters` without a deadline sleep.
    Waiting { slot: usize },
    /// Registered in `CancelInner::waiters` with an armed deadline `StdSleep`.
    WaitingDeadline { slot: usize, sleep: StdSleep },
    /// Observed `CancelPhase::Cancelled`; fused `Poll::Ready(())`.
    Cancelled,
    /// Observed `CancelPhase::Disarmed`; stays `Poll::Pending`, holds no resources.
    Disarmed,
}

/// Future returned by [`Cancellation::cancelled`], resolving once the request
/// is cancelled or timed out.
pub struct CancelledFuture {
    inner: Arc<CancelInner>,
    state: CancelledWaitState,
}

impl fmt::Debug for CancelledFuture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancelledFuture")
            .field("cancelled", &self.inner.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl Future for CancelledFuture {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        match this.state {
            CancelledWaitState::Cancelled => return Poll::Ready(()),
            CancelledWaitState::Disarmed => return Poll::Pending,
            CancelledWaitState::Unregistered
            | CancelledWaitState::Waiting { .. }
            | CancelledWaitState::WaitingDeadline { .. } => {}
        }

        match this.inner.phase() {
            CancelPhase::Cancelled => {
                this.state = CancelledWaitState::Cancelled;
                return Poll::Ready(());
            }
            CancelPhase::Disarmed => {
                this.state = CancelledWaitState::Disarmed;
                return Poll::Pending;
            }
            CancelPhase::Active => {
                if this.inner.deadline.is_some_and(|d| Instant::now() >= d) {
                    return if this.inner.cancel() == CancelPhase::Cancelled {
                        this.state = CancelledWaitState::Cancelled;
                        Poll::Ready(())
                    } else {
                        this.state = CancelledWaitState::Disarmed;
                        Poll::Pending
                    };
                }
            }
        }

        // Update `state` in place: it keeps owning its slot if a waker panics
        // below, so `Drop` still unregisters it.
        let existing_slot = match this.state {
            CancelledWaitState::Waiting { slot }
            | CancelledWaitState::WaitingDeadline { slot, .. } => Some(slot),
            CancelledWaitState::Unregistered
            | CancelledWaitState::Cancelled
            | CancelledWaitState::Disarmed => None,
        };
        let slot = match this.inner.register_waiter(existing_slot, cx.waker()) {
            RegisterOutcome::Active(slot) => slot,
            RegisterOutcome::Cancelled => {
                this.state = CancelledWaitState::Cancelled;
                return Poll::Ready(());
            }
            RegisterOutcome::Disarmed => {
                this.state = CancelledWaitState::Disarmed;
                return Poll::Pending;
            }
        };

        // If a wall-clock deadline is set, arm a lazy `StdSleep` so this future
        // wakes promptly at the deadline even if no outer `TimeoutFuture` polls
        // or the owning thread is blocked in synchronous work.
        if existing_slot.is_none() {
            this.state = match this.inner.deadline {
                Some(deadline) => CancelledWaitState::WaitingDeadline {
                    slot,
                    sleep: StdSleep::new(deadline),
                },
                None => CancelledWaitState::Waiting { slot },
            };
        }
        if let CancelledWaitState::WaitingDeadline { sleep, .. } = &mut this.state
            && Pin::new(sleep).poll(cx).is_ready()
        {
            return if this.inner.cancel() == CancelPhase::Cancelled {
                this.state = CancelledWaitState::Cancelled;
                Poll::Ready(())
            } else {
                this.state = CancelledWaitState::Disarmed;
                Poll::Pending
            };
        }
        Poll::Pending
    }
}

impl Drop for CancelledFuture {
    fn drop(&mut self) {
        match std::mem::replace(&mut self.state, CancelledWaitState::Disarmed) {
            CancelledWaitState::Waiting { slot }
            | CancelledWaitState::WaitingDeadline { slot, .. } => {
                self.inner.unregister_waiter(slot);
            }
            CancelledWaitState::Unregistered
            | CancelledWaitState::Cancelled
            | CancelledWaitState::Disarmed => {}
        }
    }
}

enum CancelGuardState {
    Armed(Arc<CancelInner>),
    Disarmed,
}

/// RAII guard that triggers [`Cancellation`] on drop unless disarmed on normal
/// completion.
pub(crate) struct CancelGuard {
    state: CancelGuardState,
}

impl CancelGuard {
    pub(crate) fn new(deadline: Option<Instant>) -> (Self, Cancellation) {
        let inner = Arc::new(CancelInner {
            phase: AtomicU8::new(CancelPhase::Active as u8),
            deadline,
            waiters: Mutex::new(WaiterSlab::default()),
        });
        let handle = Cancellation {
            inner: Arc::clone(&inner),
        };
        (
            Self {
                state: CancelGuardState::Armed(inner),
            },
            handle,
        )
    }

    /// Split into an owning [`CancelSlot`] (held by [`TimeoutFuture`] so
    /// timeout/drop/unwind cancels BEFORE dropping the inner setup future) and
    /// a one-shot [`CancelHandoff`] that transfers ownership into
    /// `StreamTimeout` if incremental streaming begins.
    pub(crate) fn into_slot(self) -> (CancelSlot, CancelHandoff) {
        let shared = Arc::new(Mutex::new(Some(self)));
        (CancelSlot(Arc::clone(&shared)), CancelHandoff(shared))
    }

    #[inline]
    pub(crate) fn cancel(&mut self) {
        if let CancelGuardState::Armed(inner) =
            std::mem::replace(&mut self.state, CancelGuardState::Disarmed)
        {
            inner.cancel();
        }
    }

    #[inline]
    pub(crate) fn disarm(&mut self) {
        if let CancelGuardState::Armed(inner) =
            std::mem::replace(&mut self.state, CancelGuardState::Disarmed)
        {
            inner.disarm();
        }
    }
}

impl Drop for CancelGuard {
    fn drop(&mut self) {
        if let CancelGuardState::Armed(inner) =
            std::mem::replace(&mut self.state, CancelGuardState::Disarmed)
        {
            inner.cancel();
        }
    }
}

/// Owning end of a transferable [`CancelGuard`] held by [`TimeoutFuture`]
/// during setup (`stream_setup::run_timed_stream_setup`).
pub(crate) struct CancelSlot(Arc<Mutex<Option<CancelGuard>>>);

impl CancelSlot {
    fn cancel(&mut self) {
        let guard = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(mut guard) = guard {
            guard.cancel();
        }
    }

    fn disarm(&mut self) {
        let guard = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(mut guard) = guard {
            guard.disarm();
        }
    }
}

impl Drop for CancelSlot {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// Transfer handle passed into setup futures so incremental streaming can claim
/// ownership of the [`CancelGuard`] cleanly without disarming it.
pub(crate) struct CancelHandoff(Arc<Mutex<Option<CancelGuard>>>);

impl CancelHandoff {
    pub(crate) fn take(self) -> Option<CancelGuard> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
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

/// Explicit lifecycle phase of [`TimeoutFuture`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TimeoutPhase {
    /// Running `inner`, no sleep future armed yet.
    RunningUnarmed,
    /// Running `inner`, sleep future armed and registered.
    RunningArmed,
    /// Completed, timed out, dropped, or unwound; owns no inner future, sleep, or guard.
    Done,
}

/// Events driving [`timeout_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TimeoutEvent {
    /// Budget expired or armed sleep fired before polling `inner`.
    BudgetExpired,
    /// `inner.poll(cx)` returned `Poll::Ready(output)`.
    InnerReady,
    /// `inner.poll(cx)` returned `Poll::Pending` while budget has not expired.
    InnerPending,
    /// `inner.poll(cx)` returned `Poll::Pending`, then budget expired or newly armed sleep was immediately ready.
    InnerPendingSleepReady,
    /// `TimeoutFuture` is being dropped.
    Drop,
}

/// Side effect prescribed by [`timeout_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TimeoutAction {
    /// Cancel guard BEFORE dropping `inner` and sleep, returning `Poll::Ready(Err(TimedOut))`.
    AbortTimeout,
    /// Disarm guard (preserving already-`Cancelled`), drop sleep, returning `Poll::Ready(Ok(output))`.
    DisarmAndReturnOk,
    /// Lazily arm sleep and return `Poll::Pending`.
    ArmSleepAndPend,
    /// Keep existing sleep and return `Poll::Pending`.
    StayPending,
    /// Cancel guard BEFORE dropping `inner` and sleep on unwind or drop.
    CancelOnUnwindOrDrop,
    /// Panic because a completed `TimeoutFuture` was polled again.
    PanicPolledAfterDone,
    /// No state change or cleanup needed.
    Noop,
}

/// Pure transition table for [`TimeoutFuture`] (15 `(TimeoutPhase, TimeoutEvent)` pairs).
///
/// Mirrors `TimeoutTransition(p, ev)` in `spec/Timeout.tla`, which also models
/// `InnerPanic`. An unwind has no Rust event: `poll` leaves `Done` in the slot
/// before polling `inner`, and local drop order cancels before `inner` drops.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn timeout_transition(
    phase: TimeoutPhase,
    event: TimeoutEvent,
) -> (TimeoutPhase, TimeoutAction) {
    use TimeoutAction as A;
    use TimeoutEvent as E;
    use TimeoutPhase as P;
    match phase {
        P::RunningUnarmed => match event {
            E::BudgetExpired | E::InnerPendingSleepReady => (P::Done, A::AbortTimeout),
            E::InnerReady => (P::Done, A::DisarmAndReturnOk),
            E::InnerPending => (P::RunningArmed, A::ArmSleepAndPend),
            E::Drop => (P::Done, A::CancelOnUnwindOrDrop),
        },
        P::RunningArmed => match event {
            E::BudgetExpired | E::InnerPendingSleepReady => (P::Done, A::AbortTimeout),
            E::InnerReady => (P::Done, A::DisarmAndReturnOk),
            E::InnerPending => (P::RunningArmed, A::StayPending),
            E::Drop => (P::Done, A::CancelOnUnwindOrDrop),
        },
        P::Done => match event {
            E::Drop => (P::Done, A::Noop),
            E::BudgetExpired | E::InnerReady | E::InnerPending | E::InnerPendingSleepReady => {
                (P::Done, A::PanicPolledAfterDone)
            }
        },
    }
}

enum TimeoutCancel {
    None,
    Guard(CancelGuard),
    Slot(CancelSlot),
}

impl TimeoutCancel {
    fn cancel(&mut self) {
        match self {
            Self::None => {}
            Self::Guard(guard) => guard.cancel(),
            Self::Slot(slot) => slot.cancel(),
        }
    }

    fn disarm(&mut self) {
        match self {
            Self::None => {}
            Self::Guard(guard) => guard.disarm(),
            Self::Slot(slot) => slot.disarm(),
        }
    }
}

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
    RunningUnarmed {
        // NOTE: `cancel` is declared BEFORE `inner` so structural `Drop`
        // always triggers cancellation before `inner` is dropped.
        cancel: TimeoutCancel,
        inner: Pin<Box<F>>,
        budget: TimeoutBudget,
        timer: Option<Arc<dyn Timer>>,
    },
    RunningArmed {
        // NOTE: `cancel` is declared BEFORE `inner` and `sleep` so structural
        // `Drop` always triggers cancellation before dropping them.
        cancel: TimeoutCancel,
        inner: Pin<Box<F>>,
        sleep: BoxFuture<'static, ()>,
        budget: TimeoutBudget,
        /// Kept alive while `sleep` is pending: a custom timer may stop its
        /// worker when its last handle drops.
        timer: Option<Arc<dyn Timer>>,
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
            state: TimeoutState::RunningUnarmed {
                cancel: TimeoutCancel::None,
                inner: Box::pin(inner),
                budget,
                timer,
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
            state: TimeoutState::RunningUnarmed {
                cancel: TimeoutCancel::Guard(cancel),
                inner: Box::pin(inner),
                budget,
                timer,
            },
        }
    }

    pub(crate) fn with_cancel_slot(
        inner: F,
        budget: TimeoutBudget,
        timer: Option<Arc<dyn Timer>>,
        cancel: CancelSlot,
    ) -> Self {
        Self {
            state: TimeoutState::RunningUnarmed {
                cancel: TimeoutCancel::Slot(cancel),
                inner: Box::pin(inner),
                budget,
                timer,
            },
        }
    }
}

impl<F> Drop for TimeoutFuture<F> {
    fn drop(&mut self) {
        let state = std::mem::replace(&mut self.state, TimeoutState::Done);
        match state {
            TimeoutState::Done => {
                let (next, action) = timeout_transition(TimeoutPhase::Done, TimeoutEvent::Drop);
                debug_assert_eq!((next, action), (TimeoutPhase::Done, TimeoutAction::Noop));
            }
            TimeoutState::RunningUnarmed {
                mut cancel, inner, ..
            } => {
                let (next, action) =
                    timeout_transition(TimeoutPhase::RunningUnarmed, TimeoutEvent::Drop);
                debug_assert_eq!(
                    (next, action),
                    (TimeoutPhase::Done, TimeoutAction::CancelOnUnwindOrDrop)
                );
                // Cancel FIRST before dropping `inner`.
                cancel.cancel();
                drop(inner);
            }
            TimeoutState::RunningArmed {
                mut cancel,
                inner,
                sleep,
                ..
            } => {
                let (next, action) =
                    timeout_transition(TimeoutPhase::RunningArmed, TimeoutEvent::Drop);
                debug_assert_eq!(
                    (next, action),
                    (TimeoutPhase::Done, TimeoutAction::CancelOnUnwindOrDrop)
                );
                // Cancel FIRST before dropping `inner` and `sleep`.
                cancel.cancel();
                drop(sleep);
                drop(inner);
            }
        }
    }
}

impl<F: Future> TimeoutFuture<F> {
    fn poll_unarmed(
        &mut self,
        cx: &mut Context<'_>,
        raw_cancel: TimeoutCancel,
        raw_inner: Pin<Box<F>>,
        budget: TimeoutBudget,
        timer: Option<Arc<dyn Timer>>,
    ) -> Poll<Result<F::Output, TimedOut>> {
        // Reverse declaration order ensures `cancel` drops BEFORE `inner` on unwind.
        let mut inner = raw_inner;
        let mut cancel = raw_cancel;
        let phase = TimeoutPhase::RunningUnarmed;

        if budget.is_expired() {
            let (next, action) = timeout_transition(phase, TimeoutEvent::BudgetExpired);
            debug_assert_eq!(
                (next, action),
                (TimeoutPhase::Done, TimeoutAction::AbortTimeout)
            );
            cancel.cancel();
            return Poll::Ready(Err(TimedOut));
        }

        match inner.as_mut().poll(cx) {
            Poll::Ready(output) => {
                let (next, action) = timeout_transition(phase, TimeoutEvent::InnerReady);
                debug_assert_eq!(
                    (next, action),
                    (TimeoutPhase::Done, TimeoutAction::DisarmAndReturnOk)
                );
                cancel.disarm();
                Poll::Ready(Ok(output))
            }
            Poll::Pending => {
                if budget.is_expired() {
                    let (next, action) =
                        timeout_transition(phase, TimeoutEvent::InnerPendingSleepReady);
                    debug_assert_eq!(
                        (next, action),
                        (TimeoutPhase::Done, TimeoutAction::AbortTimeout)
                    );
                    cancel.cancel();
                    return Poll::Ready(Err(TimedOut));
                }
                let (next, action) = timeout_transition(phase, TimeoutEvent::InnerPending);
                debug_assert_eq!(
                    (next, action),
                    (TimeoutPhase::RunningArmed, TimeoutAction::ArmSleepAndPend)
                );
                // Use the original duration when a custom timer is installed and
                // negligible real time elapsed (keeps `tokio::time::pause()`
                // deterministic), otherwise use the remaining wall-clock duration.
                let rem = if timer.is_some() {
                    budget.remaining().min(budget.duration)
                } else {
                    budget.remaining()
                };
                let mut sleep_fut = sleep(timer.as_ref(), rem);
                if sleep_fut.as_mut().poll(cx).is_ready() {
                    let (done, abort_action) =
                        timeout_transition(phase, TimeoutEvent::InnerPendingSleepReady);
                    debug_assert_eq!(
                        (done, abort_action),
                        (TimeoutPhase::Done, TimeoutAction::AbortTimeout)
                    );
                    cancel.cancel();
                    return Poll::Ready(Err(TimedOut));
                }
                self.state = TimeoutState::RunningArmed {
                    cancel,
                    inner,
                    sleep: sleep_fut,
                    budget,
                    timer,
                };
                Poll::Pending
            }
        }
    }

    fn poll_armed(
        &mut self,
        cx: &mut Context<'_>,
        raw_cancel: TimeoutCancel,
        raw_inner: Pin<Box<F>>,
        raw_sleep: BoxFuture<'static, ()>,
        budget: TimeoutBudget,
        timer: Option<Arc<dyn Timer>>,
    ) -> Poll<Result<F::Output, TimedOut>> {
        // Reverse declaration order ensures `cancel` drops BEFORE `inner` and `sleep` on unwind.
        let mut inner = raw_inner;
        let mut sleep_fut = raw_sleep;
        let mut cancel = raw_cancel;
        let phase = TimeoutPhase::RunningArmed;

        if budget.is_expired() || sleep_fut.as_mut().poll(cx).is_ready() {
            let (next, action) = timeout_transition(phase, TimeoutEvent::BudgetExpired);
            debug_assert_eq!(
                (next, action),
                (TimeoutPhase::Done, TimeoutAction::AbortTimeout)
            );
            cancel.cancel();
            return Poll::Ready(Err(TimedOut));
        }

        match inner.as_mut().poll(cx) {
            Poll::Ready(output) => {
                let (next, action) = timeout_transition(phase, TimeoutEvent::InnerReady);
                debug_assert_eq!(
                    (next, action),
                    (TimeoutPhase::Done, TimeoutAction::DisarmAndReturnOk)
                );
                cancel.disarm();
                Poll::Ready(Ok(output))
            }
            Poll::Pending => {
                if budget.is_expired() {
                    let (next, action) =
                        timeout_transition(phase, TimeoutEvent::InnerPendingSleepReady);
                    debug_assert_eq!(
                        (next, action),
                        (TimeoutPhase::Done, TimeoutAction::AbortTimeout)
                    );
                    cancel.cancel();
                    return Poll::Ready(Err(TimedOut));
                }
                let (next, action) = timeout_transition(phase, TimeoutEvent::InnerPending);
                debug_assert_eq!(
                    (next, action),
                    (TimeoutPhase::RunningArmed, TimeoutAction::StayPending)
                );
                self.state = TimeoutState::RunningArmed {
                    cancel,
                    inner,
                    sleep: sleep_fut,
                    budget,
                    timer,
                };
                Poll::Pending
            }
        }
    }
}

impl<F: Future> Future for TimeoutFuture<F> {
    type Output = Result<F::Output, TimedOut>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        // Move the running variant out and leave `Done` before polling `inner`:
        // if `inner.poll(cx)` unwinds, `self.state` is already `Done`, `cancel`
        // drops FIRST (reverse local drop order) triggering cancellation, and
        // `inner` (+ `sleep`) drop immediately after.
        let state = std::mem::replace(&mut this.state, TimeoutState::Done);
        match state {
            TimeoutState::Done => {
                let (_, action) =
                    timeout_transition(TimeoutPhase::Done, TimeoutEvent::InnerPending);
                debug_assert_eq!(action, TimeoutAction::PanicPolledAfterDone);
                panic!("TimeoutFuture polled after completion")
            }
            TimeoutState::RunningUnarmed {
                cancel,
                inner,
                budget,
                timer,
            } => this.poll_unarmed(cx, cancel, inner, budget, timer),
            TimeoutState::RunningArmed {
                cancel,
                inner,
                sleep,
                budget,
                timer,
            } => this.poll_armed(cx, cancel, inner, sleep, budget, timer),
        }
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

    // -----------------------------------------------------------------------
    // Regression tests for TO-1..TO-4
    // -----------------------------------------------------------------------

    #[test]
    fn disarmed_cancel_guard_stays_not_cancelled_after_deadline() {
        let (mut guard, cancel) =
            CancelGuard::new(Some(Instant::now() + Duration::from_millis(15)));
        guard.disarm();
        drop(guard);
        std::thread::sleep(Duration::from_millis(30));
        assert!(
            !cancel.is_cancelled(),
            "TO-1a: disarmed CancelGuard must stay not cancelled after old deadline passes"
        );
    }

    #[tokio::test]
    async fn cancelled_future_wakes_when_deadline_expires_while_armed() {
        let (_guard, cancel) = CancelGuard::new(Some(Instant::now() + Duration::from_millis(25)));
        let (tx, rx) = tokio::sync::oneshot::channel();
        let cancel_task = cancel.clone();
        let handle = tokio::spawn(async move {
            cancel_task.cancelled().await;
            let _ = tx.send(());
        });
        let res = tokio::time::timeout(Duration::from_millis(250), rx).await;
        if res.is_err() {
            handle.abort();
        }
        assert!(
            res.is_ok(),
            "TO-1b: CancelledFuture must wake its task when deadline expires while armed"
        );
        assert!(cancel.is_cancelled());
    }

    #[test]
    fn cancelled_future_unregisters_on_drop_and_reuses_slot_on_repoll() {
        use std::task::Wake;
        struct CountingWaker(AtomicU64);
        impl Wake for CountingWaker {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let (_guard, cancel) = CancelGuard::new(None);
        let mut fut = cancel.cancelled();

        let w1 = Waker::from(Arc::new(CountingWaker(AtomicU64::new(0))));
        let mut cx1 = Context::from_waker(&w1);
        assert!(Pin::new(&mut fut).poll(&mut cx1).is_pending());
        assert_eq!(cancel.inner.waiters.lock().unwrap().live_count(), 1);

        // Re-poll with a distinct waker (`!will_wake`): must reuse slot, not push a second.
        let w2 = Waker::from(Arc::new(CountingWaker(AtomicU64::new(0))));
        let mut cx2 = Context::from_waker(&w2);
        assert!(Pin::new(&mut fut).poll(&mut cx2).is_pending());
        assert_eq!(
            cancel.inner.waiters.lock().unwrap().live_count(),
            1,
            "TO-2: re-polling CancelledFuture with a new waker must reuse its waiter slot"
        );

        // Dropping CancelledFuture must unregister its waker.
        drop(fut);
        assert_eq!(
            cancel.inner.waiters.lock().unwrap().live_count(),
            0,
            "TO-2: dropping CancelledFuture must remove its waker"
        );
    }

    #[test]
    fn dropping_a_replaced_or_unregistered_waker_may_reenter_the_waiter_slab() {
        use std::task::Wake;
        /// A waker holding the last reference to a task that itself awaits
        /// the same cancellation: dropping it drops that `CancelledFuture`.
        struct OwnsWaiter(#[expect(dead_code)] Mutex<CancelledFuture>);
        // Must own data, unlike `Waker::noop()`; the lint is newer than the MSRV.
        #[allow(unknown_lints, clippy::manual_noop_waker)]
        impl Wake for OwnsWaiter {
            fn wake(self: Arc<Self>) {}
        }
        fn owning_waker(cancel: &Cancellation) -> Waker {
            let mut inner = cancel.cancelled();
            let mut cx = Context::from_waker(Waker::noop());
            assert!(Pin::new(&mut inner).poll(&mut cx).is_pending());
            Waker::from(Arc::new(OwnsWaiter(Mutex::new(inner))))
        }

        // Run on a helper thread so a deadlock fails the test instead of
        // hanging it.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let (_guard, cancel) = CancelGuard::new(None);
            let mut fut = cancel.cancelled();
            for _ in 0..2 {
                let waker = owning_waker(&cancel);
                let mut cx = Context::from_waker(&waker);
                assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
                // `fut`'s slot now owns the only other reference.
                drop(waker);
            }
            drop(fut);
            let live = cancel.inner.waiters.lock().unwrap().live_count();
            let _ = tx.send(live);
        });
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(5)),
            Ok(0),
            "wakers must be dropped outside the `waiters` lock"
        );
    }

    #[test]
    fn timeout_future_caught_panic_transitions_to_done_and_cancels() {
        struct PanicWithDrop {
            dropped: Arc<AtomicBool>,
        }
        impl Future for PanicWithDrop {
            type Output = ();
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
                panic!("boom inside TimeoutFuture");
            }
        }
        impl Drop for PanicWithDrop {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let budget = resolve_timeout(None, Some(Duration::from_secs(30))).unwrap();
        let (guard, cancel) = CancelGuard::new(Some(budget.deadline));
        let mut fut = TimeoutFuture::with_cancel_guard(
            PanicWithDrop {
                dropped: Arc::clone(&dropped),
            },
            budget,
            None,
            guard,
        );

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut).poll(&mut cx);
        }));
        assert!(caught.is_err());

        // Before dropping `fut`: inner must already be dropped, cancel triggered, state Done.
        assert!(
            dropped.load(Ordering::SeqCst),
            "TO-3a: caught panic must drop inner future immediately"
        );
        assert!(
            cancel.is_cancelled(),
            "TO-3a: caught panic must trigger Cancellation immediately"
        );
        assert!(
            matches!(fut.state, TimeoutState::Done),
            "TO-3a: caught panic must transition TimeoutFuture to Done"
        );
    }

    #[test]
    fn timeout_future_ready_as_deadline_elapses_disarms_without_cancelling() {
        let budget = resolve_timeout(None, Some(Duration::from_millis(15))).unwrap();
        let (guard, cancel) = CancelGuard::new(Some(budget.deadline));
        let mut fut = TimeoutFuture::with_cancel_guard(
            std::future::poll_fn(|_cx| {
                std::thread::sleep(Duration::from_millis(30));
                Poll::Ready(42)
            }),
            budget,
            None,
            guard,
        );
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let res = Pin::new(&mut fut).poll(&mut cx);
        assert_eq!(res, Poll::Ready(Ok(42)));
        assert!(
            !cancel.is_cancelled(),
            "TO-3b: returning Poll::Ready(Ok(output)) must disarm, not cancel"
        );
    }

    #[test]
    fn timeout_future_drop_cancels_before_dropping_inner() {
        struct ObserveCancelOnDrop {
            cancel: Cancellation,
            saw_cancelled: Arc<AtomicBool>,
        }
        impl Future for ObserveCancelOnDrop {
            type Output = ();
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
                Poll::Pending
            }
        }
        impl Drop for ObserveCancelOnDrop {
            fn drop(&mut self) {
                self.saw_cancelled
                    .store(self.cancel.is_cancelled(), Ordering::SeqCst);
            }
        }

        let saw_cancelled = Arc::new(AtomicBool::new(false));
        let budget = resolve_timeout(None, Some(Duration::from_secs(30))).unwrap();
        let (guard, cancel) = CancelGuard::new(Some(budget.deadline));
        let mut fut = TimeoutFuture::with_cancel_guard(
            ObserveCancelOnDrop {
                cancel: cancel.clone(),
                saw_cancelled: Arc::clone(&saw_cancelled),
            },
            budget,
            None,
            guard,
        );
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
        drop(fut);
        assert!(
            saw_cancelled.load(Ordering::SeqCst),
            "TO-3c: dropping TimeoutFuture must cancel BEFORE dropping inner"
        );
    }

    /// A waker that reports each wake on a channel, and panics if the receiver
    /// is gone, like a channel-based executor that has shut down.
    struct ChannelWaker(std::sync::mpsc::Sender<()>);

    impl std::task::Wake for ChannelWaker {
        fn wake(self: Arc<Self>) {
            self.0.send(()).expect("executor is gone");
        }
    }

    /// Isolated test [`StdTimer`] that shuts down and joins its worker thread
    /// on drop so unit tests neither interfere with `STD_TIMER` nor leak threads.
    struct TestTimer(&'static StdTimer);

    impl TestTimer {
        fn new(spawn: SpawnFn) -> Self {
            Self(Box::leak(Box::new(StdTimer::new(spawn))))
        }

        fn timer(&self) -> &'static StdTimer {
            self.0
        }
    }

    impl Drop for TestTimer {
        fn drop(&mut self) {
            self.0.shutdown();
        }
    }

    #[test]
    fn a_panicking_waker_does_not_stop_the_timer_worker() {
        let test_timer = TestTimer::new(StdTimer::spawn_thread);
        let timer = test_timer.timer();
        let deadline = Instant::now() + Duration::from_secs(60);
        let (gone_tx, gone_rx) = std::sync::mpsc::channel();
        let (live_tx, live_rx) = std::sync::mpsc::channel();
        let hostile = Waker::from(Arc::new(ChannelWaker(gone_tx)));
        let live = Waker::from(Arc::new(ChannelWaker(live_tx)));
        drop(gone_rx);

        // Same deadline, so the worker pops both in one batch, hostile first.
        let mut first = StdSleep::on(timer, deadline);
        let mut second = StdSleep::on(timer, deadline);
        assert!(first.id < second.id);
        for (sleep, waker) in [(&mut first, &hostile), (&mut second, &live)] {
            let mut cx = Context::from_waker(waker);
            assert!(Pin::new(sleep).poll(&mut cx).is_pending());
        }
        timer.expire_entries_now();
        let wait = Duration::from_secs(5);
        assert_eq!(live_rx.recv_timeout(wait), Ok(()), "rest of the batch lost");
        assert!(first.slot.fired.load(Ordering::Acquire));

        let mut later = StdSleep::on(timer, Instant::now() + Duration::from_secs(60));
        let mut cx = Context::from_waker(&live);
        assert!(Pin::new(&mut later).poll(&mut cx).is_pending());
        timer.expire_entries_now();
        assert_eq!(live_rx.recv_timeout(wait), Ok(()), "timer worker died");
    }

    #[test]
    fn an_armed_timeout_keeps_its_custom_timer_alive_until_it_finishes() {
        /// A timer whose sleeps can only fire while a handle to it is alive.
        struct RequestScopedTimer;
        impl Timer for RequestScopedTimer {
            fn sleep(&self, _duration: Duration) -> BoxFuture<'static, ()> {
                Box::pin(std::future::pending())
            }
        }

        let timer: Arc<dyn Timer> = Arc::new(RequestScopedTimer);
        let alive = Arc::downgrade(&timer);
        let budget = resolve_timeout(None, Some(Duration::from_secs(60))).unwrap();
        let mut fut = TimeoutFuture::new(std::future::pending::<()>(), budget, Some(timer));
        let mut cx = Context::from_waker(Waker::noop());
        // The first poll arms the sleep, the second one keeps it.
        for _ in 0..2 {
            assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
            assert!(alive.upgrade().is_some(), "the timer died under its sleep");
        }
        drop(fut);
        assert!(alive.upgrade().is_none());
    }

    #[test]
    fn a_displaced_sleep_waker_is_dropped_outside_the_slot_lock() {
        /// Counts drops that find the slot unlocked, so the timer worker
        /// cannot be blocked by them.
        struct ProbesSlot(Arc<StdTimerSlot>, Arc<AtomicU64>);
        // Must own data, unlike `Waker::noop()`; the lint is newer than the MSRV.
        #[allow(unknown_lints, clippy::manual_noop_waker)]
        impl std::task::Wake for ProbesSlot {
            fn wake(self: Arc<Self>) {}
        }
        impl Drop for ProbesSlot {
            fn drop(&mut self) {
                if self.0.waker.try_lock().is_ok() {
                    self.1.fetch_add(1, Ordering::SeqCst);
                }
            }
        }

        let unlocked = Arc::new(AtomicU64::new(0));
        let mut sleep = StdSleep::new(Instant::now() + Duration::from_secs(60));
        // The second poll replaces the first waker; the drop clears the second.
        for _ in 0..2 {
            let probe = ProbesSlot(Arc::clone(&sleep.slot), Arc::clone(&unlocked));
            let waker = Waker::from(Arc::new(probe));
            let mut cx = Context::from_waker(&waker);
            assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
        }
        assert_eq!(unlocked.load(Ordering::SeqCst), 1);
        drop(sleep);
        assert_eq!(unlocked.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn a_failed_worker_spawn_is_reported_and_retried() {
        static ATTEMPTS: AtomicU64 = AtomicU64::new(0);
        // Refused three times: both attempts of the first poll, and the first
        // attempt of the second poll.
        fn flaky(timer: &'static StdTimer) -> std::io::Result<std::thread::JoinHandle<()>> {
            if ATTEMPTS.fetch_add(1, Ordering::SeqCst) < 3 {
                return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock));
            }
            timer.spawn_thread()
        }

        let test_timer = TestTimer::new(flaky);
        let timer = test_timer.timer();
        let (tx, rx) = std::sync::mpsc::channel();
        let waker = Waker::from(Arc::new(ChannelWaker(tx)));
        let mut cx = Context::from_waker(&waker);
        let mut sleep = StdSleep::on(timer, Instant::now() + Duration::from_secs(60));

        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = Pin::new(&mut sleep).poll(&mut cx);
        }));
        assert!(caught.is_err(), "a sleep nobody will wake must not pend");
        assert_eq!(ATTEMPTS.load(Ordering::SeqCst), 2);
        assert_eq!(sleep.phase, SleepPhase::Unregistered);
        assert!(sleep.slot.waker.lock().unwrap().is_none());
        assert_eq!(timer.lock().worker, WorkerPhase::Stopped);
        assert!(timer.lock().entries.is_empty());

        assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
        assert_eq!(ATTEMPTS.load(Ordering::SeqCst), 4);
        assert_eq!(timer.lock().worker, WorkerPhase::Running);
        timer.expire_entries_now();
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)), Ok(()));
    }

    #[test]
    fn std_sleep_cleans_up_timer_entry_when_polled_expired_before_timer_thread() {
        use std::sync::Barrier;
        use std::task::Wake;

        struct BlockingWaker {
            entered: Arc<Barrier>,
            release: Arc<Barrier>,
        }
        impl Wake for BlockingWaker {
            fn wake(self: Arc<Self>) {
                self.entered.wait();
                self.release.wait();
            }
        }
        struct ReleaseGuard(Option<Arc<Barrier>>);
        impl ReleaseGuard {
            fn release(&mut self) {
                if let Some(b) = self.0.take() {
                    b.wait();
                }
            }
        }
        impl Drop for ReleaseGuard {
            fn drop(&mut self) {
                self.release();
            }
        }

        // Use an isolated timer so pausing the worker never starves parallel tests.
        let test_timer = TestTimer::new(StdTimer::spawn_thread);
        let timer = test_timer.timer();

        // Pause the worker thread outside the `entries` lock using a blocking
        // waker so our test never holds `entries` across `poll`.
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let blocker_waker = Waker::from(Arc::new(BlockingWaker {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        }));
        let mut blocker = StdSleep::on(timer, Instant::now() + Duration::from_secs(60));
        let mut blocker_cx = Context::from_waker(&blocker_waker);
        assert!(Pin::new(&mut blocker).poll(&mut blocker_cx).is_pending());
        timer.expire_entries_now();
        entered.wait();
        let mut release_guard = ReleaseGuard(Some(release));

        // Background timer thread is now paused inside `wake()` without holding `entries`.
        let mut sleep = StdSleep::on(timer, Instant::now() + Duration::from_millis(100));
        let key = (sleep.deadline, sleep.id);
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(Pin::new(&mut sleep).poll(&mut cx).is_pending());
        assert!(
            timer.lock().entries.contains_key(&key),
            "expected registered entry in the timer entries"
        );

        while let Some(rem) = sleep.deadline.checked_duration_since(Instant::now()) {
            std::thread::sleep(rem.max(Duration::from_millis(1)));
        }
        // Poll sees `Instant::now() >= deadline` before the timer thread pops it.
        assert_eq!(Pin::new(&mut sleep).poll(&mut cx), Poll::Ready(()));
        let present_after_ready = timer.lock().entries.contains_key(&key);
        drop(sleep);
        let present_after_drop = timer.lock().entries.contains_key(&key);

        // Resume background timer thread before `TestTimer` shuts it down.
        release_guard.release();
        drop(blocker);

        assert!(
            !present_after_ready,
            "TO-4: StdSleep returning Poll::Ready must remove its entry from the timer entries"
        );
        assert!(
            !present_after_drop,
            "TO-4: dropping StdSleep after expired poll must not leave a dead entry in the timer entries"
        );
    }
}
