//! Explicit lifecycle state machine for composing two [`BatchDispatcher`]s
//! ([`CompositeDispatcher`]) and adapting [`LoaderRegistry`] to
//! [`BatchDispatcher`] ([`LoaderRegistryDispatcher`]).
//!
//! # State Machine Design (`spec/CompositeDispatcher.tla`)
//!
//! When a request carries **both** server-registered dataloaders
//! ([`crate::scope::RequestScope`]) and a request-attached
//! [`BatchDispatcher`] (such as a [`LoaderRegistry`]),
//! [`compose_dispatchers`] wraps them in a [`CompositeDispatcher`]. When only
//! one (or neither) is present, zero boxing or indirection is added.
//!
//! ## States ([`CompositePhase`])
//! - `BothPending`: both `first` and `second` dispatch wave futures are active.
//! - `FirstPending`: `second` finished with `completed_count`; only `first` remains.
//! - `SecondPending`: `first` finished with `completed_count`; only `second` remains.
//! - `Done`: terminal state owning zero live futures (also used as unwind sentinel).
//!
//! ## Events ([`CompositeEvent`])
//! - `PollEntered`: caller entered `Future::poll`.
//! - `BothReady`: both children finished during a `BothPending` poll pass.
//! - `FirstReadySecondPending`: `first` finished and `second` yielded `Pending`.
//! - `SecondReadyFirstPending`: `second` finished and `first` yielded `Pending`.
//! - `FirstOnlyReady`: `first` finished while in `FirstPending`.
//! - `SecondOnlyReady`: `second` finished while in `SecondPending`.
//! - `StillPending`: every polled child returned `Poll::Pending`.
//!
//! ## Invariants
//! - `Done` is absorbing for completion; `PollEntered` in `Done` traps.
//! - Ownership of the active state moves onto the poll stack via
//!   `std::mem::replace(this, Self::Done)` *before* polling either child, so a
//!   panic unwind leaves `self` in `Done` and immediately drops every active
//!   child future.
//! - Once one child resolves, its future is dropped immediately on transition
//!   to `FirstPending` / `SecondPending`, never polled again.
//! - Dispatched key counts saturate cleanly on sum (`saturating_add`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use artemis_core::{BatchDispatcher, BoxFuture};
use artemis_dataloader::LoaderRegistry;

use crate::scope::RequestScope;

/// Thin [`BatchDispatcher`] adapter wrapping an `Arc<LoaderRegistry>`.
pub(crate) struct LoaderRegistryDispatcher(pub(crate) Arc<LoaderRegistry>);

impl BatchDispatcher for LoaderRegistryDispatcher {
    #[inline]
    fn has_pending(&self) -> bool {
        self.0.has_pending()
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(self.0.dispatch_all())
    }
}

/// Compose an optional server [`RequestScope`] with an optional request-attached
/// [`BatchDispatcher`] without allocating or adding indirection when at most
/// one is present.
#[inline]
pub(crate) fn compose_dispatchers(
    scope: Option<Arc<RequestScope>>,
    extra: Option<Arc<dyn BatchDispatcher>>,
) -> Option<Arc<dyn BatchDispatcher>> {
    match (scope, extra) {
        (None, None) => None,
        (Some(scope), None) => Some(scope),
        (None, Some(extra)) => Some(extra),
        (Some(scope), Some(extra)) => Some(Arc::new(CompositeDispatcher::new(scope, extra))),
    }
}

/// Attach `next` onto an optional dispatcher slot, composing via
/// [`CompositeDispatcher`] if another dispatcher is already attached.
#[inline]
pub(crate) fn attach_dispatcher(
    slot: &mut Option<Arc<dyn BatchDispatcher>>,
    next: Arc<dyn BatchDispatcher>,
) {
    match slot.take() {
        None => *slot = Some(next),
        Some(existing) => *slot = Some(Arc::new(CompositeDispatcher::new(existing, next))),
    }
}

/// Combines two [`BatchDispatcher`]s so both participate in the same executor
/// batch-dispatch wave concurrently.
///
/// When only one child has pending keys, [`BatchDispatcher::dispatch`] returns
/// that child's future directly without allocating a `CompositeDispatchFuture`.
pub struct CompositeDispatcher {
    first: Arc<dyn BatchDispatcher>,
    second: Arc<dyn BatchDispatcher>,
}

impl std::fmt::Debug for CompositeDispatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompositeDispatcher")
            .field("has_pending", &self.has_pending())
            .field("is_active", &self.is_active())
            .finish_non_exhaustive()
    }
}

impl CompositeDispatcher {
    /// Create a dispatcher that checks and dispatches `first` and `second`
    /// concurrently within each wave.
    pub fn new(first: Arc<dyn BatchDispatcher>, second: Arc<dyn BatchDispatcher>) -> Self {
        Self { first, second }
    }
}

impl BatchDispatcher for CompositeDispatcher {
    #[inline]
    fn has_pending(&self) -> bool {
        self.first.has_pending() || self.second.has_pending()
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        match (self.first.has_pending(), self.second.has_pending()) {
            (false, false) => Box::pin(std::future::ready(0)),
            (true, false) => self.first.dispatch(),
            (false, true) => self.second.dispatch(),
            (true, true) => Box::pin(CompositeDispatchFuture::new(
                self.first.dispatch(),
                self.second.dispatch(),
            )),
        }
    }

    #[inline]
    fn is_active(&self) -> bool {
        self.first.is_active() || self.second.is_active()
    }
}

/// Explicit lifecycle phase of [`CompositeDispatchFuture`] (`Phases` in
/// `spec/CompositeDispatcher.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompositePhase {
    /// Both child dispatch futures are still pending.
    BothPending,
    /// `second` completed; only `first` remains pending.
    FirstPending,
    /// `first` completed; only `second` remains pending.
    SecondPending,
    /// Terminal state owning no child futures.
    Done,
}

/// Events advancing [`CompositeDispatchFuture`] (`Events` in
/// `spec/CompositeDispatcher.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompositeEvent {
    /// Caller entered `Future::poll`.
    PollEntered,
    /// Both children resolved during a `BothPending` poll pass.
    BothReady,
    /// `first` resolved and `second` yielded `Pending` during `BothPending`.
    FirstReadySecondPending,
    /// `second` resolved and `first` yielded `Pending` during `BothPending`.
    SecondReadyFirstPending,
    /// `first` resolved while in `FirstPending`.
    FirstOnlyReady,
    /// `second` resolved while in `SecondPending`.
    SecondOnlyReady,
    /// Every polled child yielded `Poll::Pending`.
    StillPending,
}

/// Prescribed transition effect (`Actions` in `spec/CompositeDispatcher.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompositeAction {
    /// Poll both child futures.
    PollBoth,
    /// Poll only `first`.
    PollFirst,
    /// Poll only `second`.
    PollSecond,
    /// Drop `second` and store `FirstPending`.
    TransitionFirstPending,
    /// Drop `first` and store `SecondPending`.
    TransitionSecondPending,
    /// Keep `self` in `Done` and return `Poll::Ready(total)`.
    FinishReady,
    /// Restore active state and return `Poll::Pending`.
    KeepPending,
    /// Panic: future was polled after completion or unwind.
    Trap,
}

/// Pure transition table for [`CompositeDispatchFuture`]
/// (`Transition` in `spec/CompositeDispatcher.tla`).
#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn composite_transition(
    phase: CompositePhase,
    event: CompositeEvent,
) -> Option<(CompositePhase, CompositeAction)> {
    use CompositeAction as A;
    use CompositeEvent as E;
    use CompositePhase as P;

    match phase {
        P::BothPending => match event {
            E::PollEntered => Some((P::BothPending, A::PollBoth)),
            E::BothReady => Some((P::Done, A::FinishReady)),
            E::FirstReadySecondPending => Some((P::SecondPending, A::TransitionSecondPending)),
            E::SecondReadyFirstPending => Some((P::FirstPending, A::TransitionFirstPending)),
            E::StillPending => Some((P::BothPending, A::KeepPending)),
            E::FirstOnlyReady | E::SecondOnlyReady => None,
        },
        P::FirstPending => match event {
            E::PollEntered => Some((P::FirstPending, A::PollFirst)),
            E::FirstOnlyReady => Some((P::Done, A::FinishReady)),
            E::StillPending => Some((P::FirstPending, A::KeepPending)),
            E::BothReady
            | E::FirstReadySecondPending
            | E::SecondReadyFirstPending
            | E::SecondOnlyReady => None,
        },
        P::SecondPending => match event {
            E::PollEntered => Some((P::SecondPending, A::PollSecond)),
            E::SecondOnlyReady => Some((P::Done, A::FinishReady)),
            E::StillPending => Some((P::SecondPending, A::KeepPending)),
            E::BothReady
            | E::FirstReadySecondPending
            | E::SecondReadyFirstPending
            | E::FirstOnlyReady => None,
        },
        P::Done => match event {
            E::PollEntered => Some((P::Done, A::Trap)),
            E::BothReady
            | E::FirstReadySecondPending
            | E::SecondReadyFirstPending
            | E::FirstOnlyReady
            | E::SecondOnlyReady
            | E::StillPending => None,
        },
    }
}

/// Polls two [`BatchDispatcher::dispatch`] futures concurrently and returns the
/// saturating sum of their dispatched key counts.
pub(crate) enum CompositeDispatchFuture<'a> {
    BothPending {
        first: BoxFuture<'a, usize>,
        second: BoxFuture<'a, usize>,
    },
    FirstPending {
        first: BoxFuture<'a, usize>,
        completed_count: usize,
    },
    SecondPending {
        second: BoxFuture<'a, usize>,
        completed_count: usize,
    },
    Done,
}

impl<'a> CompositeDispatchFuture<'a> {
    #[inline]
    pub(crate) const fn new(first: BoxFuture<'a, usize>, second: BoxFuture<'a, usize>) -> Self {
        Self::BothPending { first, second }
    }

    #[inline]
    const fn phase(&self) -> CompositePhase {
        match self {
            Self::BothPending { .. } => CompositePhase::BothPending,
            Self::FirstPending { .. } => CompositePhase::FirstPending,
            Self::SecondPending { .. } => CompositePhase::SecondPending,
            Self::Done => CompositePhase::Done,
        }
    }

    #[inline]
    fn poll_both(
        entered_phase: CompositePhase,
        mut first: BoxFuture<'a, usize>,
        mut second: BoxFuture<'a, usize>,
        cx: &mut Context<'_>,
    ) -> (Self, Poll<usize>) {
        match (first.as_mut().poll(cx), second.as_mut().poll(cx)) {
            (Poll::Ready(a), Poll::Ready(b)) => {
                debug_assert_eq!(
                    composite_transition(entered_phase, CompositeEvent::BothReady),
                    Some((CompositePhase::Done, CompositeAction::FinishReady))
                );
                (Self::Done, Poll::Ready(a.saturating_add(b)))
            }
            (Poll::Ready(a), Poll::Pending) => {
                debug_assert_eq!(
                    composite_transition(entered_phase, CompositeEvent::FirstReadySecondPending),
                    Some((
                        CompositePhase::SecondPending,
                        CompositeAction::TransitionSecondPending
                    ))
                );
                drop(first);
                (
                    Self::SecondPending {
                        second,
                        completed_count: a,
                    },
                    Poll::Pending,
                )
            }
            (Poll::Pending, Poll::Ready(b)) => {
                debug_assert_eq!(
                    composite_transition(entered_phase, CompositeEvent::SecondReadyFirstPending),
                    Some((
                        CompositePhase::FirstPending,
                        CompositeAction::TransitionFirstPending
                    ))
                );
                drop(second);
                (
                    Self::FirstPending {
                        first,
                        completed_count: b,
                    },
                    Poll::Pending,
                )
            }
            (Poll::Pending, Poll::Pending) => {
                debug_assert_eq!(
                    composite_transition(entered_phase, CompositeEvent::StillPending),
                    Some((CompositePhase::BothPending, CompositeAction::KeepPending))
                );
                (Self::BothPending { first, second }, Poll::Pending)
            }
        }
    }
}

impl Future for CompositeDispatchFuture<'_> {
    type Output = usize;

    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        // Move active state out before polling either child so any panic unwind
        // leaves `self` in `Done` and drops every remaining future immediately.
        let prev = std::mem::replace(this, Self::Done);
        let phase = prev.phase();
        let Some((entered_phase, action)) =
            composite_transition(phase, CompositeEvent::PollEntered)
        else {
            unreachable!("invalid PollEntered for {phase:?}");
        };
        match action {
            CompositeAction::Trap => panic!("CompositeDispatchFuture polled after completion"),
            CompositeAction::PollBoth => {
                let Self::BothPending { first, second } = prev else {
                    unreachable!("PollBoth requires BothPending state");
                };
                let (next, poll) = Self::poll_both(entered_phase, first, second, cx);
                *this = next;
                poll
            }
            CompositeAction::PollFirst => {
                let Self::FirstPending {
                    mut first,
                    completed_count,
                } = prev
                else {
                    unreachable!("PollFirst requires FirstPending state");
                };
                match first.as_mut().poll(cx) {
                    Poll::Ready(a) => {
                        debug_assert_eq!(
                            composite_transition(entered_phase, CompositeEvent::FirstOnlyReady),
                            Some((CompositePhase::Done, CompositeAction::FinishReady))
                        );
                        Poll::Ready(completed_count.saturating_add(a))
                    }
                    Poll::Pending => {
                        debug_assert_eq!(
                            composite_transition(entered_phase, CompositeEvent::StillPending),
                            Some((CompositePhase::FirstPending, CompositeAction::KeepPending))
                        );
                        *this = Self::FirstPending {
                            first,
                            completed_count,
                        };
                        Poll::Pending
                    }
                }
            }
            CompositeAction::PollSecond => {
                let Self::SecondPending {
                    mut second,
                    completed_count,
                } = prev
                else {
                    unreachable!("PollSecond requires SecondPending state");
                };
                match second.as_mut().poll(cx) {
                    Poll::Ready(b) => {
                        debug_assert_eq!(
                            composite_transition(entered_phase, CompositeEvent::SecondOnlyReady),
                            Some((CompositePhase::Done, CompositeAction::FinishReady))
                        );
                        Poll::Ready(completed_count.saturating_add(b))
                    }
                    Poll::Pending => {
                        debug_assert_eq!(
                            composite_transition(entered_phase, CompositeEvent::StillPending),
                            Some((CompositePhase::SecondPending, CompositeAction::KeepPending))
                        );
                        *this = Self::SecondPending {
                            second,
                            completed_count,
                        };
                        Poll::Pending
                    }
                }
            }
            CompositeAction::TransitionFirstPending
            | CompositeAction::TransitionSecondPending
            | CompositeAction::FinishReady
            | CompositeAction::KeepPending => {
                unreachable!("unexpected action on PollEntered: {action:?}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::Waker;

    use super::*;

    fn noop_waker() -> &'static Waker {
        Waker::noop()
    }

    struct ScriptedFuture {
        polls: usize,
        ready_at: usize,
        value: usize,
        panic_at: Option<usize>,
        dropped: Option<Arc<AtomicBool>>,
    }

    impl ScriptedFuture {
        fn ready(value: usize) -> BoxFuture<'static, usize> {
            Box::pin(Self {
                polls: 0,
                ready_at: 1,
                value,
                panic_at: None,
                dropped: None,
            })
        }

        fn after_polls(ready_at: usize, value: usize) -> BoxFuture<'static, usize> {
            Box::pin(Self {
                polls: 0,
                ready_at,
                value,
                panic_at: None,
                dropped: None,
            })
        }

        fn panic_on(panic_at: usize, dropped: Arc<AtomicBool>) -> BoxFuture<'static, usize> {
            Box::pin(Self {
                polls: 0,
                ready_at: usize::MAX,
                value: 0,
                panic_at: Some(panic_at),
                dropped: Some(dropped),
            })
        }

        fn pending_tracking(dropped: Arc<AtomicBool>) -> BoxFuture<'static, usize> {
            Box::pin(Self {
                polls: 0,
                ready_at: usize::MAX,
                value: 0,
                panic_at: None,
                dropped: Some(dropped),
            })
        }
    }

    impl Future for ScriptedFuture {
        type Output = usize;

        fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            self.polls += 1;
            assert!(self.panic_at != Some(self.polls), "scripted child panic");
            if self.polls >= self.ready_at {
                Poll::Ready(self.value)
            } else {
                Poll::Pending
            }
        }
    }

    impl Drop for ScriptedFuture {
        fn drop(&mut self) {
            if let Some(dropped) = &self.dropped {
                dropped.store(true, Ordering::SeqCst);
            }
        }
    }

    struct StubDispatcher {
        pending: bool,
        active: bool,
        value: usize,
        dispatches: Arc<AtomicUsize>,
    }

    impl BatchDispatcher for StubDispatcher {
        fn has_pending(&self) -> bool {
            self.pending
        }

        fn dispatch(&self) -> BoxFuture<'_, usize> {
            self.dispatches.fetch_add(1, Ordering::SeqCst);
            ScriptedFuture::ready(self.value)
        }

        fn is_active(&self) -> bool {
            self.active
        }
    }

    #[test]
    fn transition_table_matches_all_phase_event_pairs() {
        use CompositeAction as A;
        use CompositeEvent as E;
        use CompositePhase as P;

        let phases = [P::BothPending, P::FirstPending, P::SecondPending, P::Done];
        let events = [
            E::PollEntered,
            E::BothReady,
            E::FirstReadySecondPending,
            E::SecondReadyFirstPending,
            E::FirstOnlyReady,
            E::SecondOnlyReady,
            E::StillPending,
        ];

        for phase in phases {
            for event in events {
                let expected = match (phase, event) {
                    (P::BothPending, E::PollEntered) => Some((P::BothPending, A::PollBoth)),
                    (P::BothPending, E::BothReady)
                    | (P::FirstPending, E::FirstOnlyReady)
                    | (P::SecondPending, E::SecondOnlyReady) => Some((P::Done, A::FinishReady)),
                    (P::BothPending, E::FirstReadySecondPending) => {
                        Some((P::SecondPending, A::TransitionSecondPending))
                    }
                    (P::BothPending, E::SecondReadyFirstPending) => {
                        Some((P::FirstPending, A::TransitionFirstPending))
                    }
                    (P::BothPending, E::StillPending) => Some((P::BothPending, A::KeepPending)),
                    (P::FirstPending, E::PollEntered) => Some((P::FirstPending, A::PollFirst)),
                    (P::FirstPending, E::StillPending) => Some((P::FirstPending, A::KeepPending)),
                    (P::SecondPending, E::PollEntered) => Some((P::SecondPending, A::PollSecond)),
                    (P::SecondPending, E::StillPending) => Some((P::SecondPending, A::KeepPending)),
                    (P::Done, E::PollEntered) => Some((P::Done, A::Trap)),
                    _ => None,
                };
                assert_eq!(
                    composite_transition(phase, event),
                    expected,
                    "mismatch for ({phase:?}, {event:?})"
                );
            }
        }
    }

    #[test]
    fn composite_future_both_ready_and_saturating_sum() {
        let mut cx = Context::from_waker(noop_waker());
        let mut fut = CompositeDispatchFuture::new(
            ScriptedFuture::ready(usize::MAX - 1),
            ScriptedFuture::ready(10),
        );
        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Ready(usize::MAX));
        assert_eq!(fut.phase(), CompositePhase::Done);

        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut).poll(&mut cx);
        }));
        assert!(panicked.is_err(), "polling after completion must trap");
    }

    #[test]
    fn composite_future_staggered_first_then_second_and_second_then_first() {
        let mut cx = Context::from_waker(noop_waker());

        let mut first_fast = CompositeDispatchFuture::new(
            ScriptedFuture::after_polls(1, 3),
            ScriptedFuture::after_polls(3, 5),
        );
        assert_eq!(Pin::new(&mut first_fast).poll(&mut cx), Poll::Pending);
        assert_eq!(first_fast.phase(), CompositePhase::SecondPending);
        assert_eq!(Pin::new(&mut first_fast).poll(&mut cx), Poll::Pending);
        assert_eq!(first_fast.phase(), CompositePhase::SecondPending);
        assert_eq!(Pin::new(&mut first_fast).poll(&mut cx), Poll::Ready(8));
        assert_eq!(first_fast.phase(), CompositePhase::Done);

        let mut second_fast = CompositeDispatchFuture::new(
            ScriptedFuture::after_polls(3, 7),
            ScriptedFuture::after_polls(1, 4),
        );
        assert_eq!(Pin::new(&mut second_fast).poll(&mut cx), Poll::Pending);
        assert_eq!(second_fast.phase(), CompositePhase::FirstPending);
        assert_eq!(Pin::new(&mut second_fast).poll(&mut cx), Poll::Pending);
        assert_eq!(second_fast.phase(), CompositePhase::FirstPending);
        assert_eq!(Pin::new(&mut second_fast).poll(&mut cx), Poll::Ready(11));
        assert_eq!(second_fast.phase(), CompositePhase::Done);
    }

    #[test]
    fn composite_future_both_pending_then_finish() {
        let mut cx = Context::from_waker(noop_waker());

        let mut fut = CompositeDispatchFuture::new(
            ScriptedFuture::after_polls(2, 2),
            ScriptedFuture::after_polls(2, 9),
        );
        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending);
        assert_eq!(fut.phase(), CompositePhase::BothPending);
        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Ready(11));
        assert_eq!(fut.phase(), CompositePhase::Done);
    }

    #[test]
    fn composite_future_panic_unwind_transitions_to_done_and_drops_children() {
        let mut cx = Context::from_waker(noop_waker());

        let first_dropped = Arc::new(AtomicBool::new(false));
        let second_dropped = Arc::new(AtomicBool::new(false));
        let mut fut = CompositeDispatchFuture::new(
            ScriptedFuture::panic_on(1, Arc::clone(&first_dropped)),
            ScriptedFuture::pending_tracking(Arc::clone(&second_dropped)),
        );
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut).poll(&mut cx);
        }));
        assert!(panicked.is_err());
        assert_eq!(fut.phase(), CompositePhase::Done);
        assert!(first_dropped.load(Ordering::SeqCst));
        assert!(second_dropped.load(Ordering::SeqCst));

        let repoll = catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut).poll(&mut cx);
        }));
        assert!(repoll.is_err(), "repoll after panic must trap");
    }

    #[test]
    fn composite_future_second_panic_and_drop_mid_await() {
        let mut cx = Context::from_waker(noop_waker());

        let first_dropped = Arc::new(AtomicBool::new(false));
        let second_dropped = Arc::new(AtomicBool::new(false));
        let mut fut = CompositeDispatchFuture::new(
            ScriptedFuture::pending_tracking(Arc::clone(&first_dropped)),
            ScriptedFuture::panic_on(2, Arc::clone(&second_dropped)),
        );
        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending);
        assert!(!first_dropped.load(Ordering::SeqCst));
        assert!(!second_dropped.load(Ordering::SeqCst));

        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut).poll(&mut cx);
        }));
        assert!(panicked.is_err());
        assert_eq!(fut.phase(), CompositePhase::Done);
        assert!(first_dropped.load(Ordering::SeqCst));
        assert!(second_dropped.load(Ordering::SeqCst));

        let d1 = Arc::new(AtomicBool::new(false));
        let d2 = Arc::new(AtomicBool::new(false));
        let mut dropped_fut = CompositeDispatchFuture::new(
            ScriptedFuture::pending_tracking(Arc::clone(&d1)),
            ScriptedFuture::pending_tracking(Arc::clone(&d2)),
        );
        assert_eq!(Pin::new(&mut dropped_fut).poll(&mut cx), Poll::Pending);
        drop(dropped_fut);
        assert!(d1.load(Ordering::SeqCst));
        assert!(d2.load(Ordering::SeqCst));
    }

    #[test]
    fn composite_dispatcher_skips_idle_child_and_aggregates_flags() {
        let first_calls = Arc::new(AtomicUsize::new(0));
        let second_calls = Arc::new(AtomicUsize::new(0));
        let disp = CompositeDispatcher::new(
            Arc::new(StubDispatcher {
                pending: true,
                active: false,
                value: 4,
                dispatches: Arc::clone(&first_calls),
            }),
            Arc::new(StubDispatcher {
                pending: false,
                active: true,
                value: 9,
                dispatches: Arc::clone(&second_calls),
            }),
        );
        assert!(disp.has_pending());
        assert!(disp.is_active());
        assert_eq!(artemis_test::block_on(disp.dispatch()), 4);
        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 0);

        let idle = CompositeDispatcher::new(
            Arc::new(StubDispatcher {
                pending: false,
                active: false,
                value: 1,
                dispatches: Arc::clone(&first_calls),
            }),
            Arc::new(StubDispatcher {
                pending: false,
                active: false,
                value: 2,
                dispatches: Arc::clone(&second_calls),
            }),
        );
        assert!(!idle.has_pending());
        assert!(!idle.is_active());
        assert_eq!(artemis_test::block_on(idle.dispatch()), 0);
        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 0);
    }
}
