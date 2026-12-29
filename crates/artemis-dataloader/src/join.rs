//! Minimal `std`-only concurrent dispatch tracker for pinned boxed futures.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::lifecycle::{RunDriverAction, RunDriverEvent, RunDriverPhase, run_driver_transition};
use crate::loader::DispatchFuture;

/// Inline capacity for [`ActiveDispatches`] before spilling to a heap `Vec`.
pub(crate) const INLINE_JOIN_CAP: usize = 4;

/// Result of polling all currently active dispatch futures once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WavePass {
    /// Every active dispatch future finished; `ActiveDispatches` has already
    /// transitioned to `Completed` and returns the total keys dispatched.
    AllDone(usize),
    /// At least one wave completed with `n > 0` keys while >=1 wave remains pending.
    Progressed,
    /// No wave completed with `n > 0` keys, >=1 returned `0`, and >=1 remains pending.
    PendingAfterEmptyWave,
    /// Every active wave returned `Poll::Pending` (no completions in this pass).
    PendingQuiet,
}

/// Polls a dynamically-growing collection of `Send` `usize`-returning dispatch
/// futures concurrently and sums their outputs without allocating output vectors.
///
/// Up to [`INLINE_JOIN_CAP`] concurrent futures are stored inline on the stack
/// (avoiding a `Vec` allocation for the common 1–4 concurrent loader wave), and
/// completed slots are reused before spilling to the heap if chained dispatches
/// are appended mid-wave.
///
/// Structural invariant between polls:
/// - `Single` holds exactly one active future.
/// - `Inline` has at least one `Some` slot.
/// - `Spilled` has `!pending.is_empty()`.
/// - `Completed` owns zero futures and is entered atomically on completion or unwind.
pub(crate) enum ActiveDispatches<'a> {
    Single {
        pending: DispatchFuture<'a>,
        total: usize,
    },
    Inline {
        pending: [Option<DispatchFuture<'a>>; INLINE_JOIN_CAP],
        total: usize,
    },
    Spilled {
        pending: Vec<DispatchFuture<'a>>,
        total: usize,
    },
    Completed,
}

impl<'a> ActiveDispatches<'a> {
    #[inline]
    pub(crate) fn single(fut: DispatchFuture<'a>) -> Self {
        Self::Single {
            pending: fut,
            total: 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn inline(pending: [Option<DispatchFuture<'a>>; INLINE_JOIN_CAP]) -> Self {
        debug_assert!(
            pending.iter().any(Option::is_some),
            "ActiveDispatches::inline requires at least one active future"
        );
        Self::Inline { pending, total: 0 }
    }

    #[cfg(test)]
    pub(crate) fn spilled(pending: Vec<DispatchFuture<'a>>) -> Self {
        debug_assert!(
            !pending.is_empty(),
            "ActiveDispatches::spilled requires at least one active future"
        );
        Self::Spilled { pending, total: 0 }
    }

    pub(crate) fn push(&mut self, fut: DispatchFuture<'a>, spill_cap: usize) {
        match self {
            Self::Single { .. } => {
                let Self::Single {
                    pending: existing,
                    total,
                } = std::mem::replace(self, Self::Completed)
                else {
                    unreachable!("matched Single above");
                };
                let mut slots: [Option<DispatchFuture<'a>>; INLINE_JOIN_CAP] =
                    [const { None }; INLINE_JOIN_CAP];
                slots[0] = Some(existing);
                slots[1] = Some(fut);
                *self = Self::Inline {
                    pending: slots,
                    total,
                };
            }
            Self::Inline { pending, total } => {
                if let Some(empty_slot) = pending.iter_mut().find(|slot| slot.is_none()) {
                    *empty_slot = Some(fut);
                    return;
                }
                let mut vec = Vec::with_capacity(spill_cap.max(INLINE_JOIN_CAP + 1));
                for slot in pending.iter_mut() {
                    if let Some(existing) = slot.take() {
                        vec.push(existing);
                    }
                }
                vec.push(fut);
                *self = Self::Spilled {
                    pending: vec,
                    total: *total,
                };
            }
            Self::Spilled { pending, .. } => {
                pending.push(fut);
            }
            Self::Completed => panic!("ActiveDispatches pushed after completion"),
        }
    }

    pub(crate) fn poll_pass(&mut self, cx: &mut Context<'_>) -> WavePass {
        // Move active storage out before polling: if any wave unwinds with a
        // panic and the caller catches it, `self` is already `Completed` and
        // all sibling waves drop immediately during unwind (WD-2).
        let mut state = std::mem::replace(self, Self::Completed);
        if let Self::Single { mut pending, total } = state {
            return match pending.as_mut().poll(cx) {
                Poll::Ready(n) => WavePass::AllDone(total.saturating_add(n)),
                Poll::Pending => {
                    *self = Self::Single { pending, total };
                    WavePass::PendingQuiet
                }
            };
        }
        let mut any_pending = false;
        let mut any_progressed = false;
        let mut saw_empty_wave = false;
        let finished_total = match &mut state {
            Self::Single { .. } => unreachable!("handled above"),
            Self::Inline { pending, total } => {
                for slot in pending.iter_mut() {
                    if let Some(fut) = slot {
                        if let Poll::Ready(n) = fut.as_mut().poll(cx) {
                            *total = total.saturating_add(n);
                            *slot = None;
                            if n > 0 {
                                any_progressed = true;
                            } else {
                                saw_empty_wave = true;
                            }
                        } else {
                            any_pending = true;
                        }
                    }
                }
                *total
            }
            Self::Spilled { pending, total } => {
                let mut i = 0;
                while i < pending.len() {
                    if let Poll::Ready(n) = pending[i].as_mut().poll(cx) {
                        *total = total.saturating_add(n);
                        drop(pending.swap_remove(i));
                        if n > 0 {
                            any_progressed = true;
                        } else {
                            saw_empty_wave = true;
                        }
                    } else {
                        any_pending = true;
                        i += 1;
                    }
                }
                *total
            }
            Self::Completed => panic!("ActiveDispatches polled after completion"),
        };

        if !any_pending {
            // `self` is already `Self::Completed`; drop empty storage and return total.
            return WavePass::AllDone(finished_total);
        }

        // At least one future remains pending: restore `state` and report pass outcome.
        *self = state;
        if any_progressed {
            WavePass::Progressed
        } else if saw_empty_wave {
            WavePass::PendingAfterEmptyWave
        } else {
            WavePass::PendingQuiet
        }
    }
}

/// Internal wave source shared by [`DataLoader::run_with_dispatch`](crate::DataLoader::run_with_dispatch)
/// and [`LoaderRegistry::run_with_dispatch`](crate::LoaderRegistry::run_with_dispatch).
pub(crate) trait WaveSource {
    fn has_pending(&self) -> bool;
    fn collect_pending(&self) -> Option<ActiveDispatches<'_>>;
    fn spawn_pending_into<'a>(&'a self, active: &mut ActiveDispatches<'a>) -> bool;
}

/// Explicit storage state for [`run_with_dispatch`], aligned 1:1 with the
/// between-poll phases of [`RunDriverPhase`].
enum RunStorage<'src, 'fut, F: Future> {
    Idle {
        fut: Pin<&'fut mut F>,
    },
    Dispatching {
        // Declared before `fut` so dropping mid-flight or unwinding drops
        // active dispatch waves (and their `DispatchGuard`s) before `fut`.
        active: ActiveDispatches<'src>,
        fut: Pin<&'fut mut F>,
    },
    Done,
}

impl<F: Future> RunStorage<'_, '_, F> {
    #[inline]
    const fn phase(&self) -> RunDriverPhase {
        match self {
            Self::Idle { .. } => RunDriverPhase::Idle,
            Self::Dispatching { .. } => RunDriverPhase::DispatchingFresh,
            Self::Done => RunDriverPhase::Done,
        }
    }

    #[inline]
    const fn matches_phase(&self, phase: RunDriverPhase) -> bool {
        match self {
            Self::Idle { .. } => matches!(
                phase,
                RunDriverPhase::Idle
                    | RunDriverPhase::IdleAfterEmptyWave
                    | RunDriverPhase::StartingWaves
            ),
            Self::Dispatching { .. } => matches!(
                phase,
                RunDriverPhase::DispatchingFresh
                    | RunDriverPhase::DispatchingFutPolled
                    | RunDriverPhase::DispatchingAfterEmptyWave
                    | RunDriverPhase::SpawningWaves
            ),
            Self::Done => matches!(phase, RunDriverPhase::Done),
        }
    }
}

/// Drive `fut` to completion while concurrently dispatching pending waves from
/// `source` whenever `fut` yields `Pending` with queued keys.
pub(crate) async fn run_with_dispatch<S, F>(source: &S, fut: F) -> F::Output
where
    S: WaveSource + ?Sized,
    F: Future,
{
    let fut = std::pin::pin!(fut);
    let mut storage = RunStorage::Idle { fut };
    std::future::poll_fn(|cx| poll_run_with_dispatch(source, &mut storage, cx)).await
}

#[allow(clippy::too_many_lines)]
fn poll_run_with_dispatch<'src, S, F>(
    source: &'src S,
    storage_slot: &mut RunStorage<'src, '_, F>,
    cx: &mut Context<'_>,
) -> Poll<F::Output>
where
    S: WaveSource + ?Sized,
    F: Future,
{
    // Move storage out before polling: if `fut` or any wave panics and the
    // caller catches the unwind, `*storage_slot` is already `Done` and both
    // active waves and `fut` drop immediately during unwind.
    let mut storage = std::mem::replace(storage_slot, RunStorage::Done);
    let Some((mut phase, mut action)) =
        run_driver_transition(storage.phase(), RunDriverEvent::PollEntered)
    else {
        panic!("run_with_dispatch polled after completion");
    };

    loop {
        debug_assert!(
            storage.matches_phase(phase),
            "RunStorage desynced from RunDriverPhase {phase:?}"
        );
        match action {
            RunDriverAction::PollFut => {
                let poll_res = match &mut storage {
                    RunStorage::Idle { fut } | RunStorage::Dispatching { fut, .. } => {
                        fut.as_mut().poll(cx)
                    }
                    RunStorage::Done => unreachable!("PollFut invalid in Done"),
                };
                match poll_res {
                    Poll::Ready(output) => {
                        let (next_phase, next_action) =
                            run_driver_transition(phase, RunDriverEvent::FutReady)
                                .expect("valid FutReady transition");
                        debug_assert_eq!(
                            (next_phase, next_action),
                            (RunDriverPhase::Done, RunDriverAction::ReturnReady)
                        );
                        drop(storage);
                        return Poll::Ready(output);
                    }
                    Poll::Pending => {
                        let event = if source.has_pending() {
                            RunDriverEvent::FutPendingWithKeys
                        } else {
                            RunDriverEvent::FutPendingIdle
                        };
                        (phase, action) = run_driver_transition(phase, event)
                            .expect("valid FutPending transition");
                    }
                }
            }
            RunDriverAction::PollWaves => {
                let pass = match &mut storage {
                    RunStorage::Dispatching { active, .. } => active.poll_pass(cx),
                    RunStorage::Idle { .. } | RunStorage::Done => {
                        unreachable!("PollWaves only valid in Dispatching")
                    }
                };
                let event = match pass {
                    WavePass::AllDone(total) => {
                        let RunStorage::Dispatching { fut, .. } = storage else {
                            unreachable!("matched Dispatching above");
                        };
                        storage = RunStorage::Idle { fut };
                        if total > 0 {
                            RunDriverEvent::WavesAllDoneNonEmpty
                        } else {
                            RunDriverEvent::WavesAllDoneEmpty
                        }
                    }
                    WavePass::Progressed => RunDriverEvent::WavesProgressed,
                    WavePass::PendingAfterEmptyWave => RunDriverEvent::WavesPendingEmptyOnly,
                    WavePass::PendingQuiet => RunDriverEvent::WavesPendingQuiet,
                };
                (phase, action) =
                    run_driver_transition(phase, event).expect("valid PollWaves transition");
            }
            RunDriverAction::StartWaves => {
                let RunStorage::Idle { fut } = storage else {
                    unreachable!("StartWaves only valid from Idle");
                };
                let event = if let Some(active) = source.collect_pending() {
                    storage = RunStorage::Dispatching { active, fut };
                    RunDriverEvent::WavesCollected
                } else {
                    // Another task drained the pending keys between has_pending() and collect_pending().
                    storage = RunStorage::Idle { fut };
                    RunDriverEvent::WavesDrained
                };
                (phase, action) =
                    run_driver_transition(phase, event).expect("valid StartWaves transition");
            }
            RunDriverAction::SpawnWaves => {
                let RunStorage::Dispatching { active, .. } = &mut storage else {
                    unreachable!("SpawnWaves only valid in Dispatching");
                };
                let event = if source.spawn_pending_into(active) {
                    RunDriverEvent::WavesCollected
                } else {
                    // Another task drained the pending keys between has_pending() and spawn_pending_into().
                    RunDriverEvent::WavesDrained
                };
                (phase, action) =
                    run_driver_transition(phase, event).expect("valid SpawnWaves transition");
            }
            RunDriverAction::CheckPending => {
                let event = if source.has_pending() {
                    RunDriverEvent::PendingKeys
                } else {
                    RunDriverEvent::NoPendingKeys
                };
                (phase, action) =
                    run_driver_transition(phase, event).expect("valid CheckPending transition");
            }
            RunDriverAction::YieldAndWake => {
                debug_assert_eq!(storage.phase(), phase);
                *storage_slot = storage;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            RunDriverAction::ReturnPending => {
                debug_assert_eq!(storage.phase(), phase);
                *storage_slot = storage;
                return Poll::Pending;
            }
            RunDriverAction::ReturnReady => {
                unreachable!("ReturnReady handled directly on Poll::Ready(output)")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Wake, Waker};

    use super::*;

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[derive(Default)]
    struct CountingWake {
        wakes: AtomicUsize,
    }

    impl Wake for CountingWake {
        fn wake(self: Arc<Self>) {
            self.wakes.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.wakes.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// WD-2: A caught panic inside `ActiveDispatches::poll_pass` must drop
    /// sibling waves immediately during unwind and transition to `Completed`.
    #[test]
    fn wd2_active_dispatches_caught_panic_transitions_to_completed_and_drops_siblings() {
        for spilled in [false, true] {
            let sibling_dropped = Arc::new(AtomicBool::new(false));
            let flag = DropFlag(Arc::clone(&sibling_dropped));
            let sibling: DispatchFuture<'static> = Box::pin(async move {
                let _flag = flag;
                std::future::pending::<usize>().await
            });
            let panicker: DispatchFuture<'static> = Box::pin(async {
                panic!("boom in active dispatch");
            });

            let mut active = if spilled {
                ActiveDispatches::spilled(vec![sibling, panicker])
            } else {
                ActiveDispatches::inline([Some(sibling), Some(panicker), None, None])
            };

            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);

            let res = catch_unwind(AssertUnwindSafe(|| active.poll_pass(&mut cx)));
            assert!(res.is_err(), "expected panic from wave (spilled={spilled})");
            assert!(
                sibling_dropped.load(Ordering::SeqCst),
                "WD-2: sibling wave must be dropped immediately during unwind (spilled={spilled})"
            );

            let repoll = catch_unwind(AssertUnwindSafe(|| active.poll_pass(&mut cx)));
            let payload = repoll.expect_err("re-poll after panic must panic on Completed");
            let msg = payload.downcast_ref::<&str>().copied().unwrap_or("");
            assert!(
                msg.contains("ActiveDispatches polled after completion"),
                "WD-2: expected completed panic, got {msg:?} (spilled={spilled})"
            );
        }
    }

    /// WD-2 for `ActiveDispatches::Single`: caught panic transitions to `Completed`
    /// and drops the future; `push` from `Single` promotes to `Inline` cleanly.
    #[test]
    fn wd2_active_dispatches_single_panic_and_promotion_to_inline() {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        // Single future panicking transitions to Completed immediately.
        let panicker: DispatchFuture<'static> = Box::pin(async {
            panic!("boom in single dispatch");
        });
        let mut active = ActiveDispatches::single(panicker);
        assert!(catch_unwind(AssertUnwindSafe(|| active.poll_pass(&mut cx))).is_err());
        let repoll = catch_unwind(AssertUnwindSafe(|| active.poll_pass(&mut cx)));
        let msg = repoll
            .expect_err("re-poll after single panic must panic on Completed")
            .downcast_ref::<&str>()
            .copied()
            .unwrap_or("");
        assert!(msg.contains("ActiveDispatches polled after completion"));

        // Single -> Inline promotion via push preserves both futures and sums totals.
        let mut promoted = ActiveDispatches::single(Box::pin(std::future::ready(3)));
        promoted.push(Box::pin(std::future::ready(7)), 4);
        assert_eq!(promoted.poll_pass(&mut cx), WavePass::AllDone(10));
    }

    #[test]
    fn run_with_dispatch_empty_wave_yields_instead_of_spinning() {
        struct EmptySource {
            spawns: AtomicUsize,
        }

        impl WaveSource for EmptySource {
            fn has_pending(&self) -> bool {
                true
            }

            fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
                self.spawns.fetch_add(1, Ordering::SeqCst);
                Some(ActiveDispatches::single(Box::pin(std::future::ready(0))))
            }

            fn spawn_pending_into<'a>(&'a self, active: &mut ActiveDispatches<'a>) -> bool {
                self.spawns.fetch_add(1, Ordering::SeqCst);
                active.push(Box::pin(std::future::ready(0)), 1);
                true
            }
        }

        let source = EmptySource {
            spawns: AtomicUsize::new(0),
        };
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);

        let fut = std::pin::pin!(std::future::pending::<()>());
        let mut storage = RunStorage::Idle { fut };
        let poll = poll_run_with_dispatch(&source, &mut storage, &mut cx);
        assert_eq!(poll, Poll::Pending);
        assert_eq!(
            source.spawns.load(Ordering::SeqCst),
            1,
            "empty wave must not spin within a single poll"
        );
        assert_eq!(
            wake.wakes.load(Ordering::SeqCst),
            1,
            "empty wave with remaining pending keys must wake task to yield"
        );
    }

    #[test]
    fn run_with_dispatch_panic_drops_siblings_and_marks_done() {
        struct PendingWaveSource {
            wave_dropped: Arc<AtomicBool>,
            pending: AtomicBool,
        }

        impl WaveSource for PendingWaveSource {
            fn has_pending(&self) -> bool {
                self.pending.load(Ordering::SeqCst)
            }

            fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
                self.pending.store(false, Ordering::SeqCst);
                let flag = DropFlag(Arc::clone(&self.wave_dropped));
                Some(ActiveDispatches::single(Box::pin(async move {
                    let _flag = flag;
                    std::future::pending::<usize>().await
                })))
            }

            fn spawn_pending_into<'a>(&'a self, _active: &mut ActiveDispatches<'a>) -> bool {
                false
            }
        }

        let wave_dropped = Arc::new(AtomicBool::new(false));
        let source = PendingWaveSource {
            wave_dropped: Arc::clone(&wave_dropped),
            pending: AtomicBool::new(true),
        };
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let mut poll_count = 0usize;
        let fut = std::pin::pin!(std::future::poll_fn(move |_cx| {
            poll_count += 1;
            if poll_count == 1 {
                Poll::<()>::Pending
            } else {
                panic!("boom in inner future");
            }
        }));
        let mut storage = RunStorage::Idle { fut };

        // First poll starts the pending wave and returns Pending.
        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Pending
        );
        assert!(!wave_dropped.load(Ordering::SeqCst));

        // Second poll polls the wave (still pending), then polls fut which panics.
        let res = catch_unwind(AssertUnwindSafe(|| {
            poll_run_with_dispatch(&source, &mut storage, &mut cx)
        }));
        assert!(res.is_err());
        assert!(
            wave_dropped.load(Ordering::SeqCst),
            "active wave must be dropped immediately on inner future panic"
        );

        let repoll = catch_unwind(AssertUnwindSafe(|| {
            poll_run_with_dispatch(&source, &mut storage, &mut cx)
        }));
        let msg = repoll
            .expect_err("re-poll after panic must panic on Done")
            .downcast_ref::<&str>()
            .copied()
            .unwrap_or("");
        assert!(msg.contains("run_with_dispatch polled after completion"));
    }

    #[test]
    fn run_with_dispatch_fut_ready_drops_in_flight_wave_immediately() {
        struct PendingWaveSource {
            wave_dropped: Arc<AtomicBool>,
            pending: AtomicBool,
        }

        impl WaveSource for PendingWaveSource {
            fn has_pending(&self) -> bool {
                self.pending.load(Ordering::SeqCst)
            }

            fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
                self.pending.store(false, Ordering::SeqCst);
                let flag = DropFlag(Arc::clone(&self.wave_dropped));
                Some(ActiveDispatches::single(Box::pin(async move {
                    let _flag = flag;
                    std::future::pending::<usize>().await
                })))
            }

            fn spawn_pending_into<'a>(&'a self, _active: &mut ActiveDispatches<'a>) -> bool {
                false
            }
        }

        let wave_dropped = Arc::new(AtomicBool::new(false));
        let source = PendingWaveSource {
            wave_dropped: Arc::clone(&wave_dropped),
            pending: AtomicBool::new(true),
        };
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let mut poll_count = 0usize;
        let fut = std::pin::pin!(std::future::poll_fn(move |_cx| {
            poll_count += 1;
            if poll_count == 1 {
                Poll::Pending
            } else {
                Poll::Ready(42usize)
            }
        }));
        let mut storage = RunStorage::Idle { fut };

        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Pending
        );
        assert!(!wave_dropped.load(Ordering::SeqCst));

        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Ready(42)
        );
        assert!(
            wave_dropped.load(Ordering::SeqCst),
            "in-flight wave must be dropped immediately when inner future finishes"
        );
    }

    #[test]
    fn run_with_dispatch_pending_after_empty_wave_yields_instead_of_spinning() {
        struct MixedEmptyAndPendingSource {
            spawns: AtomicUsize,
        }

        impl WaveSource for MixedEmptyAndPendingSource {
            fn has_pending(&self) -> bool {
                true
            }

            fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
                self.spawns.fetch_add(1, Ordering::SeqCst);
                let mut active = ActiveDispatches::single(Box::pin(std::future::pending()));
                active.push(Box::pin(std::future::ready(0)), 2);
                Some(active)
            }

            fn spawn_pending_into<'a>(&'a self, active: &mut ActiveDispatches<'a>) -> bool {
                self.spawns.fetch_add(1, Ordering::SeqCst);
                active.push(Box::pin(std::future::ready(0)), 2);
                true
            }
        }

        let source = MixedEmptyAndPendingSource {
            spawns: AtomicUsize::new(0),
        };
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);

        let fut = std::pin::pin!(std::future::pending::<()>());
        let mut storage = RunStorage::Idle { fut };

        // Poll 1: Idle -> StartWaves (1 pending + 1 empty) -> PendingAfterEmptyWave
        // -> DispatchingAfterEmptyWave -> CheckPending -> YieldAndWake.
        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Pending
        );
        assert_eq!(source.spawns.load(Ordering::SeqCst), 1);
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(storage.phase(), RunDriverPhase::DispatchingFresh);

        // Poll 2: DispatchingFresh -> PollWaves (pending only) -> PollFut -> SpawnWaves
        // (pushes empty wave) -> PendingAfterEmptyWave -> YieldAndWake (still no spin).
        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Pending
        );
        assert_eq!(source.spawns.load(Ordering::SeqCst), 2);
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 2);
        assert_eq!(storage.phase(), RunDriverPhase::DispatchingFresh);
    }

    #[test]
    fn run_with_dispatch_concurrent_drain_between_has_pending_and_collect_parks_cleanly() {
        struct RacingDrainSource {
            allow_first_collect: AtomicBool,
        }

        impl WaveSource for RacingDrainSource {
            fn has_pending(&self) -> bool {
                true
            }

            fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
                if self.allow_first_collect.swap(false, Ordering::SeqCst) {
                    Some(ActiveDispatches::single(Box::pin(std::future::pending())))
                } else {
                    None
                }
            }

            fn spawn_pending_into<'a>(&'a self, _active: &mut ActiveDispatches<'a>) -> bool {
                false
            }
        }

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        // 1. StartWaves sees None (another task drained between has_pending and collect_pending).
        let source_idle = RacingDrainSource {
            allow_first_collect: AtomicBool::new(false),
        };
        let fut1 = std::pin::pin!(std::future::pending::<()>());
        let mut storage1 = RunStorage::Idle { fut: fut1 };
        assert_eq!(
            poll_run_with_dispatch(&source_idle, &mut storage1, &mut cx),
            Poll::Pending
        );
        assert_eq!(storage1.phase(), RunDriverPhase::Idle);

        // 2. SpawnWaves sees false (another task drained between has_pending and spawn_pending_into).
        let source_disp = RacingDrainSource {
            allow_first_collect: AtomicBool::new(true),
        };
        let fut2 = std::pin::pin!(std::future::pending::<()>());
        let mut storage2 = RunStorage::Idle { fut: fut2 };
        assert_eq!(
            poll_run_with_dispatch(&source_disp, &mut storage2, &mut cx),
            Poll::Pending
        );
        assert_eq!(storage2.phase(), RunDriverPhase::DispatchingFresh);
    }

    #[test]
    fn run_with_dispatch_start_waves_concurrent_drain_completes_after_wake() {
        use std::sync::Mutex;

        struct StartDrainSource {
            pending: AtomicBool,
            fut_ready: Arc<AtomicBool>,
        }
        impl WaveSource for StartDrainSource {
            fn has_pending(&self) -> bool {
                self.pending.load(Ordering::SeqCst)
            }
            fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
                self.pending.store(false, Ordering::SeqCst);
                None
            }
            fn spawn_pending_into<'a>(&'a self, _active: &mut ActiveDispatches<'a>) -> bool {
                false
            }
        }

        let fut_ready = Arc::new(AtomicBool::new(false));
        let source = StartDrainSource {
            pending: AtomicBool::new(true),
            fut_ready: Arc::clone(&fut_ready),
        };
        let waker_slot: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
        let waker_slot_fut = Arc::clone(&waker_slot);
        let fut_ready_poll = Arc::clone(&fut_ready);
        let fut = std::pin::pin!(std::future::poll_fn(move |cx| {
            if fut_ready_poll.load(Ordering::SeqCst) {
                Poll::Ready(42usize)
            } else {
                *waker_slot_fut.lock().unwrap() = Some(cx.waker().clone());
                Poll::Pending
            }
        }));

        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        let mut storage = RunStorage::Idle { fut };

        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Pending
        );
        assert_eq!(storage.phase(), RunDriverPhase::Idle);

        // External drainer finishes and wakes the parked future.
        source.fut_ready.store(true, Ordering::SeqCst);
        waker_slot.lock().unwrap().take().unwrap().wake();
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 1);

        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Ready(42)
        );
        assert_eq!(storage.phase(), RunDriverPhase::Done);
    }

    #[test]
    fn run_with_dispatch_spawn_waves_concurrent_drain_completes_after_wake() {
        use std::sync::Mutex;

        struct SpawnDrainSource {
            pending: Arc<AtomicBool>,
            wave1_ready: Arc<AtomicBool>,
            wave1_waker: Arc<Mutex<Option<Waker>>>,
        }
        impl WaveSource for SpawnDrainSource {
            fn has_pending(&self) -> bool {
                self.pending.load(Ordering::SeqCst)
            }
            fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
                self.pending.store(false, Ordering::SeqCst);
                let gate = Arc::clone(&self.wave1_ready);
                let waker_slot = Arc::clone(&self.wave1_waker);
                Some(ActiveDispatches::single(Box::pin(std::future::poll_fn(
                    move |cx| {
                        if gate.load(Ordering::SeqCst) {
                            Poll::Ready(1)
                        } else {
                            *waker_slot.lock().unwrap() = Some(cx.waker().clone());
                            Poll::Pending
                        }
                    },
                ))))
            }
            fn spawn_pending_into<'a>(&'a self, _active: &mut ActiveDispatches<'a>) -> bool {
                self.pending.store(false, Ordering::SeqCst);
                false
            }
        }

        let pending = Arc::new(AtomicBool::new(true));
        let wave1_ready = Arc::new(AtomicBool::new(false));
        let wave2_drained_ready = Arc::new(AtomicBool::new(false));
        let wave1_waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
        let drained_waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
        let source = SpawnDrainSource {
            pending: Arc::clone(&pending),
            wave1_ready: Arc::clone(&wave1_ready),
            wave1_waker: Arc::clone(&wave1_waker),
        };
        let poll_num = AtomicUsize::new(0);
        let pending_fut = Arc::clone(&pending);
        let w1 = Arc::clone(&wave1_ready);
        let w2 = Arc::clone(&wave2_drained_ready);
        let drained_waker_fut = Arc::clone(&drained_waker);
        let fut = std::pin::pin!(std::future::poll_fn(move |cx| {
            let n = poll_num.fetch_add(1, Ordering::SeqCst);
            if n == 1 {
                // On poll 2 (from DispatchingFresh -> PollFut), queue a second key.
                pending_fut.store(true, Ordering::SeqCst);
            }
            if w1.load(Ordering::SeqCst) && w2.load(Ordering::SeqCst) {
                Poll::Ready(99usize)
            } else {
                *drained_waker_fut.lock().unwrap() = Some(cx.waker().clone());
                Poll::Pending
            }
        }));

        // Each poll uses its own waker so stale registrations cannot pass.
        let first_wake = Arc::new(CountingWake::default());
        let first_waker = Waker::from(Arc::clone(&first_wake));
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        let mut storage = RunStorage::Idle { fut };

        // Poll 1: StartWaves collects Wave 1 (pending) -> parks in DispatchingFresh.
        assert_eq!(
            poll_run_with_dispatch(
                &source,
                &mut storage,
                &mut Context::from_waker(&first_waker)
            ),
            Poll::Pending
        );
        assert_eq!(storage.phase(), RunDriverPhase::DispatchingFresh);

        // Poll 2: PollWaves (Wave 1 pending) -> PollFut queues key 2 -> SpawnWaves sees
        // concurrent drain (false) -> transitions via WavesDrained to DispatchingFresh!
        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Pending
        );
        assert_eq!(storage.phase(), RunDriverPhase::DispatchingFresh);

        // `WavesDrained` parks without waking itself, so both the live wave and `fut`
        // must hold Poll 2's waker.
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 0);
        wave2_drained_ready.store(true, Ordering::SeqCst);
        drained_waker.lock().unwrap().take().unwrap().wake();
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 1);
        wave1_ready.store(true, Ordering::SeqCst);
        wave1_waker.lock().unwrap().take().unwrap().wake();
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 2);
        assert_eq!(first_wake.wakes.load(Ordering::SeqCst), 0);
        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Ready(99)
        );
        assert_eq!(storage.phase(), RunDriverPhase::Done);
    }

    #[test]
    fn run_with_dispatch_panic_in_start_and_spawn_waves_drops_active_and_marks_done() {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        // Case 1: panic inside collect_pending() (StartWaves) leaves storage Done.
        {
            struct PanicOnCollect;
            impl WaveSource for PanicOnCollect {
                fn has_pending(&self) -> bool {
                    true
                }
                fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
                    panic!("boom in collect_pending");
                }
                fn spawn_pending_into<'a>(&'a self, _active: &mut ActiveDispatches<'a>) -> bool {
                    false
                }
            }

            let fut = std::pin::pin!(std::future::pending::<()>());
            let mut storage = RunStorage::Idle { fut };
            assert!(
                catch_unwind(AssertUnwindSafe(|| {
                    poll_run_with_dispatch(&PanicOnCollect, &mut storage, &mut cx)
                }))
                .is_err()
            );
            assert_eq!(storage.phase(), RunDriverPhase::Done);
            let repoll = catch_unwind(AssertUnwindSafe(|| {
                poll_run_with_dispatch(&PanicOnCollect, &mut storage, &mut cx)
            }));
            let msg = repoll
                .expect_err("re-poll after StartWaves panic must panic on Done")
                .downcast_ref::<&str>()
                .copied()
                .unwrap_or("");
            assert!(msg.contains("run_with_dispatch polled after completion"));
        }

        // Case 2: panic inside spawn_pending_into() (SpawnWaves) drops active sibling wave
        // immediately during unwind and leaves storage Done.
        {
            struct PanicOnSpawn {
                wave_dropped: Arc<AtomicBool>,
            }
            impl WaveSource for PanicOnSpawn {
                fn has_pending(&self) -> bool {
                    true
                }
                fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
                    let flag = DropFlag(Arc::clone(&self.wave_dropped));
                    Some(ActiveDispatches::single(Box::pin(async move {
                        let _flag = flag;
                        std::future::pending::<usize>().await
                    })))
                }
                fn spawn_pending_into<'a>(&'a self, _active: &mut ActiveDispatches<'a>) -> bool {
                    panic!("boom in spawn_pending_into");
                }
            }

            let wave_dropped = Arc::new(AtomicBool::new(false));
            let source = PanicOnSpawn {
                wave_dropped: Arc::clone(&wave_dropped),
            };
            let fut = std::pin::pin!(std::future::pending::<()>());
            let mut storage = RunStorage::Idle { fut };

            // Poll 1: StartWaves collects pending wave -> PollWaves -> PendingQuiet ->
            // CheckPending (has_pending = true) -> SpawnWaves -> panics!
            assert!(
                catch_unwind(AssertUnwindSafe(|| {
                    poll_run_with_dispatch(&source, &mut storage, &mut cx)
                }))
                .is_err()
            );
            assert!(
                wave_dropped.load(Ordering::SeqCst),
                "active wave must be dropped immediately when SpawnWaves panics"
            );
            assert_eq!(storage.phase(), RunDriverPhase::Done);
            let repoll = catch_unwind(AssertUnwindSafe(|| {
                poll_run_with_dispatch(&source, &mut storage, &mut cx)
            }));
            let msg = repoll
                .expect_err("re-poll after SpawnWaves panic must panic on Done")
                .downcast_ref::<&str>()
                .copied()
                .unwrap_or("");
            assert!(msg.contains("run_with_dispatch polled after completion"));
        }
    }

    #[test]
    fn run_with_dispatch_dispatching_after_empty_wave_check_pending_yields_then_completes() {
        // Exercises the exact path:
        // Idle -> StartWaves (1 pending + 1 empty wave) -> PollWaves (PendingEmptyOnly)
        // -> DispatchingAfterEmptyWave (CheckPending) -> YieldAndWake
        // -> next poll finishes cleanly once Wave 1 resolves!
        struct EmptyThenResolveSource {
            spawns: AtomicUsize,
            pending: AtomicBool,
            wave1_ready: Arc<AtomicBool>,
        }
        impl WaveSource for EmptyThenResolveSource {
            fn has_pending(&self) -> bool {
                self.pending.load(Ordering::SeqCst)
            }
            fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
                self.spawns.fetch_add(1, Ordering::SeqCst);
                let gate = Arc::clone(&self.wave1_ready);
                let mut active =
                    ActiveDispatches::single(Box::pin(std::future::poll_fn(move |_cx| {
                        if gate.load(Ordering::SeqCst) {
                            Poll::Ready(1)
                        } else {
                            Poll::Pending
                        }
                    })));
                active.push(Box::pin(std::future::ready(0)), 2);
                Some(active)
            }
            fn spawn_pending_into<'a>(&'a self, _active: &mut ActiveDispatches<'a>) -> bool {
                false
            }
        }

        let wave1_ready = Arc::new(AtomicBool::new(false));
        let source = EmptyThenResolveSource {
            spawns: AtomicUsize::new(0),
            pending: AtomicBool::new(true),
            wave1_ready: Arc::clone(&wave1_ready),
        };
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);

        let gate_fut = Arc::clone(&wave1_ready);
        let fut = std::pin::pin!(std::future::poll_fn(move |_cx| {
            if gate_fut.load(Ordering::SeqCst) {
                Poll::Ready(7usize)
            } else {
                Poll::Pending
            }
        }));
        let mut storage = RunStorage::Idle { fut };

        // Poll 1 hits DispatchingFutPolled -> WavesPendingEmptyOnly ->
        // DispatchingAfterEmptyWave -> CheckPending -> PendingKeys -> YieldAndWake.
        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Pending
        );
        assert_eq!(source.spawns.load(Ordering::SeqCst), 1);
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(storage.phase(), RunDriverPhase::DispatchingFresh);

        // Now clear the phantom pending flag and resolve Wave 1 -> completes!
        source.pending.store(false, Ordering::SeqCst);
        wave1_ready.store(true, Ordering::SeqCst);
        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Ready(7)
        );
        assert_eq!(storage.phase(), RunDriverPhase::Done);
    }

    #[test]
    fn run_with_dispatch_mixed_empty_and_progressing_pass_polls_fut_without_yielding() {
        // One pass finishes an empty wave and an `n > 0` wave while a third stays
        // pending: progress wins over the empty wave, so `fut` is re-polled in the
        // same `poll()` instead of taking the `YieldAndWake` path.
        struct MixedSource {
            pending: AtomicBool,
            published: Arc<AtomicBool>,
        }
        impl WaveSource for MixedSource {
            fn has_pending(&self) -> bool {
                self.pending.load(Ordering::SeqCst)
            }
            fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
                self.pending.store(false, Ordering::SeqCst);
                let published = Arc::clone(&self.published);
                let mut active = ActiveDispatches::single(Box::pin(std::future::ready(0)));
                active.push(
                    Box::pin(async move {
                        published.store(true, Ordering::SeqCst);
                        1
                    }),
                    3,
                );
                active.push(Box::pin(std::future::pending()), 3);
                Some(active)
            }
            fn spawn_pending_into<'a>(&'a self, _active: &mut ActiveDispatches<'a>) -> bool {
                false
            }
        }

        let published = Arc::new(AtomicBool::new(false));
        let source = MixedSource {
            pending: AtomicBool::new(true),
            published: Arc::clone(&published),
        };
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        let fut = std::pin::pin!(std::future::poll_fn(move |_cx| {
            if published.load(Ordering::SeqCst) {
                Poll::Ready(5usize)
            } else {
                Poll::Pending
            }
        }));
        let mut storage = RunStorage::Idle { fut };

        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Ready(5)
        );
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 0);
        assert_eq!(storage.phase(), RunDriverPhase::Done);
    }
}
