//! Minimal `std`-only concurrent dispatch tracker for pinned boxed futures.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::lifecycle::{
    RunDriverAction, RunDriverEvent, RunDriverPhase, WaveAction, WaveEvent, WavePhase,
    run_driver_transition, wave_transition,
};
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

/// Active wave collection driven by [`poll_wave_loop`] (implemented by
/// [`ActiveDispatches`] for [`LoaderRegistry::dispatch_all`] and by
/// `LoaderWaves` for [`DataLoader::dispatch`]).
pub(crate) trait WaveActive {
    fn poll_pass(&mut self, cx: &mut Context<'_>) -> WavePass;
}

impl WaveActive for ActiveDispatches<'_> {
    #[inline]
    fn poll_pass(&mut self, cx: &mut Context<'_>) -> WavePass {
        ActiveDispatches::poll_pass(self, cx)
    }
}

/// Shared state-machine driver for [`DataLoader::dispatch`] and
/// [`LoaderRegistry::dispatch_all`] (`spec/WaveDispatch.tla`).
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn poll_wave_loop<A: WaveActive>(
    active: &mut A,
    has_pending: impl Fn() -> bool,
    mut spawn_chained: impl FnMut(&mut A) -> bool,
    cx: &mut Context<'_>,
) -> Poll<usize> {
    let (mut phase, mut action) =
        wave_transition(WavePhase::Polling, WaveEvent::PollEntered).expect("valid PollEntered");
    loop {
        match action {
            WaveAction::PollPass => match active.poll_pass(cx) {
                WavePass::AllDone(total) => {
                    let (next, act) =
                        wave_transition(phase, WaveEvent::PassAllDone).expect("valid PassAllDone");
                    debug_assert_eq!((next, act), (WavePhase::Done, WaveAction::ReturnReady));
                    return Poll::Ready(total);
                }
                WavePass::Progressed => {
                    (phase, action) = wave_transition(phase, WaveEvent::PassProgressed)
                        .expect("valid PassProgressed");
                }
                WavePass::PendingAfterEmptyWave => {
                    (phase, action) = wave_transition(phase, WaveEvent::PassEmptyOnly)
                        .expect("valid PassEmptyOnly");
                }
                WavePass::PendingQuiet => {
                    (phase, action) =
                        wave_transition(phase, WaveEvent::PassQuiet).expect("valid PassQuiet");
                }
            },
            WaveAction::CheckPending => {
                let event = if has_pending() {
                    WaveEvent::PendingKeys
                } else {
                    WaveEvent::NoPendingKeys
                };
                (phase, action) =
                    wave_transition(phase, event).expect("valid CheckPending transition");
            }
            WaveAction::SpawnChained => {
                if spawn_chained(active) {
                    action = WaveAction::PollPass;
                } else {
                    return Poll::Pending;
                }
            }
            WaveAction::YieldAndWake => {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            WaveAction::ReturnPending => return Poll::Pending,
            WaveAction::ReturnReady => {
                unreachable!("ReturnReady handled directly on WavePass::AllDone")
            }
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
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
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

    type CollectFn = Box<dyn Fn() -> Option<ActiveDispatches<'static>>>;
    type SpawnFn = Box<dyn Fn(&mut ActiveDispatches<'_>) -> bool>;

    /// Parameterized mock [`WaveSource`] replacing per-test structs.
    struct MockWaveSource {
        has_pending: Box<dyn Fn() -> bool>,
        collect: CollectFn,
        spawn: SpawnFn,
    }

    impl MockWaveSource {
        fn new(
            has_pending: impl Fn() -> bool + 'static,
            collect: impl Fn() -> Option<ActiveDispatches<'static>> + 'static,
            spawn: impl Fn(&mut ActiveDispatches<'_>) -> bool + 'static,
        ) -> Self {
            Self {
                has_pending: Box::new(has_pending),
                collect: Box::new(collect),
                spawn: Box::new(spawn),
            }
        }

        fn single_pending(wave_dropped: Arc<AtomicBool>) -> Self {
            let pending = AtomicBool::new(true);
            Self::new(
                move || pending.load(Ordering::SeqCst),
                move || {
                    let flag = DropFlag(Arc::clone(&wave_dropped));
                    Some(ActiveDispatches::single(Box::pin(async move {
                        let _flag = flag;
                        std::future::pending::<usize>().await
                    })))
                },
                |_| false,
            )
        }
    }

    impl WaveSource for MockWaveSource {
        fn has_pending(&self) -> bool {
            (self.has_pending)()
        }

        fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
            (self.collect)()
        }

        fn spawn_pending_into<'a>(&'a self, active: &mut ActiveDispatches<'a>) -> bool {
            (self.spawn)(active)
        }
    }

    fn pending_with_drop(dropped: &Arc<AtomicBool>) -> DispatchFuture<'static> {
        let flag = DropFlag(Arc::clone(dropped));
        Box::pin(async move {
            let _flag = flag;
            std::future::pending::<usize>().await
        })
    }

    /// WD-2: A caught panic inside `ActiveDispatches::poll_pass` (Single,
    /// Inline, Spilled) must drop sibling waves immediately during unwind and
    /// transition to `Completed`; `push` from `Single` promotes to `Inline`.
    #[test]
    fn wd2_active_dispatches_panic_drops_siblings_and_single_promotes() {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        for mode in 0..3u8 {
            let sibling_dropped = Arc::new(AtomicBool::new(false));
            let panicker: DispatchFuture<'static> = Box::pin(async {
                panic!("boom in active dispatch");
            });
            let mut active = match mode {
                0 => ActiveDispatches::single(panicker),
                1 => ActiveDispatches::inline([
                    Some(pending_with_drop(&sibling_dropped)),
                    Some(panicker),
                    None,
                    None,
                ]),
                _ => ActiveDispatches::spilled(vec![pending_with_drop(&sibling_dropped), panicker]),
            };

            assert!(catch_unwind(AssertUnwindSafe(|| active.poll_pass(&mut cx))).is_err());
            if mode > 0 {
                assert!(
                    sibling_dropped.load(Ordering::SeqCst),
                    "WD-2: sibling wave must drop immediately during unwind (mode={mode})"
                );
            }
            let msg = catch_unwind(AssertUnwindSafe(|| active.poll_pass(&mut cx)))
                .expect_err("re-poll after panic must panic on Completed")
                .downcast_ref::<&str>()
                .copied()
                .unwrap_or("");
            assert!(msg.contains("ActiveDispatches polled after completion"));
        }

        let mut promoted = ActiveDispatches::single(Box::pin(std::future::ready(3)));
        promoted.push(Box::pin(std::future::ready(7)), 4);
        assert_eq!(promoted.poll_pass(&mut cx), WavePass::AllDone(10));
    }

    #[test]
    fn run_with_dispatch_empty_waves_yield_instead_of_spinning() {
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);

        // 1. Pure empty wave (Ready(0)) while pending stays true yields once.
        let spawns = Arc::new(AtomicUsize::new(0));
        let s1 = Arc::clone(&spawns);
        let s2 = Arc::clone(&spawns);
        let source = MockWaveSource::new(
            || true,
            move || {
                s1.fetch_add(1, Ordering::SeqCst);
                Some(ActiveDispatches::single(Box::pin(std::future::ready(0))))
            },
            move |active| {
                s2.fetch_add(1, Ordering::SeqCst);
                active.push(Box::pin(std::future::ready(0)), 1);
                true
            },
        );
        let fut = std::pin::pin!(std::future::pending::<()>());
        let mut storage = RunStorage::Idle { fut };
        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Pending
        );
        assert_eq!(spawns.load(Ordering::SeqCst), 1);
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 1);

        // 2. Mixed pending + empty wave yields on both StartWaves and SpawnWaves,
        //    then completes once pending clears and wave resolves.
        let spawns = Arc::new(AtomicUsize::new(0));
        let pending = Arc::new(AtomicBool::new(true));
        let wave_ready = Arc::new(AtomicBool::new(false));
        let (p_has, s_c, s_s, w_c) = (
            Arc::clone(&pending),
            Arc::clone(&spawns),
            Arc::clone(&spawns),
            Arc::clone(&wave_ready),
        );
        let mixed_source = MockWaveSource::new(
            move || p_has.load(Ordering::SeqCst),
            move || {
                s_c.fetch_add(1, Ordering::SeqCst);
                let gate = Arc::clone(&w_c);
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
            },
            move |active| {
                s_s.fetch_add(1, Ordering::SeqCst);
                active.push(Box::pin(std::future::ready(0)), 2);
                true
            },
        );
        let gate_fut = Arc::clone(&wave_ready);
        let fut = std::pin::pin!(std::future::poll_fn(move |_cx| {
            if gate_fut.load(Ordering::SeqCst) {
                Poll::Ready(7usize)
            } else {
                Poll::Pending
            }
        }));
        let mut storage = RunStorage::Idle { fut };

        assert_eq!(
            poll_run_with_dispatch(&mixed_source, &mut storage, &mut cx),
            Poll::Pending
        );
        assert_eq!(spawns.load(Ordering::SeqCst), 1);
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 2);
        assert_eq!(storage.phase(), RunDriverPhase::DispatchingFresh);

        assert_eq!(
            poll_run_with_dispatch(&mixed_source, &mut storage, &mut cx),
            Poll::Pending
        );
        assert_eq!(spawns.load(Ordering::SeqCst), 2);
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 3);
        assert_eq!(storage.phase(), RunDriverPhase::DispatchingFresh);

        pending.store(false, Ordering::SeqCst);
        wave_ready.store(true, Ordering::SeqCst);
        assert_eq!(
            poll_run_with_dispatch(&mixed_source, &mut storage, &mut cx),
            Poll::Ready(7)
        );
        assert_eq!(storage.phase(), RunDriverPhase::Done);
    }

    #[test]
    fn run_with_dispatch_drops_in_flight_wave_on_fut_ready_or_panic() {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        for should_panic in [false, true] {
            let wave_dropped = Arc::new(AtomicBool::new(false));
            let source = MockWaveSource::single_pending(Arc::clone(&wave_dropped));
            let mut poll_count = 0usize;
            let fut = std::pin::pin!(std::future::poll_fn(move |_cx| {
                poll_count += 1;
                if poll_count == 1 {
                    Poll::Pending
                } else if should_panic {
                    panic!("boom in inner future");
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

            if should_panic {
                assert!(
                    catch_unwind(AssertUnwindSafe(|| {
                        poll_run_with_dispatch(&source, &mut storage, &mut cx)
                    }))
                    .is_err()
                );
                assert!(wave_dropped.load(Ordering::SeqCst));
                let msg = catch_unwind(AssertUnwindSafe(|| {
                    poll_run_with_dispatch(&source, &mut storage, &mut cx)
                }))
                .expect_err("re-poll after panic must panic on Done")
                .downcast_ref::<&str>()
                .copied()
                .unwrap_or("");
                assert!(msg.contains("run_with_dispatch polled after completion"));
            } else {
                assert_eq!(
                    poll_run_with_dispatch(&source, &mut storage, &mut cx),
                    Poll::Ready(42)
                );
                assert!(wave_dropped.load(Ordering::SeqCst));
            }
        }
    }

    #[test]
    fn run_with_dispatch_start_waves_concurrent_drain_completes_after_wake() {
        let pending = Arc::new(AtomicBool::new(true));
        let fut_ready = Arc::new(AtomicBool::new(false));
        let p_has = Arc::clone(&pending);
        let p_col = Arc::clone(&pending);
        let source = MockWaveSource::new(
            move || p_has.load(Ordering::SeqCst),
            move || {
                p_col.store(false, Ordering::SeqCst);
                None
            },
            |_| false,
        );
        let waker_slot: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
        let ws = Arc::clone(&waker_slot);
        let fr = Arc::clone(&fut_ready);
        let fut = std::pin::pin!(std::future::poll_fn(move |cx| {
            if fr.load(Ordering::SeqCst) {
                Poll::Ready(42usize)
            } else {
                *ws.lock().unwrap() = Some(cx.waker().clone());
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

        fut_ready.store(true, Ordering::SeqCst);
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
        let pending = Arc::new(AtomicBool::new(true));
        let wave1_ready = Arc::new(AtomicBool::new(false));
        let wave2_drained_ready = Arc::new(AtomicBool::new(false));
        let wave1_waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
        let drained_waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));

        let (p_has, p_col, p_sp, w1_c, w1_wk) = (
            Arc::clone(&pending),
            Arc::clone(&pending),
            Arc::clone(&pending),
            Arc::clone(&wave1_ready),
            Arc::clone(&wave1_waker),
        );
        let source = MockWaveSource::new(
            move || p_has.load(Ordering::SeqCst),
            move || {
                p_col.store(false, Ordering::SeqCst);
                let gate = Arc::clone(&w1_c);
                let slot = Arc::clone(&w1_wk);
                Some(ActiveDispatches::single(Box::pin(std::future::poll_fn(
                    move |cx| {
                        if gate.load(Ordering::SeqCst) {
                            Poll::Ready(1)
                        } else {
                            *slot.lock().unwrap() = Some(cx.waker().clone());
                            Poll::Pending
                        }
                    },
                ))))
            },
            move |_| {
                p_sp.store(false, Ordering::SeqCst);
                false
            },
        );

        let poll_num = AtomicUsize::new(0);
        let (p_fut, w1, w2, d_wk) = (
            Arc::clone(&pending),
            Arc::clone(&wave1_ready),
            Arc::clone(&wave2_drained_ready),
            Arc::clone(&drained_waker),
        );
        let fut = std::pin::pin!(std::future::poll_fn(move |cx| {
            if poll_num.fetch_add(1, Ordering::SeqCst) == 1 {
                p_fut.store(true, Ordering::SeqCst);
            }
            if w1.load(Ordering::SeqCst) && w2.load(Ordering::SeqCst) {
                Poll::Ready(99usize)
            } else {
                *d_wk.lock().unwrap() = Some(cx.waker().clone());
                Poll::Pending
            }
        }));

        let first_wake = Arc::new(CountingWake::default());
        let first_waker = Waker::from(Arc::clone(&first_wake));
        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        let mut storage = RunStorage::Idle { fut };

        assert_eq!(
            poll_run_with_dispatch(
                &source,
                &mut storage,
                &mut Context::from_waker(&first_waker)
            ),
            Poll::Pending
        );
        assert_eq!(storage.phase(), RunDriverPhase::DispatchingFresh);

        assert_eq!(
            poll_run_with_dispatch(&source, &mut storage, &mut cx),
            Poll::Pending
        );
        assert_eq!(storage.phase(), RunDriverPhase::DispatchingFresh);
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 0);

        wave2_drained_ready.store(true, Ordering::SeqCst);
        drained_waker.lock().unwrap().take().unwrap().wake();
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

        // Case 1: panic inside collect_pending (StartWaves).
        let panic_collect =
            MockWaveSource::new(|| true, || panic!("boom in collect_pending"), |_| false);
        let fut = std::pin::pin!(std::future::pending::<()>());
        let mut storage = RunStorage::Idle { fut };
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                poll_run_with_dispatch(&panic_collect, &mut storage, &mut cx)
            }))
            .is_err()
        );
        assert_eq!(storage.phase(), RunDriverPhase::Done);
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                poll_run_with_dispatch(&panic_collect, &mut storage, &mut cx)
            }))
            .is_err()
        );

        // Case 2: panic inside spawn_pending_into (SpawnWaves) drops active sibling wave.
        let wave_dropped = Arc::new(AtomicBool::new(false));
        let wd = Arc::clone(&wave_dropped);
        let panic_spawn = MockWaveSource::new(
            || true,
            move || Some(ActiveDispatches::single(pending_with_drop(&wd))),
            |_| panic!("boom in spawn_pending_into"),
        );
        let fut = std::pin::pin!(std::future::pending::<()>());
        let mut storage = RunStorage::Idle { fut };
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                poll_run_with_dispatch(&panic_spawn, &mut storage, &mut cx)
            }))
            .is_err()
        );
        assert!(wave_dropped.load(Ordering::SeqCst));
        assert_eq!(storage.phase(), RunDriverPhase::Done);
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                poll_run_with_dispatch(&panic_spawn, &mut storage, &mut cx)
            }))
            .is_err()
        );
    }

    #[test]
    fn run_with_dispatch_mixed_empty_and_progressing_pass_polls_fut_without_yielding() {
        let pending = Arc::new(AtomicBool::new(true));
        let published = Arc::new(AtomicBool::new(false));
        let (p_has, p_col, pub_c) = (
            Arc::clone(&pending),
            Arc::clone(&pending),
            Arc::clone(&published),
        );
        let source = MockWaveSource::new(
            move || p_has.load(Ordering::SeqCst),
            move || {
                p_col.store(false, Ordering::SeqCst);
                let flag = Arc::clone(&pub_c);
                let mut active = ActiveDispatches::single(Box::pin(std::future::ready(0)));
                active.push(
                    Box::pin(async move {
                        flag.store(true, Ordering::SeqCst);
                        1
                    }),
                    3,
                );
                active.push(Box::pin(std::future::pending()), 3);
                Some(active)
            },
            |_| false,
        );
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
