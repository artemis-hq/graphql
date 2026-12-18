//! Executor-driven batch dispatch hooks for `artemis-dataloader` and concurrent
//! future combinators (runtime-agnostic, zero external dependencies).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use crate::resolver::BoxFuture;
use crate::timeout::Cancellation;

/// Hook implemented by request-scoped batch dispatchers (such as
/// `artemis_dataloader::LoaderRegistry`) so the GraphQL executor can fire
/// batched loads whenever the current frontier of resolvers yields.
///
/// `artemis-core` intentionally does not depend on `artemis-dataloader`; any
/// batching layer can implement this trait with a thin adapter.
pub trait BatchDispatcher: Send + Sync {
    /// Return `true` if at least one registered loader has queued keys waiting
    /// to be dispatched.
    fn has_pending(&self) -> bool;

    /// Dispatch a single wave across all pending loaders, returning the total
    /// number of keys dispatched.
    ///
    /// Implementations should drain the pending keys queued before this call so
    /// [`BatchDispatcher::has_pending`] becomes `false` unless a running loader
    /// wave enqueues new keys (chained or re-entrant loads), which
    /// `DispatchDriver` will dispatch concurrently in follow-up waves.
    fn dispatch(&self) -> BoxFuture<'_, usize>;

    /// Return `true` if this dispatcher may still receive batches.
    ///
    /// Defaults to `true`. After `CreateSourceEventStream` completes, a
    /// subscription's response stream only drives the request's dispatcher
    /// while waiting on the source if `is_active()` is `true`; returning
    /// `false` lets lazy loader scopes avoid wrapping every source poll in a
    /// `DispatchDriver` and release unused subscription-level scope state when
    /// the subscribe resolver took no loader.
    #[inline]
    fn is_active(&self) -> bool {
        true
    }
}

// ---------------------------------------------------------------------------
// JoinAll: explicit two-phase concurrent fan-out combinator
// ---------------------------------------------------------------------------

/// Polls a vector of boxed futures concurrently and collects their outputs in
/// original input order.
///
/// On every poll, all unfinished children are polled before returning
/// [`Poll::Pending`], guaranteeing that every concurrent GraphQL resolver at
/// the current execution depth has had a chance to enqueue its `DataLoader` keys
/// before [`DispatchDriver`] triggers a batch dispatch wave.
pub(crate) struct JoinAll<F: Future + ?Sized> {
    state: JoinAllState<F>,
}

enum JoinAllState<F: Future + ?Sized> {
    /// One or more child futures have not yet been collected.
    ///
    /// Invariant: `remaining == slots.iter().filter(|s| matches!(s, JoinSlot::Pending(_))).count()`.
    Polling {
        slots: Vec<JoinSlot<F>>,
        remaining: usize,
    },
    /// Outputs have been extracted and returned from [`Future::poll`].
    Done,
}

enum JoinSlot<F: Future + ?Sized> {
    Pending(Pin<Box<F>>),
    Ready(F::Output),
}

impl<F: Future + ?Sized> Unpin for JoinAll<F> {}

impl<F: Future + ?Sized> JoinAll<F> {
    pub(crate) fn new(futures: Vec<Pin<Box<F>>>) -> Self {
        let remaining = futures.len();
        let slots = futures.into_iter().map(JoinSlot::Pending).collect();
        Self {
            state: JoinAllState::Polling { slots, remaining },
        }
    }
}

impl<F: Future + ?Sized> Future for JoinAll<F> {
    type Output = Vec<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().poll_with(cx, |_, _| {})
    }
}

impl<F: Future + ?Sized> JoinAll<F> {
    /// [`Future::poll`], also calling `on_ready(index, &output)` for each
    /// child in the poll that completes it (so per-child work, such as a
    /// field's `on_field_end`, happens when that child finishes, not when the
    /// last one does).
    pub(crate) fn poll_with(
        &mut self,
        cx: &mut Context<'_>,
        mut on_ready: impl FnMut(usize, &F::Output),
    ) -> Poll<Vec<F::Output>> {
        // Move `Polling` out before polling children: if any child panics and
        // the unwind is caught, `self.state` is already `Done` and all sibling
        // child futures drop immediately during unwind.
        let mut state = std::mem::replace(&mut self.state, JoinAllState::Done);
        match &mut state {
            JoinAllState::Done => panic!("JoinAll polled after completion"),
            JoinAllState::Polling { slots, remaining } => {
                if *remaining > 0 {
                    for (i, slot) in slots.iter_mut().enumerate() {
                        if let JoinSlot::Pending(fut) = slot
                            && let Poll::Ready(val) = fut.as_mut().poll(cx)
                        {
                            on_ready(i, &val);
                            *slot = JoinSlot::Ready(val);
                            *remaining -= 1;
                        }
                    }
                }

                if *remaining > 0 {
                    self.state = state;
                    return Poll::Pending;
                }
            }
        }

        // All slots are Ready: `self.state` is already `Done`; consume `slots` by value.
        match state {
            JoinAllState::Polling { slots, remaining } => {
                debug_assert_eq!(remaining, 0);
                let out = slots
                    .into_iter()
                    .map(|slot| match slot {
                        JoinSlot::Ready(v) => v,
                        JoinSlot::Pending(_) => {
                            unreachable!("all slots are Ready when remaining == 0")
                        }
                    })
                    .collect();
                Poll::Ready(out)
            }
            JoinAllState::Done => unreachable!("checked above"),
        }
    }
}

// ---------------------------------------------------------------------------
// DispatchDriver: explicit state machine (model-checked in spec/DispatchDriver.tla)
// ---------------------------------------------------------------------------

/// Explicit lifecycle phase of [`DispatchDriver`].
///
/// The pure transition table [`driver_transition`] is model-checked by
/// `crates/artemis-core/spec/DispatchDriver.tla` and pinned to it by
/// [`tests::driver_transition_agrees_with_spec_on_every_pair`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DriverPhase {
    /// Ready to poll the inner execution tree (no dispatch wave in flight).
    PollingInner,
    /// A `dispatcher.dispatch()` wave future is currently in flight and must
    /// finish before the inner execution tree is polled again.
    Dispatching,
    /// A dispatch wave completed with `0` keys during the current `poll()`
    /// call. If the inner tree remains `Pending` while `has_pending()` is still
    /// `true`, the driver yields and re-schedules itself via `wake_by_ref()`
    /// rather than spinning or parking without a waker.
    PollingAfterEmptyWave,
    /// Execution finished (`inner` returned `Poll::Ready`).
    Done,
}

/// Events observed by [`DispatchDriver::poll`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DriverEvent {
    /// A fresh `Future::poll()` call began (resets any per-poll empty-wave guard).
    PollEntered,
    /// The active dispatch wave returned `Poll::Pending`.
    DispatchPending,
    /// The active dispatch wave returned `Poll::Ready(n)` with `n > 0`.
    DispatchReadyNonEmpty,
    /// The active dispatch wave returned `Poll::Ready(0)`.
    DispatchReadyEmpty,
    /// The inner execution future returned `Poll::Ready(output)`.
    InnerReady,
    /// The inner execution future returned `Poll::Pending` with `has_pending() == true`.
    InnerPendingWithQueuedKeys,
    /// The inner execution future returned `Poll::Pending` with `has_pending() == false`.
    InnerPendingIdle,
}

/// Effect performed by [`DispatchDriver::poll`] after a transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DriverAction {
    /// Poll the active dispatch future.
    PollDispatch,
    /// Poll the inner execution future.
    PollInner,
    /// Create and poll a new `dispatcher.dispatch()` future.
    StartDispatch,
    /// Call `cx.waker().wake_by_ref()` and return `Poll::Pending`.
    YieldAndWake,
    /// Return `Poll::Pending` (task relies on armed wakers).
    ReturnPending,
    /// Return `Poll::Ready(output)`.
    ReturnReady,
}

/// Pure transition function for [`DispatchDriver`].
///
/// Returns `None` for `(phase, event)` pairs that cannot occur under normal
/// execution (for example, polling after `Done`, or receiving a dispatch result
/// when no dispatch wave is active).
pub(crate) const fn driver_transition(
    phase: DriverPhase,
    event: DriverEvent,
) -> Option<(DriverPhase, DriverAction)> {
    use DriverAction as A;
    use DriverEvent as E;
    use DriverPhase as P;

    match (phase, event) {
        // Fresh poll() entry: dispatch in flight takes priority; otherwise poll inner
        // with a clean empty-wave guard.
        (P::PollingInner | P::PollingAfterEmptyWave, E::PollEntered) => {
            Some((P::PollingInner, A::PollInner))
        }
        (P::Dispatching, E::PollEntered) => Some((P::Dispatching, A::PollDispatch)),

        // Outcomes of polling the active dispatch future.
        (P::Dispatching, E::DispatchPending) => Some((P::Dispatching, A::ReturnPending)),
        (P::Dispatching, E::DispatchReadyNonEmpty) => Some((P::PollingInner, A::PollInner)),
        (P::Dispatching, E::DispatchReadyEmpty) => Some((P::PollingAfterEmptyWave, A::PollInner)),

        // Outcomes of polling the inner execution future.
        (P::PollingInner | P::PollingAfterEmptyWave, E::InnerReady) => {
            Some((P::Done, A::ReturnReady))
        }
        (P::PollingInner, E::InnerPendingWithQueuedKeys) => {
            Some((P::Dispatching, A::StartDispatch))
        }
        (P::PollingAfterEmptyWave, E::InnerPendingWithQueuedKeys) => {
            Some((P::PollingInner, A::YieldAndWake))
        }
        (P::PollingInner | P::PollingAfterEmptyWave, E::InnerPendingIdle) => {
            Some((P::PollingInner, A::ReturnPending))
        }

        // Impossible / invalid transitions (e.g. events in Done, or mismatched polls).
        (P::Done, _)
        | (
            P::PollingInner | P::PollingAfterEmptyWave,
            E::DispatchPending | E::DispatchReadyNonEmpty | E::DispatchReadyEmpty,
        )
        | (P::Dispatching, E::InnerReady | E::InnerPendingWithQueuedKeys | E::InnerPendingIdle) => {
            None
        }
    }
}

/// Drives an execution future while automatically invoking a [`BatchDispatcher`]
/// whenever the execution tree reaches quiescence (`Poll::Pending`) with queued
/// keys.
///
/// Because [`JoinAll`] polls every active sibling field and list element before
/// yielding `Pending`, all keys enqueued across the entire execution frontier
/// are coalesced into a single `dispatcher.dispatch()` wave.
pub(crate) struct DispatchDriver<F> {
    dispatcher: Arc<dyn BatchDispatcher>,
    cancellation: Option<Cancellation>,
    storage: DriverStorage<F>,
}

enum DriverStorage<F> {
    PollingInner {
        inner: F,
        after_empty_wave: bool,
    },
    Dispatching {
        // Declared before `inner` so unwinding drops sibling dispatch waves first.
        active_dispatch: ChainedDispatch,
        inner: F,
    },
    Done,
}

impl<F> DriverStorage<F> {
    const fn phase(&self) -> DriverPhase {
        match self {
            Self::PollingInner {
                after_empty_wave: false,
                ..
            } => DriverPhase::PollingInner,
            Self::PollingInner {
                after_empty_wave: true,
                ..
            } => DriverPhase::PollingAfterEmptyWave,
            Self::Dispatching { .. } => DriverPhase::Dispatching,
            Self::Done => DriverPhase::Done,
        }
    }
}

impl<F> Unpin for DispatchDriver<F> {}

impl<F: Future + Unpin> DispatchDriver<F> {
    pub(crate) fn new(inner: F, dispatcher: Arc<dyn BatchDispatcher>) -> Self {
        Self {
            dispatcher,
            cancellation: None,
            storage: DriverStorage::PollingInner {
                inner,
                after_empty_wave: false,
            },
        }
    }

    pub(crate) fn with_cancellation(mut self, cancellation: Option<Cancellation>) -> Self {
        self.cancellation = cancellation;
        self
    }
}

fn dispatch_owned(dispatcher: Arc<dyn BatchDispatcher>) -> BoxFuture<'static, usize> {
    Box::pin(async move { dispatcher.dispatch().await })
}

// ---------------------------------------------------------------------------
// ChainedDispatch: explicit wave-loop state machine
// (model-checked in spec/DispatchDriver.tla)
// ---------------------------------------------------------------------------

/// Explicit lifecycle phase of the chained wave-dispatch loop ([`ChainedDispatch`]).
///
/// The pure transition table [`wave_transition`] is model-checked in
/// `crates/artemis-core/spec/DispatchDriver.tla` and pinned to it by
/// [`tests::wave_transition_agrees_with_spec_on_every_pair`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WavePhase {
    /// Ready to poll active waves and spawn a chained follow-up wave if keys
    /// are pending.
    Polling,
    /// An empty (`Ready(0)`) wave finished during the latest pass without any
    /// non-empty (`Ready(n > 0)`) wave progressing. If pending keys remain,
    /// yield via `wake_by_ref()` instead of spinning.
    AfterEmptyWave,
    /// All active waves completed (or unwound via panic); owns no futures.
    Done,
}

/// Events observed by [`ChainedDispatch::poll_chained`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaveEvent {
    /// A fresh `poll_chained` call entered (clears any prior `AfterEmptyWave` guard).
    PollEntered,
    /// A poll pass completed every active wave (no waves remain pending).
    PassAllDone,
    /// At least one wave returned `Ready(n > 0)` while >=1 wave remains pending.
    /// Clears `AfterEmptyWave` so newly queued chained keys dispatch immediately.
    PassProgressed,
    /// No wave returned `Ready(n > 0)`, >=1 returned `Ready(0)`, and >=1 remains pending.
    PassEmptyOnly,
    /// Every active wave returned `Poll::Pending` (no wave finished in this pass).
    PassQuiet,
    /// Uncancelled pending keys exist on the dispatcher (`!cancelled && has_pending()`).
    PendingKeys,
    /// No uncancelled pending keys exist (`cancelled || !has_pending()`).
    NoPendingKeys,
}

/// Side effect prescribed by [`wave_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaveAction {
    /// Poll all active waves once.
    PollPass,
    /// Inspect `!cancelled && dispatcher.has_pending()` to decide next step.
    CheckPending,
    /// Spawn a new chained wave and immediately run another poll pass.
    SpawnChained,
    /// Call `cx.waker().wake_by_ref()` and return `Poll::Pending`.
    YieldAndWake,
    /// Return `Poll::Pending` (relying on armed wakers, or outer timeout on cancel).
    ReturnPending,
    /// Return `Poll::Ready(total)`.
    ReturnReady,
}

/// Pure transition table for [`ChainedDispatch`] (21 `(WavePhase, WaveEvent)` pairs).
///
/// Mirrors `WaveTransition(p, ev)` in `crates/artemis-core/spec/DispatchDriver.tla`.
pub(crate) const fn wave_transition(
    phase: WavePhase,
    event: WaveEvent,
) -> Option<(WavePhase, WaveAction)> {
    use WaveAction as A;
    use WaveEvent as E;
    use WavePhase as P;

    match (phase, event) {
        (P::Polling | P::AfterEmptyWave, E::PollEntered | E::PassProgressed) => {
            Some((P::Polling, A::PollPass))
        }
        (P::Polling | P::AfterEmptyWave, E::PassAllDone) => Some((P::Done, A::ReturnReady)),
        (P::Polling | P::AfterEmptyWave, E::PassEmptyOnly) => {
            Some((P::AfterEmptyWave, A::CheckPending))
        }
        (P::Polling | P::AfterEmptyWave, E::PassQuiet) => Some((phase, A::CheckPending)),
        (P::Polling, E::PendingKeys) => Some((P::Polling, A::SpawnChained)),
        (P::AfterEmptyWave, E::PendingKeys) => Some((P::Polling, A::YieldAndWake)),
        (P::Polling | P::AfterEmptyWave, E::NoPendingKeys) => Some((P::Polling, A::ReturnPending)),
        (P::Done, _) => None,
    }
}

enum ChainedPass {
    AllDone(usize),
    Progressed,
    PendingAfterEmptyWave,
    PendingQuiet,
}

enum ChainedStorage {
    /// Only the primary wave is active (zero `Vec` allocation for unchained waves).
    Primary {
        primary: BoxFuture<'static, usize>,
        total: usize,
    },
    /// Primary (optional) plus at least one chained follow-up wave.
    ///
    /// Invariant: `!chained.is_empty()`.
    Chained {
        primary: Option<BoxFuture<'static, usize>>,
        chained: Vec<BoxFuture<'static, usize>>,
        total: usize,
    },
    /// Completed (or unwound via panic); holds no live wave futures.
    Done,
}

impl ChainedStorage {
    fn push_chained(&mut self, fut: BoxFuture<'static, usize>) {
        match std::mem::replace(self, Self::Done) {
            Self::Primary { primary, total } => {
                *self = Self::Chained {
                    primary: Some(primary),
                    chained: vec![fut],
                    total,
                };
            }
            Self::Chained {
                primary,
                mut chained,
                total,
            } => {
                chained.push(fut);
                *self = Self::Chained {
                    primary,
                    chained,
                    total,
                };
            }
            Self::Done => unreachable!("push_chained only valid while active"),
        }
    }

    fn poll_pass(&mut self, cx: &mut Context<'_>) -> ChainedPass {
        match self {
            Self::Primary { primary, total } => match primary.as_mut().poll(cx) {
                Poll::Ready(n) => {
                    let sum = total.saturating_add(n);
                    *self = Self::Done;
                    ChainedPass::AllDone(sum)
                }
                Poll::Pending => ChainedPass::PendingQuiet,
            },
            Self::Chained {
                primary,
                chained,
                total,
            } => {
                let mut any_pending = false;
                let mut any_progressed = false;
                let mut saw_empty_wave = false;

                if let Some(fut) = primary.as_mut() {
                    match fut.as_mut().poll(cx) {
                        Poll::Ready(n) => {
                            *total = total.saturating_add(n);
                            *primary = None;
                            if n > 0 {
                                any_progressed = true;
                            } else {
                                saw_empty_wave = true;
                            }
                        }
                        Poll::Pending => any_pending = true,
                    }
                }

                let mut i = 0;
                while i < chained.len() {
                    match chained[i].as_mut().poll(cx) {
                        Poll::Ready(n) => {
                            *total = total.saturating_add(n);
                            drop(chained.swap_remove(i));
                            if n > 0 {
                                any_progressed = true;
                            } else {
                                saw_empty_wave = true;
                            }
                        }
                        Poll::Pending => {
                            any_pending = true;
                            i += 1;
                        }
                    }
                }

                if !any_pending {
                    let sum = *total;
                    *self = Self::Done;
                    return ChainedPass::AllDone(sum);
                }

                // Preserve the structural invariant `!chained.is_empty()` in `Chained`.
                if chained.is_empty() {
                    let Some(prim) = primary.take() else {
                        unreachable!("any_pending implies primary is Some when chained is empty");
                    };
                    let sum = *total;
                    *self = Self::Primary {
                        primary: prim,
                        total: sum,
                    };
                }

                if any_progressed {
                    ChainedPass::Progressed
                } else if saw_empty_wave {
                    ChainedPass::PendingAfterEmptyWave
                } else {
                    ChainedPass::PendingQuiet
                }
            }
            Self::Done => unreachable!("poll_pass only valid while active"),
        }
    }
}

/// Drives a primary `dispatcher.dispatch()` wave alongside any follow-up waves
/// enqueued while active waves are suspended (for example, chained `LoaderA ->
/// LoaderB` or re-entrant `LoaderA -> LoaderA` loads inside `load_batch`).
///
/// The dispatcher and cancellation token are borrowed on every poll rather than
/// stored, so starting a wave costs no extra `Arc` / `Cancellation` clones
/// beyond the owned handle the `'static` primary wave future needs.
pub(crate) struct ChainedDispatch {
    storage: ChainedStorage,
}

impl ChainedDispatch {
    pub(crate) fn new(dispatcher: &Arc<dyn BatchDispatcher>) -> Self {
        Self {
            storage: ChainedStorage::Primary {
                primary: dispatch_owned(Arc::clone(dispatcher)),
                total: 0,
            },
        }
    }

    /// Run a full chained dispatch to completion, returning the total number
    /// of keys dispatched across the primary and every follow-up wave.
    ///
    /// Returns `0` immediately without starting a primary wave if `cancellation`
    /// has already fired (CD-2).
    pub(crate) async fn run(
        dispatcher: &Arc<dyn BatchDispatcher>,
        cancellation: Option<&Cancellation>,
    ) -> usize {
        if cancellation.is_some_and(Cancellation::is_cancelled) {
            return 0;
        }
        let mut this = Self::new(dispatcher);
        std::future::poll_fn(|cx| this.poll_chained(dispatcher, cancellation, cx)).await
    }

    pub(crate) fn poll_chained(
        &mut self,
        dispatcher: &Arc<dyn BatchDispatcher>,
        cancellation: Option<&Cancellation>,
        cx: &mut Context<'_>,
    ) -> Poll<usize> {
        // Move active storage out before polling: if any wave unwinds with a
        // panic and the caller catches it, `self.storage` is already `Done`
        // and all sibling waves drop immediately during unwind (CD-5).
        let mut storage = std::mem::replace(&mut self.storage, ChainedStorage::Done);
        if matches!(storage, ChainedStorage::Done) {
            panic!("ChainedDispatch polled after completion");
        }

        let (mut phase, mut action) =
            wave_transition(WavePhase::Polling, WaveEvent::PollEntered).expect("valid PollEntered");
        loop {
            match action {
                WaveAction::PollPass => match storage.poll_pass(cx) {
                    ChainedPass::AllDone(total) => {
                        let (next, act) = wave_transition(phase, WaveEvent::PassAllDone)
                            .expect("valid PassAllDone");
                        debug_assert_eq!((next, act), (WavePhase::Done, WaveAction::ReturnReady));
                        return Poll::Ready(total);
                    }
                    ChainedPass::Progressed => {
                        (phase, action) = wave_transition(phase, WaveEvent::PassProgressed)
                            .expect("valid PassProgressed");
                    }
                    ChainedPass::PendingAfterEmptyWave => {
                        (phase, action) = wave_transition(phase, WaveEvent::PassEmptyOnly)
                            .expect("valid PassEmptyOnly");
                    }
                    ChainedPass::PendingQuiet => {
                        (phase, action) =
                            wave_transition(phase, WaveEvent::PassQuiet).expect("valid PassQuiet");
                    }
                },
                WaveAction::CheckPending => {
                    let cancelled = cancellation.is_some_and(Cancellation::is_cancelled);
                    let event = if !cancelled && dispatcher.has_pending() {
                        WaveEvent::PendingKeys
                    } else {
                        WaveEvent::NoPendingKeys
                    };
                    (phase, action) =
                        wave_transition(phase, event).expect("valid CheckPending transition");
                }
                WaveAction::SpawnChained => {
                    storage.push_chained(dispatch_owned(Arc::clone(dispatcher)));
                    action = WaveAction::PollPass;
                }
                WaveAction::YieldAndWake => {
                    self.storage = storage;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                WaveAction::ReturnPending => {
                    self.storage = storage;
                    return Poll::Pending;
                }
                WaveAction::ReturnReady => {
                    unreachable!("ReturnReady handled directly on ChainedPass::AllDone")
                }
            }
        }
    }
}

impl<F: Future + Unpin> Future for DispatchDriver<F> {
    type Output = F::Output;

    #[allow(clippy::too_many_lines)]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        // Move storage out before polling: if `inner` or `active_dispatch`
        // panics and the caller catches the unwind, `this.storage` is already
        // `Done` and both `active_dispatch` and `inner` drop immediately (CD-5).
        let mut storage = std::mem::replace(&mut this.storage, DriverStorage::Done);
        let (next_phase, mut action) = driver_transition(storage.phase(), DriverEvent::PollEntered)
            .expect("DispatchDriver polled after completion");
        if let DriverStorage::PollingInner {
            after_empty_wave, ..
        } = &mut storage
        {
            *after_empty_wave = next_phase == DriverPhase::PollingAfterEmptyWave;
        }

        loop {
            match action {
                DriverAction::PollDispatch => {
                    let event = match &mut storage {
                        DriverStorage::Dispatching {
                            active_dispatch, ..
                        } => match active_dispatch.poll_chained(
                            &this.dispatcher,
                            this.cancellation.as_ref(),
                            cx,
                        ) {
                            Poll::Pending => DriverEvent::DispatchPending,
                            Poll::Ready(0) => DriverEvent::DispatchReadyEmpty,
                            Poll::Ready(_) => DriverEvent::DispatchReadyNonEmpty,
                        },
                        _ => unreachable!("PollDispatch only valid in Dispatching state"),
                    };

                    let (next_phase, next_action) = driver_transition(storage.phase(), event)
                        .expect("valid Dispatching transition");
                    if next_phase != DriverPhase::Dispatching {
                        let DriverStorage::Dispatching { inner, .. } = storage else {
                            unreachable!("checked Dispatching above");
                        };
                        storage = DriverStorage::PollingInner {
                            inner,
                            after_empty_wave: next_phase == DriverPhase::PollingAfterEmptyWave,
                        };
                    }
                    action = next_action;
                }

                DriverAction::PollInner => {
                    let poll_res = match &mut storage {
                        DriverStorage::PollingInner { inner, .. } => Pin::new(inner).poll(cx),
                        _ => unreachable!("PollInner only valid in PollingInner state"),
                    };

                    match poll_res {
                        Poll::Ready(output) => {
                            let (next_phase, next_action) =
                                driver_transition(storage.phase(), DriverEvent::InnerReady)
                                    .expect("valid InnerReady transition");
                            debug_assert_eq!(next_phase, DriverPhase::Done);
                            debug_assert_eq!(next_action, DriverAction::ReturnReady);
                            return Poll::Ready(output);
                        }
                        Poll::Pending => {
                            let cancelled = this
                                .cancellation
                                .as_ref()
                                .is_some_and(Cancellation::is_cancelled);
                            let event = if !cancelled && this.dispatcher.has_pending() {
                                DriverEvent::InnerPendingWithQueuedKeys
                            } else {
                                DriverEvent::InnerPendingIdle
                            };
                            let (next_phase, next_action) =
                                driver_transition(storage.phase(), event)
                                    .expect("valid InnerPending transition");
                            if let DriverStorage::PollingInner {
                                after_empty_wave, ..
                            } = &mut storage
                            {
                                *after_empty_wave =
                                    next_phase == DriverPhase::PollingAfterEmptyWave;
                            }
                            action = next_action;
                        }
                    }
                }

                DriverAction::StartDispatch => {
                    let DriverStorage::PollingInner { inner, .. } = storage else {
                        unreachable!("StartDispatch only valid from PollingInner");
                    };
                    storage = DriverStorage::Dispatching {
                        active_dispatch: ChainedDispatch::new(&this.dispatcher),
                        inner,
                    };
                    action = DriverAction::PollDispatch;
                }

                DriverAction::YieldAndWake => {
                    this.storage = storage;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }

                DriverAction::ReturnPending => {
                    this.storage = storage;
                    return Poll::Pending;
                }

                DriverAction::ReturnReady => {
                    unreachable!("ReturnReady handled directly on Poll::Ready(output)")
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Wake, Waker};

    use super::*;
    use crate::timeout::CancelGuard;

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

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// CD-2 (unit): `ChainedDispatch::run` must not start a primary wave when
    /// cancellation is already triggered.
    #[test]
    fn cd2_chained_dispatch_run_does_not_start_primary_wave_when_already_cancelled() {
        struct CountingDispatcher {
            calls: AtomicUsize,
        }

        impl BatchDispatcher for CountingDispatcher {
            fn has_pending(&self) -> bool {
                true
            }

            fn dispatch(&self) -> BoxFuture<'_, usize> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { 1 })
            }
        }

        let (mut guard, cancel) = CancelGuard::new(None);
        guard.cancel();

        let dispatcher = Arc::new(CountingDispatcher {
            calls: AtomicUsize::new(0),
        });
        let disp_dyn: Arc<dyn BatchDispatcher> = dispatcher.clone();

        let mut fut = Box::pin(ChainedDispatch::run(&disp_dyn, Some(&cancel)));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let poll = fut.as_mut().poll(&mut cx);
        assert_eq!(
            poll,
            Poll::Ready(0),
            "CD-2: ChainedDispatch::run should return 0 immediately when already cancelled"
        );
        assert_eq!(
            dispatcher.calls.load(Ordering::SeqCst),
            0,
            "CD-2: ChainedDispatch::run must not start a primary wave when already cancelled"
        );
    }

    /// CD-4 (unit): A stale `saw_empty_wave` from Pass 1 (which also had a
    /// progressing wave `Ready(1)`) must NOT cause Pass 2 to spuriously yield
    /// via `wake_by_ref()` instead of dispatching newly queued chained keys.
    #[test]
    fn cd4_chained_dispatch_does_not_spuriously_yield_after_mixed_empty_and_progress_pass() {
        struct MixedDispatcher {
            call: AtomicUsize,
            has_pending: AtomicBool,
            release_phase2: AtomicBool,
            k1_done: AtomicBool,
            k2_done: AtomicBool,
        }

        impl BatchDispatcher for MixedDispatcher {
            fn has_pending(&self) -> bool {
                self.has_pending.load(Ordering::SeqCst)
            }

            fn dispatch(&self) -> BoxFuture<'_, usize> {
                let n = self.call.fetch_add(1, Ordering::SeqCst);
                match n {
                    0 => {
                        // Primary wave:
                        // - Poll 1: queues k1 (chained wave 1) and k_empty (chained wave 2), stays pending.
                        // - After k1 resolves: queues k2 (chained wave 3), stays pending until k2 resolves.
                        // - After k2 resolves: Ready(1).
                        Box::pin(std::future::poll_fn(|_cx| {
                            if self.k2_done.load(Ordering::SeqCst) {
                                return Poll::Ready(1);
                            }
                            if self.k1_done.load(Ordering::SeqCst) {
                                self.has_pending.store(true, Ordering::SeqCst);
                                return Poll::Pending;
                            }
                            Poll::Pending
                        }))
                    }
                    1 => {
                        // Chained wave 1: initially pending, then on Poll 2 returns Ready(0) (empty wave).
                        self.has_pending.store(true, Ordering::SeqCst);
                        Box::pin(std::future::poll_fn(|_cx| {
                            if self.release_phase2.load(Ordering::SeqCst) {
                                Poll::Ready(0)
                            } else {
                                Poll::Pending
                            }
                        }))
                    }
                    2 => {
                        // Chained wave 2: initially pending, then on Poll 2 returns Ready(1) (progresses k1).
                        self.has_pending.store(false, Ordering::SeqCst);
                        Box::pin(std::future::poll_fn(|_cx| {
                            if self.release_phase2.load(Ordering::SeqCst) {
                                self.k1_done.store(true, Ordering::SeqCst);
                                Poll::Ready(1)
                            } else {
                                Poll::Pending
                            }
                        }))
                    }
                    3 => {
                        // Chained wave 3 (for k2): resolves synchronously!
                        self.has_pending.store(false, Ordering::SeqCst);
                        self.k2_done.store(true, Ordering::SeqCst);
                        Box::pin(async { 1 })
                    }
                    _ => unreachable!("unexpected extra wave"),
                }
            }
        }

        let disp = Arc::new(MixedDispatcher {
            call: AtomicUsize::new(0),
            has_pending: AtomicBool::new(true),
            release_phase2: AtomicBool::new(false),
            k1_done: AtomicBool::new(false),
            k2_done: AtomicBool::new(false),
        });
        let disp_dyn: Arc<dyn BatchDispatcher> = disp.clone();

        let wake = Arc::new(CountingWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);

        // Poll 1: spawns primary + chained wave 1 + chained wave 2, all Pending.
        let mut cd = ChainedDispatch::new(&disp_dyn);
        assert_eq!(cd.poll_chained(&disp_dyn, None, &mut cx), Poll::Pending);
        assert_eq!(disp.call.load(Ordering::SeqCst), 3);
        assert_eq!(wake.wakes.load(Ordering::SeqCst), 0);

        // Poll 2: Pass 1 sees primary Pending, wave 1 Ready(0), wave 2 Ready(1).
        // Pass 2 polls primary -> queues k2 -> MUST immediately spawn wave 3 and finish
        // in the same poll with 0 spurious self-wakes!
        disp.release_phase2.store(true, Ordering::SeqCst);
        let poll2 = cd.poll_chained(&disp_dyn, None, &mut cx);
        assert_eq!(
            poll2,
            Poll::Ready(3),
            "CD-4: stale saw_empty_wave caused spurious Poll::Pending instead of dispatching k2"
        );
        assert_eq!(
            wake.wakes.load(Ordering::SeqCst),
            0,
            "CD-4: must not call wake_by_ref() after a progressing pass"
        );
    }

    /// CD-5 (unit): Caught panic in `ChainedDispatch::poll_chained` must drop
    /// sibling waves immediately during unwind and transition to `Done`.
    #[test]
    fn cd5_chained_dispatch_caught_panic_transitions_to_done_and_drops_sibling_waves() {
        struct PanicChainedDispatcher {
            call: AtomicUsize,
            has_pending: AtomicBool,
            primary_dropped: Arc<AtomicBool>,
        }

        impl BatchDispatcher for PanicChainedDispatcher {
            fn has_pending(&self) -> bool {
                self.has_pending.load(Ordering::SeqCst)
            }

            fn dispatch(&self) -> BoxFuture<'_, usize> {
                let n = self.call.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    let flag = DropFlag(Arc::clone(&self.primary_dropped));
                    Box::pin(async move {
                        let _flag = flag;
                        std::future::pending::<usize>().await
                    })
                } else {
                    self.has_pending.store(false, Ordering::SeqCst);
                    Box::pin(async move {
                        panic!("boom in chained wave");
                    })
                }
            }
        }

        let primary_dropped = Arc::new(AtomicBool::new(false));
        let disp = Arc::new(PanicChainedDispatcher {
            call: AtomicUsize::new(0),
            has_pending: AtomicBool::new(true),
            primary_dropped: Arc::clone(&primary_dropped),
        });
        let disp_dyn: Arc<dyn BatchDispatcher> = disp;

        let mut cd = ChainedDispatch::new(&disp_dyn);
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let res = catch_unwind(AssertUnwindSafe(|| {
            cd.poll_chained(&disp_dyn, None, &mut cx)
        }));
        assert!(res.is_err(), "expected panic from chained wave");
        assert!(
            primary_dropped.load(Ordering::SeqCst),
            "CD-5: primary sibling wave must be dropped immediately during unwind"
        );

        let repoll = catch_unwind(AssertUnwindSafe(|| {
            cd.poll_chained(&disp_dyn, None, &mut cx)
        }));
        let msg = repoll
            .expect_err("re-poll after panic must panic cleanly on Done")
            .downcast::<&str>()
            .map(|s| *s)
            .unwrap_or("");
        assert!(
            msg.contains("polled after completion"),
            "CD-5: re-poll must report polled-after-completion, got {msg:?}"
        );
    }

    /// CD-5 (unit): Caught panic in `DispatchDriver::poll` must drop `inner`
    /// and `active_dispatch` immediately during unwind and transition to `Done`.
    #[test]
    fn cd5_dispatch_driver_caught_panic_transitions_to_done_and_drops_inner() {
        struct PanicDispatcher;
        impl BatchDispatcher for PanicDispatcher {
            fn has_pending(&self) -> bool {
                true
            }

            fn dispatch(&self) -> BoxFuture<'_, usize> {
                Box::pin(async {
                    panic!("boom in driver wave");
                })
            }
        }

        let inner_dropped = Arc::new(AtomicBool::new(false));
        let flag = DropFlag(Arc::clone(&inner_dropped));
        let inner: BoxFuture<'static, ()> = Box::pin(async move {
            let _flag = flag;
            std::future::pending::<()>().await;
        });

        let mut driver = DispatchDriver::new(inner, Arc::new(PanicDispatcher));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let res = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut driver).poll(&mut cx)));
        assert!(res.is_err(), "expected panic from dispatch wave");
        assert!(
            inner_dropped.load(Ordering::SeqCst),
            "CD-5: DispatchDriver must drop inner immediately during unwind"
        );

        let repoll = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut driver).poll(&mut cx)));
        let payload = repoll.expect_err("re-poll after panic must panic cleanly on Done");
        let msg = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("");
        assert!(
            msg.contains("DispatchDriver polled after completion"),
            "CD-5: re-poll must report DispatchDriver polled after completion, got {msg:?}"
        );
    }

    /// Pins every `(DriverPhase, DriverEvent)` pair (28 rows) of `driver_transition`
    /// to `Transition(p, ev)` in `crates/artemis-core/spec/DispatchDriver.tla`.
    #[test]
    fn driver_transition_agrees_with_spec_on_every_pair() {
        use DriverAction as A;
        use DriverEvent as E;
        use DriverPhase as P;

        let phases = [
            P::PollingInner,
            P::Dispatching,
            P::PollingAfterEmptyWave,
            P::Done,
        ];
        let events = [
            E::PollEntered,
            E::DispatchPending,
            E::DispatchReadyNonEmpty,
            E::DispatchReadyEmpty,
            E::InnerReady,
            E::InnerPendingWithQueuedKeys,
            E::InnerPendingIdle,
        ];

        let expected = |p: P, e: E| -> Option<(P, A)> {
            match (p, e) {
                (P::PollingInner | P::PollingAfterEmptyWave, E::PollEntered) => {
                    Some((P::PollingInner, A::PollInner))
                }
                (P::Dispatching, E::PollEntered) => Some((P::Dispatching, A::PollDispatch)),
                (P::Dispatching, E::DispatchPending) => Some((P::Dispatching, A::ReturnPending)),
                (P::Dispatching, E::DispatchReadyNonEmpty) => Some((P::PollingInner, A::PollInner)),
                (P::Dispatching, E::DispatchReadyEmpty) => {
                    Some((P::PollingAfterEmptyWave, A::PollInner))
                }
                (P::PollingInner | P::PollingAfterEmptyWave, E::InnerReady) => {
                    Some((P::Done, A::ReturnReady))
                }
                (P::PollingInner, E::InnerPendingWithQueuedKeys) => {
                    Some((P::Dispatching, A::StartDispatch))
                }
                (P::PollingAfterEmptyWave, E::InnerPendingWithQueuedKeys) => {
                    Some((P::PollingInner, A::YieldAndWake))
                }
                (P::PollingInner | P::PollingAfterEmptyWave, E::InnerPendingIdle) => {
                    Some((P::PollingInner, A::ReturnPending))
                }
                _ => None,
            }
        };

        let mut checked = 0;
        for &p in &phases {
            for &e in &events {
                assert_eq!(
                    driver_transition(p, e),
                    expected(p, e),
                    "driver_transition mismatch on ({p:?}, {e:?})"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 28);
    }

    /// Pins every `(WavePhase, WaveEvent)` pair (21 rows) of `wave_transition`
    /// to `WaveTransition(p, ev)` in `crates/artemis-core/spec/DispatchDriver.tla`.
    #[test]
    fn wave_transition_agrees_with_spec_on_every_pair() {
        use WaveAction as A;
        use WaveEvent as E;
        use WavePhase as P;

        let phases = [P::Polling, P::AfterEmptyWave, P::Done];
        let events = [
            E::PollEntered,
            E::PassAllDone,
            E::PassProgressed,
            E::PassEmptyOnly,
            E::PassQuiet,
            E::PendingKeys,
            E::NoPendingKeys,
        ];

        let expected = |p: P, e: E| -> Option<(P, A)> {
            match (p, e) {
                (P::Polling | P::AfterEmptyWave, E::PollEntered | E::PassProgressed) => {
                    Some((P::Polling, A::PollPass))
                }
                (P::Polling | P::AfterEmptyWave, E::PassAllDone) => Some((P::Done, A::ReturnReady)),
                (P::Polling | P::AfterEmptyWave, E::PassEmptyOnly) => {
                    Some((P::AfterEmptyWave, A::CheckPending))
                }
                (P::Polling, E::PassQuiet) => Some((P::Polling, A::CheckPending)),
                (P::AfterEmptyWave, E::PassQuiet) => Some((P::AfterEmptyWave, A::CheckPending)),
                (P::Polling, E::PendingKeys) => Some((P::Polling, A::SpawnChained)),
                (P::AfterEmptyWave, E::PendingKeys) => Some((P::Polling, A::YieldAndWake)),
                (P::Polling | P::AfterEmptyWave, E::NoPendingKeys) => {
                    Some((P::Polling, A::ReturnPending))
                }
                (P::Done, _) => None,
            }
        };

        let mut checked = 0;
        for &p in &phases {
            for &e in &events {
                assert_eq!(
                    wave_transition(p, e),
                    expected(p, e),
                    "wave_transition mismatch on ({p:?}, {e:?})"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 21);
    }
}
