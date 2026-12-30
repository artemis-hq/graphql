//! Shared explicit lifecycle state machine and driver for `artemis-server`'s
//! multi-future join combinators:
//! - [`JoinAllSum`] (concurrent multi-loader dispatch)
//! - [`crate::entity::JoinAll`] (concurrent federation entity representation batch)
//!
//! Both futures are driven by [`JoinDriver`], which stores an explicit
//! `Running(S) | Completed` state enum and moves `Running` out via
//! `std::mem::replace(this, Self::Completed)` **before** polling any child slot
//! (matching `artemis_dataloader::join::ActiveDispatches`):
//! - If any child panics while polled, unwinding automatically drops the local
//!   `Running` state — immediately dropping all sibling pending futures, any
//!   already-resolved slot values, and the backing `Vec` — while leaving `self`
//!   in `Completed`.
//! - On normal completion (`PassAllReady`), `self` stays `Completed` and the
//!   local `Running` storage is consumed/dropped immediately (no `Slot::Taken`
//!   sentinel or empty `Vec` retained).
//! - Any poll while `Completed` (after normal completion or a caught panic)
//!   transitions via `(Completed, PollEntered) -> (Completed, Trap)` and panics
//!   without ever re-polling a completed or panicked child future.
//!
//! The pure transition table [`join_transition`] mirrors `spec/JoinAllFutures.tla`
//! for all runtime poll events (panic unwind and drop are enforced structurally
//! by `std::mem::replace` + Rust drop glue).

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use artemis_core::BoxFuture;

/// Lifecycle phase of a multi-future join combinator (`Phases` in
/// `spec/JoinAllFutures.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinPhase {
    /// Resting between polls while owning active slot storage.
    Running,
    /// Inside a poll pass: ownership of slot storage has been moved onto the
    /// poll stack and `self` holds `Completed` as an unwind sentinel.
    Polling,
    /// Terminal state: owns zero child futures, zero resolved values, and no
    /// backing `Vec` allocation.
    Completed,
}

/// Runtime events advancing a join combinator during `Future::poll`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinEvent {
    /// Caller entered `Future::poll`.
    PollEntered,
    /// Poll pass finished with at least one child returning `Poll::Pending`.
    PassPending,
    /// Poll pass finished with every slot resolved (zero pending children).
    PassAllReady,
}

/// Runtime action required by [`join_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinAction {
    /// Move `Running` out via `std::mem::replace(self, Completed)` and poll
    /// every pending slot once.
    PollSlots,
    /// Restore the moved-out `Running` state into `self` and return
    /// `Poll::Pending`.
    RestorePending,
    /// Keep `self` in `Completed`, consume/drop the moved-out storage, and
    /// return `Poll::Ready`.
    FinishReady,
    /// Panic immediately: the future was polled after completion (or after a
    /// caught panic).
    Trap,
}

/// Pure transition table for [`JoinDriver`] (`JoinTransition` in
/// `spec/JoinAllFutures.tla`).
///
/// Returns `None` for structurally impossible `(phase, event)` pairs.
#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn join_transition(
    phase: JoinPhase,
    event: JoinEvent,
) -> Option<(JoinPhase, JoinAction)> {
    use JoinAction as A;
    use JoinEvent as E;
    use JoinPhase as P;
    match phase {
        P::Running => match event {
            E::PollEntered => Some((P::Polling, A::PollSlots)),
            E::PassPending | E::PassAllReady => None,
        },
        P::Polling => match event {
            E::PassPending => Some((P::Running, A::RestorePending)),
            E::PassAllReady => Some((P::Completed, A::FinishReady)),
            E::PollEntered => None,
        },
        P::Completed => match event {
            E::PollEntered => Some((P::Completed, A::Trap)),
            E::PassPending | E::PassAllReady => None,
        },
    }
}

/// Slot storage driven by [`JoinDriver`].
pub(crate) trait JoinSlots {
    type Output;
    const NAME: &'static str;

    /// Poll all pending child slots once. Returns `true` if any slot is still
    /// pending.
    fn poll_slots(&mut self, cx: &mut Context<'_>) -> bool;

    /// Consume the completed slot storage and return the final output.
    fn finish(self) -> Self::Output;
}

/// Unified explicit-state-machine future driving both [`JoinAllSum`] and
/// [`crate::entity::JoinAll`].
pub(crate) enum JoinDriver<S> {
    Running(S),
    Completed,
}

impl<S> Unpin for JoinDriver<S> {}

impl<S> JoinDriver<S> {
    #[inline]
    pub(crate) const fn new(slots: S) -> Self {
        Self::Running(slots)
    }

    #[inline]
    pub(crate) const fn phase(&self) -> JoinPhase {
        match self {
            Self::Running(_) => JoinPhase::Running,
            Self::Completed => JoinPhase::Completed,
        }
    }
}

impl<S: JoinSlots> Future for JoinDriver<S> {
    type Output = S::Output;

    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        // Move `Running` out before polling: if any child future panics and
        // the caller catches the unwind, `this` is already `Completed` and all
        // sibling futures + resolved values drop immediately during unwind.
        let prev = std::mem::replace(this, Self::Completed);
        let Some((phase, action)) = join_transition(prev.phase(), JoinEvent::PollEntered) else {
            unreachable!("JoinDriver::poll invalid phase on PollEntered");
        };
        match action {
            JoinAction::Trap => panic!("{} polled after completion", S::NAME),
            JoinAction::PollSlots => {
                let Self::Running(mut slots) = prev else {
                    unreachable!("PollSlots requires Running state");
                };
                let event = if slots.poll_slots(cx) {
                    JoinEvent::PassPending
                } else {
                    JoinEvent::PassAllReady
                };
                let Some((next_phase, next_action)) = join_transition(phase, event) else {
                    unreachable!("JoinDriver::poll invalid pass outcome");
                };
                match next_action {
                    JoinAction::RestorePending => {
                        *this = Self::Running(slots);
                        debug_assert_eq!(this.phase(), next_phase);
                        Poll::Pending
                    }
                    JoinAction::FinishReady => {
                        // `this` is already `Self::Completed`; consume `slots`
                        // by value so backing allocations are freed immediately.
                        let out = slots.finish();
                        debug_assert_eq!(this.phase(), next_phase);
                        Poll::Ready(out)
                    }
                    JoinAction::PollSlots | JoinAction::Trap => {
                        unreachable!("unexpected action after PollSlots")
                    }
                }
            }
            JoinAction::RestorePending | JoinAction::FinishReady => {
                unreachable!("unexpected action on PollEntered")
            }
        }
    }
}

/// Slot storage for [`JoinAllSum`]: polls concurrent loader dispatch futures
/// and sums their dispatched key counts with `saturating_add`.
pub(crate) struct SumSlots<'a> {
    futs: Vec<Option<BoxFuture<'a, usize>>>,
    total: usize,
}

impl JoinSlots for SumSlots<'_> {
    type Output = usize;
    const NAME: &'static str = "JoinAllSum";

    fn poll_slots(&mut self, cx: &mut Context<'_>) -> bool {
        let mut pending = false;
        for slot in &mut self.futs {
            if let Some(fut) = slot {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(n) => {
                        self.total = self.total.saturating_add(n);
                        *slot = None;
                    }
                    Poll::Pending => pending = true,
                }
            }
        }
        pending
    }

    #[inline]
    fn finish(self) -> usize {
        self.total
    }
}

/// Polls multiple concurrent loader dispatch futures to completion and sums
/// their dispatched key counts.
pub(crate) type JoinAllSum<'a> = JoinDriver<SumSlots<'a>>;

impl<'a> JoinAllSum<'a> {
    #[inline]
    pub(crate) const fn sum(futs: Vec<Option<BoxFuture<'a, usize>>>) -> Self {
        Self::new(SumSlots { futs, total: 0 })
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::collections::HashMap;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::Waker;

    use artemis_core::{
        BatchDispatcher, FieldError, OrderedMap, RequestData, ResolvedValue, TypedObject, Value,
    };
    use artemis_dataloader::{BatchLoader, DataLoader};

    use super::*;
    use crate::context::{AppData, LoaderObserverConfig, Shared};
    use crate::entity::{JoinAll, Slot};
    use crate::error::{Error, ErrorPolicy};
    use crate::loaders::LoaderFactory;
    use crate::scope::RequestScope;

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    struct TrackedObject {
        _drop_flag: DropFlag,
    }
    impl TypedObject for TrackedObject {
        fn type_name(&self) -> &'static str {
            "Tracked"
        }
        fn field(&self, _name: &str) -> Option<artemis_core::ObjectField<'_>> {
            None
        }
        fn to_value_object(&self) -> OrderedMap<String, Value> {
            OrderedMap::new()
        }
        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }
        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    enum TestChild {
        Ready(Option<Result<ResolvedValue, Error>>),
        Delayed {
            ready: Arc<AtomicBool>,
            value: Option<Result<ResolvedValue, Error>>,
        },
        Pending {
            _drop_flag: DropFlag,
        },
        Panic(Arc<AtomicUsize>),
    }

    impl Future for TestChild {
        type Output = Result<ResolvedValue, Error>;

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            let this = self.get_mut();
            match this {
                Self::Ready(val) => Poll::Ready(val.take().expect("ready polled once")),
                Self::Delayed { ready, value } => {
                    if ready.load(Ordering::SeqCst) {
                        Poll::Ready(value.take().expect("delayed ready once"))
                    } else {
                        Poll::Pending
                    }
                }
                Self::Pending { .. } => Poll::Pending,
                Self::Panic(polls) => {
                    polls.fetch_add(1, Ordering::SeqCst);
                    panic!("boom in child");
                }
            }
        }
    }

    struct CountingPanicFuture {
        polls: Arc<AtomicUsize>,
    }

    impl Future for CountingPanicFuture {
        type Output = usize;

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<usize> {
            self.polls.fetch_add(1, Ordering::SeqCst);
            panic!("boom in child dispatch");
        }
    }

    fn panic_message(payload: &(dyn Any + Send)) -> String {
        if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_owned()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            String::new()
        }
    }

    fn assert_repoll_traps<F: Future + Unpin>(fut: &mut F, expected: &str) {
        let mut cx = Context::from_waker(Waker::noop());
        let Err(payload) = catch_unwind(AssertUnwindSafe(|| Pin::new(fut).poll(&mut cx))) else {
            panic!("re-poll after completion must panic");
        };
        let msg = panic_message(payload.as_ref());
        assert!(msg.contains(expected), "expected {expected:?}, got {msg:?}");
    }

    #[test]
    fn join_all_sum_completion_saturation_and_repoll_trap() {
        let ready = Arc::new(AtomicBool::new(false));
        let ready_flag = Arc::clone(&ready);
        let delayed: BoxFuture<'static, usize> = Box::pin(std::future::poll_fn(move |_| {
            if ready_flag.load(Ordering::SeqCst) {
                Poll::Ready(4)
            } else {
                Poll::Pending
            }
        }));
        let mut fut = JoinAllSum::sum(vec![Some(Box::pin(std::future::ready(3))), Some(delayed)]);
        let mut cx = Context::from_waker(Waker::noop());

        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending);
        assert_eq!(fut.phase(), JoinPhase::Running);

        ready.store(true, Ordering::SeqCst);
        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Ready(7));
        assert_eq!(fut.phase(), JoinPhase::Completed);
        assert_repoll_traps(&mut fut, "JoinAllSum polled after completion");

        // Saturating addition prevents overflow.
        let mut sat = JoinAllSum::sum(vec![
            Some(Box::pin(std::future::ready(usize::MAX))),
            Some(Box::pin(std::future::ready(1))),
        ]);
        assert_eq!(Pin::new(&mut sat).poll(&mut cx), Poll::Ready(usize::MAX));
        assert_repoll_traps(&mut sat, "JoinAllSum polled after completion");

        // Empty batch completes once and traps on re-poll.
        let mut empty = JoinAllSum::sum(Vec::new());
        assert_eq!(Pin::new(&mut empty).poll(&mut cx), Poll::Ready(0));
        assert_repoll_traps(&mut empty, "JoinAllSum polled after completion");
    }

    #[test]
    fn join_all_sum_caught_panic_drops_sibling_and_traps_repoll() {
        let sibling_dropped = Arc::new(AtomicBool::new(false));
        let flag = DropFlag(Arc::clone(&sibling_dropped));
        let panicker_polls = Arc::new(AtomicUsize::new(0));

        let panicker: BoxFuture<'static, usize> = Box::pin(CountingPanicFuture {
            polls: Arc::clone(&panicker_polls),
        });
        let sibling: BoxFuture<'static, usize> = Box::pin(async move {
            let _flag = flag;
            std::future::pending::<usize>().await
        });

        let mut fut = JoinAllSum::sum(vec![Some(panicker), Some(sibling)]);
        let mut cx = Context::from_waker(Waker::noop());

        let first = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        assert!(first.is_err(), "expected panic from slot 0");
        assert_eq!(fut.phase(), JoinPhase::Completed);
        assert!(sibling_dropped.load(Ordering::SeqCst));
        assert_repoll_traps(&mut fut, "JoinAllSum polled after completion");
        assert_eq!(panicker_polls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn join_all_sum_caught_panic_via_request_scope_drops_sibling_loader_guard() {
        #[derive(Clone)]
        struct PanickingLoader;
        impl BatchLoader for PanickingLoader {
            type Key = i64;
            type Value = i64;
            type Error = std::convert::Infallible;
            fn load_batch(
                &self,
                _keys: &[i64],
            ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
                std::future::poll_fn(|_| panic!("boom in loader 1 batch"))
            }
        }

        #[derive(Clone)]
        struct PendingSiblingLoader {
            dropped: Arc<AtomicBool>,
        }
        impl BatchLoader for PendingSiblingLoader {
            type Key = i64;
            type Value = i64;
            type Error = std::convert::Infallible;
            fn load_batch(
                &self,
                _keys: &[i64],
            ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
                let flag = DropFlag(Arc::clone(&self.dropped));
                async move {
                    let _flag = flag;
                    std::future::pending::<Result<HashMap<i64, i64>, Self::Error>>().await
                }
            }
        }

        let sibling_batch_dropped = Arc::new(AtomicBool::new(false));
        let dropped_for_factory = Arc::clone(&sibling_batch_dropped);
        let shared = Arc::new(Shared::new(
            AppData::default(),
            ErrorPolicy::default(),
            vec![
                LoaderFactory::typed::<PendingSiblingLoader, _>(move |_| {
                    DataLoader::new(PendingSiblingLoader {
                        dropped: Arc::clone(&dropped_for_factory),
                    })
                }),
                LoaderFactory::typed::<PanickingLoader, _>(|_| DataLoader::new(PanickingLoader)),
            ],
            LoaderObserverConfig::None,
        ));
        let data = RequestData::new();
        let scope = RequestScope::new(shared.server_id);
        let loaders = scope.loaders(&shared, &data);
        let l0 = loaders
            .get_typed::<PendingSiblingLoader>(0)
            .expect("loader 0");
        let l1 = loaders.get_typed::<PanickingLoader>(1).expect("loader 1");

        let mut cx = Context::from_waker(Waker::noop());
        let mut req0 = Box::pin(l0.load(1));
        let mut req1 = std::pin::pin!(l1.load(2));
        assert!(matches!(req0.as_mut().poll(&mut cx), Poll::Pending));
        assert!(matches!(req1.as_mut().poll(&mut cx), Poll::Pending));

        let mut dispatch_fut = scope.dispatch();
        assert!(catch_unwind(AssertUnwindSafe(|| dispatch_fut.as_mut().poll(&mut cx))).is_err());
        assert!(sibling_batch_dropped.load(Ordering::SeqCst));
        let waiter_payload = catch_unwind(AssertUnwindSafe(|| req0.as_mut().poll(&mut cx)))
            .expect_err("sibling loader waiter must be aborted immediately during unwind");
        assert!(
            panic_message(waiter_payload.as_ref()).contains("dispatch was cancelled or panicked")
        );
        assert!(catch_unwind(AssertUnwindSafe(|| dispatch_fut.as_mut().poll(&mut cx))).is_err());
    }

    #[test]
    fn join_all_small_and_large_caught_panic_drops_siblings_and_ready_values() {
        for batch_size in [3usize, 20] {
            let sibling_dropped = Arc::new(AtomicBool::new(false));
            let ready_dropped = Arc::new(AtomicBool::new(false));
            let panicker_polls = Arc::new(AtomicUsize::new(0));
            let policy = ErrorPolicy::default();

            let tracked = ResolvedValue::new(Value::Typed(Arc::new(TrackedObject {
                _drop_flag: DropFlag(Arc::clone(&ready_dropped)),
            })));
            let mut slots = Vec::with_capacity(batch_size);
            slots.push(Slot::Pending(Box::pin(TestChild::Ready(Some(Ok(tracked))))));
            slots.push(Slot::Pending(Box::pin(TestChild::Panic(Arc::clone(
                &panicker_polls,
            )))));
            slots.push(Slot::Pending(Box::pin(TestChild::Pending {
                _drop_flag: DropFlag(Arc::clone(&sibling_dropped)),
            })));
            for _ in 3..batch_size {
                slots.push(Slot::Ready(Ok(ResolvedValue::new(Value::Null))));
            }

            let mut fut = JoinAll::from_slots(slots, &policy);
            let mut cx = Context::from_waker(Waker::noop());

            let first = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
            assert!(first.is_err(), "expected panic for batch_size={batch_size}");
            assert_eq!(fut.phase(), JoinPhase::Completed);
            assert!(
                sibling_dropped.load(Ordering::SeqCst),
                "sibling must drop on unwind (batch_size={batch_size})"
            );
            assert!(
                ready_dropped.load(Ordering::SeqCst),
                "resolved value must drop on unwind (batch_size={batch_size})"
            );
            assert_repoll_traps(&mut fut, "JoinAll polled after completion");
            assert_eq!(panicker_polls.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn join_all_completion_pre_ready_and_repoll_trap() {
        let policy = ErrorPolicy::default();
        let ready = Arc::new(AtomicBool::new(false));
        let mut cx = Context::from_waker(Waker::noop());

        let mut fut = JoinAll::from_slots(
            vec![
                Slot::Pending(Box::pin(TestChild::Delayed {
                    ready: Arc::clone(&ready),
                    value: Some(Ok(ResolvedValue::new(Value::Int(1)))),
                })),
                Slot::Ready(Err(FieldError::new("setup error"))),
            ],
            &policy,
        );

        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));
        assert_eq!(fut.phase(), JoinPhase::Running);

        ready.store(true, Ordering::SeqCst);
        let Poll::Ready(Ok(items)) = Pin::new(&mut fut).poll(&mut cx) else {
            panic!("expected Ready(Ok(_))");
        };
        assert_eq!(fut.phase(), JoinPhase::Completed);
        assert_eq!(items.len(), 2);
        assert!(items[0].is_ok());
        assert!(items[1].is_err());
        assert_repoll_traps(&mut fut, "JoinAll polled after completion");

        let mut all_ready: JoinAll<'_, TestChild> = JoinAll::from_slots(
            vec![
                Slot::Ready(Err(FieldError::new("e1"))),
                Slot::Ready(Err(FieldError::new("e2"))),
            ],
            &policy,
        );
        let Poll::Ready(Ok(items)) = Pin::new(&mut all_ready).poll(&mut cx) else {
            panic!("expected Ready(Ok(_)) for all-pre-ready slots");
        };
        assert_eq!(items.len(), 2);
        assert_repoll_traps(&mut all_ready, "JoinAll polled after completion");

        let mut empty: JoinAll<'_, TestChild> = JoinAll::from_slots(Vec::new(), &policy);
        assert!(matches!(
            Pin::new(&mut empty).poll(&mut cx),
            Poll::Ready(Ok(ref v)) if v.is_empty()
        ));
        assert_repoll_traps(&mut empty, "JoinAll polled after completion");
    }

    #[test]
    fn join_all_large_batch_preserves_order_polls_linearly_and_traps_repoll() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("rt");
        rt.block_on(async {
            const N: usize = 24;
            let policy = ErrorPolicy::default();
            let poll_count = Arc::new(AtomicUsize::new(0));
            let mut senders = Vec::with_capacity(N);
            let mut slots: Vec<Slot<BoxFuture<'static, Result<ResolvedValue, Error>>>> =
                Vec::with_capacity(N);

            for i in 0..N {
                if i == 5 {
                    slots.push(Slot::Ready(Err(FieldError::new("pre-ready err"))));
                    senders.push(None);
                    continue;
                }
                let (tx, rx) = tokio::sync::oneshot::channel::<i64>();
                senders.push(Some(tx));
                let polls = Arc::clone(&poll_count);
                let fut: BoxFuture<'static, Result<ResolvedValue, Error>> = Box::pin(async move {
                    let mut rx = rx;
                    let v = std::future::poll_fn(|cx| {
                        polls.fetch_add(1, Ordering::SeqCst);
                        Pin::new(&mut rx).poll(cx)
                    })
                    .await
                    .expect("sender");
                    Ok(ResolvedValue::new(Value::Int(v)))
                });
                slots.push(Slot::Pending(Box::pin(fut)));
            }

            let mut join = JoinAll::from_slots(slots, &policy);
            let feeder = tokio::spawn(async move {
                for (i, tx) in senders.into_iter().enumerate().rev() {
                    if let Some(tx) = tx {
                        let _ = tx.send(i64::try_from(i).expect("idx fits i64"));
                        tokio::task::yield_now().await;
                    }
                }
            });

            let items = (&mut join).await.expect("batch ok");
            feeder.await.expect("feeder ok");
            assert_eq!(join.phase(), JoinPhase::Completed);
            assert_eq!(items.len(), N);
            for (i, item) in items.iter().enumerate() {
                if i == 5 {
                    assert_eq!(item.as_ref().unwrap_err().message, "pre-ready err");
                } else {
                    assert_eq!(
                        item.as_ref().unwrap().value,
                        Value::Int(i64::try_from(i).expect("idx fits i64"))
                    );
                }
            }
            assert!(
                poll_count.load(Ordering::SeqCst) <= 2 * N,
                "expected O(N) polls, got {}",
                poll_count.load(Ordering::SeqCst)
            );
            assert_repoll_traps(&mut join, "JoinAll polled after completion");
        });
    }
}
