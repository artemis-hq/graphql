//! Minimal `std`-only concurrent dispatch tracker for pinned boxed futures.

use std::task::{Context, Poll};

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

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Waker};

    use super::*;

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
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
}
