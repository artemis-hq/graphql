//! Minimal `std`-only concurrent dispatch tracker for pinned boxed futures.

use std::task::{Context, Poll};

use crate::loader::DispatchFuture;

/// Inline capacity for [`ActiveDispatches`] before spilling to a heap `Vec`.
pub(crate) const INLINE_JOIN_CAP: usize = 4;

/// Result of polling all currently active dispatch futures once.
pub(crate) struct PassOutcome {
    pub(crate) any_pending: bool,
    pub(crate) any_progressed: bool,
    pub(crate) saw_empty_wave: bool,
}

/// Polls a dynamically-growing collection of `Send` `usize`-returning dispatch
/// futures concurrently and sums their outputs without allocating output vectors.
///
/// Up to [`INLINE_JOIN_CAP`] concurrent futures are stored inline on the stack
/// (avoiding a `Vec` allocation for the common 1–4 concurrent loader wave), and
/// completed slots are reused before spilling to the heap if chained dispatches
/// are appended mid-wave.
pub(crate) enum ActiveDispatches<'a> {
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
    pub(crate) fn inline(pending: [Option<DispatchFuture<'a>>; INLINE_JOIN_CAP]) -> Self {
        Self::Inline { pending, total: 0 }
    }

    pub(crate) fn spilled(pending: Vec<DispatchFuture<'a>>) -> Self {
        Self::Spilled { pending, total: 0 }
    }

    pub(crate) fn push(&mut self, fut: DispatchFuture<'a>, spill_cap: usize) {
        match self {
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

    pub(crate) fn poll_pass(&mut self, cx: &mut Context<'_>) -> PassOutcome {
        let mut any_pending = false;
        let mut any_progressed = false;
        let mut saw_empty_wave = false;
        match self {
            Self::Inline { pending, total } => {
                for slot in pending.iter_mut() {
                    if let Some(fut) = slot {
                        if let Poll::Ready(n) = fut.as_mut().poll(cx) {
                            *total += n;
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
            }
            Self::Spilled { pending, total } => {
                let mut i = 0;
                while i < pending.len() {
                    if let Poll::Ready(n) = pending[i].as_mut().poll(cx) {
                        *total += n;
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
            }
            Self::Completed => panic!("ActiveDispatches polled after completion"),
        }
        PassOutcome {
            any_pending,
            any_progressed,
            saw_empty_wave,
        }
    }

    pub(crate) fn finish(&mut self) -> usize {
        match std::mem::replace(self, Self::Completed) {
            Self::Inline { total, .. } | Self::Spilled { total, .. } => total,
            Self::Completed => panic!("ActiveDispatches finished more than once"),
        }
    }
}
