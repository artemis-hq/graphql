//! Shared explicit lifecycle state machine for `artemis-server`'s multi-future
//! join combinators:
//! - [`crate::context::JoinAllSum`] (concurrent multi-loader dispatch)
//! - [`crate::entity::JoinAll`] (concurrent federation entity representation batch)
//!
//! Both futures store an explicit `Running { ... } | Completed` state enum and
//! move `Running` out via `std::mem::replace(self, Self::Completed)` **before**
//! polling any child slot (matching `artemis_dataloader::join::ActiveDispatches`):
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
//! The pure transition table [`join_transition`] is model-checked by
//! `spec/JoinAllFutures.tla` and pinned to it row by row by the exhaustive
//! unit test at the bottom of this file; change both together.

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

/// Events advancing a join combinator (`Events` in `spec/JoinAllFutures.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinEvent {
    /// Caller entered `Future::poll`.
    PollEntered,
    /// Poll pass finished with at least one child returning `Poll::Pending`.
    PassPending,
    /// Poll pass finished with every slot resolved (zero pending children).
    PassAllReady,
    /// A child panicked during the poll pass; stack unwind drops the moved-out
    /// storage and leaves `self` in `Completed` (enforced structurally by
    /// `std::mem::replace(this, Self::Completed)` before polling, pinned in
    /// tests and `spec/JoinAllFutures.tla`).
    #[cfg_attr(not(test), allow(dead_code))]
    PassPanicked,
    /// Caller dropped the outer future between polls (enforced structurally by
    /// Rust's drop glue, pinned in tests and `spec/JoinAllFutures.tla`).
    #[cfg_attr(not(test), allow(dead_code))]
    Dropped,
}

/// Action required by [`join_transition`] (`Actions` in
/// `spec/JoinAllFutures.tla`).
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
    /// Stack unwind drops the moved-out storage automatically; `self` stays
    /// `Completed`.
    UnwindCompleted,
    /// Drop any remaining slots and storage, leaving `Completed`.
    Dispose,
    /// Panic immediately: the future was polled after completion (or after a
    /// caught panic).
    Trap,
}

/// Pure transition table for [`JoinAllSum`](crate::context) and
/// [`JoinAll`](crate::entity) (`JoinTransition` in `spec/JoinAllFutures.tla`).
///
/// Returns `None` for structurally impossible `(phase, event)` pairs.
#[inline]
pub(crate) const fn join_transition(
    phase: JoinPhase,
    event: JoinEvent,
) -> Option<(JoinPhase, JoinAction)> {
    use JoinAction as A;
    use JoinEvent as E;
    use JoinPhase as P;
    match (phase, event) {
        (P::Running, E::PollEntered) => Some((P::Polling, A::PollSlots)),
        (P::Running | P::Completed, E::Dropped) => Some((P::Completed, A::Dispose)),
        (P::Polling, E::PassPending) => Some((P::Running, A::RestorePending)),
        (P::Polling, E::PassAllReady) => Some((P::Completed, A::FinishReady)),
        (P::Polling, E::PassPanicked) => Some((P::Completed, A::UnwindCompleted)),
        (P::Completed, E::PollEntered) => Some((P::Completed, A::Trap)),
        (P::Running | P::Completed, E::PassPending | E::PassAllReady | E::PassPanicked)
        | (P::Polling, E::PollEntered | E::Dropped) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins `join_transition` to `spec/JoinAllFutures.tla::JoinTransition` on
    /// all 3 x 5 = 15 `(JoinPhase, JoinEvent)` pairs.
    #[test]
    fn join_transition_agrees_with_spec_on_every_pair() {
        use JoinAction as A;
        use JoinEvent as E;
        use JoinPhase as P;

        let phases = [P::Running, P::Polling, P::Completed];
        let events = [
            E::PollEntered,
            E::PassPending,
            E::PassAllReady,
            E::PassPanicked,
            E::Dropped,
        ];

        let table = [
            (P::Running, E::PollEntered, Some((P::Polling, A::PollSlots))),
            (P::Running, E::PassPending, None),
            (P::Running, E::PassAllReady, None),
            (P::Running, E::PassPanicked, None),
            (P::Running, E::Dropped, Some((P::Completed, A::Dispose))),
            (P::Polling, E::PollEntered, None),
            (
                P::Polling,
                E::PassPending,
                Some((P::Running, A::RestorePending)),
            ),
            (
                P::Polling,
                E::PassAllReady,
                Some((P::Completed, A::FinishReady)),
            ),
            (
                P::Polling,
                E::PassPanicked,
                Some((P::Completed, A::UnwindCompleted)),
            ),
            (P::Polling, E::Dropped, None),
            (P::Completed, E::PollEntered, Some((P::Completed, A::Trap))),
            (P::Completed, E::PassPending, None),
            (P::Completed, E::PassAllReady, None),
            (P::Completed, E::PassPanicked, None),
            (P::Completed, E::Dropped, Some((P::Completed, A::Dispose))),
        ];

        assert_eq!(table.len(), phases.len() * events.len());
        for (phase, event, expected) in table {
            assert_eq!(
                join_transition(phase, event),
                expected,
                "mismatch for ({phase:?}, {event:?})"
            );
        }
    }
}
