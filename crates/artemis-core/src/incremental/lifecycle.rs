//! The explicit lifecycles of incremental delivery, as transition tables.
//!
//! Two state machines, each a pure `const fn` table that the publisher
//! drives with `expect`: an impossible transition is a bug that panics
//! instead of silently corrupting the response.
//!
//! **The response** ([`PublisherPhase`]):
//!
//! ```text
//! Initial ──InitialWithPending──▶ Outstanding ──Payload──▶ Outstanding
//!    │                                │
//!    └──InitialComplete──▶ Completed ◀┘ LastPayload
//! any non-terminal ──Cancel──▶ Cancelled      any non-terminal ──Panic──▶ Failed
//! ```
//!
//! - `Initial`: the initial result is executing; nothing was sent.
//! - `Outstanding`: the initial payload was produced and deferred fragments
//!   or streams are pending; their work executes while the consumer polls.
//! - `Completed`: no work is left, request lifecycle hooks ended
//!   (`on_request_end`), and the final payload (`hasNext: false`, or the
//!   single complete result) was handed over in the same poll; the stream
//!   ends. Terminal.
//! - `Cancelled`: dropped or closed before completing; all pending work,
//!   async item streams and request hooks (`on_request_cancelled`) were
//!   dropped. Terminal.
//! - `Failed`: a resolver, item stream or `on_request_end` hook panicked;
//!   the unwind dropped everything and the stream is finished. Terminal.
//!
//! **Each deferred fragment, deferred grouped field set and stream**
//! ([`RecordPhase`]):
//!
//! ```text
//! Pending ──Release──▶ Executing ──Settle──▶ Settled ──Deliver──▶ Delivered
//!    │                     │  └───────────Deliver──────────────▶ Delivered
//!    │                     └──Fail──▶ Errored
//!    └──Fail──▶ Failed ──Release──▶ Errored
//! Pending | Executing | Settled | Failed ──Cancel──▶ Cancelled
//! ```
//!
//! - `Pending`: created by an execution unit, not yet announced (its parent
//!   fragment has not completed). A grouped field set is `Pending` until
//!   one of its fragments is released.
//! - `Executing`: announced (`pending` entry sent) and its work runs: a
//!   fragment's grouped field sets, a grouped field set's fields, a
//!   stream's item batches.
//! - `Settled` (grouped field sets only): finished, its result held until
//!   the first of its fragments completes.
//! - `Delivered`: its results were delivered and (fragments, streams) its
//!   `completed` entry sent.
//! - `Errored`: failed as a whole: `completed` with `errors` (fragments,
//!   streams), or a grouped field set whose fields nulled the fragment
//!   boundary.
//! - `Failed` (fragments only): a grouped field set it shares with an
//!   announced fragment failed before it was announced. It runs nothing
//!   (its other work was cancelled) and holds the errors; when its parent
//!   completes it is announced and completed with them in the same payload
//!   (graphql-js "Announces a nested fragment before completing its shared
//!   failure"), and if its parent fails it is cancelled unannounced.
//! - `Cancelled`: dropped without delivering, because its parent failed, its
//!   data became unreachable (a null bubbled above it) or the consumer
//!   cancelled the response. Its work is dropped immediately.

/// Where an incremental response is (see the [module docs](self)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum PublisherPhase {
    Initial,
    Outstanding,
    Completed,
    Cancelled,
    Failed,
}

/// What the publisher observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum PublisherEvent {
    /// The initial result is ready and announces pending work.
    InitialWithPending,
    /// The initial result is ready and nothing is pending: request hooks ended
    /// and the single, complete result is handed over synchronously.
    InitialComplete,
    /// A subsequent payload with `hasNext: true` is ready.
    Payload,
    /// The last payload (`hasNext: false`) is ready: request hooks ended and
    /// the final payload is handed over synchronously.
    LastPayload,
    /// The consumer dropped or closed the stream.
    Cancel,
    /// A resolver, item stream, or `on_request_end` hook panicked while the
    /// stream was polled (or the stream was dropped during an unwind).
    Panic,
}

/// The response's transition table. `None` for pairs that cannot happen.
pub(crate) const fn publisher_transition(
    phase: PublisherPhase,
    event: PublisherEvent,
) -> Option<PublisherPhase> {
    use PublisherEvent as E;
    use PublisherPhase as P;
    Some(match (phase, event) {
        (P::Initial, E::InitialWithPending) | (P::Outstanding, E::Payload) => P::Outstanding,
        (P::Initial, E::InitialComplete) | (P::Outstanding, E::LastPayload) => P::Completed,
        (P::Initial | P::Outstanding, E::Cancel) => P::Cancelled,
        (P::Initial | P::Outstanding, E::Panic) => P::Failed,
        (P::Completed | P::Cancelled | P::Failed, E::Cancel | E::Panic) => phase,
        _ => return None,
    })
}

/// Where a deferred fragment, grouped field set or stream is (see the
/// [module docs](self)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum RecordPhase {
    Pending,
    Executing,
    Settled,
    Delivered,
    Errored,
    Cancelled,
    Failed,
}

/// What happened to a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum RecordEvent {
    /// Announced: its parent completed (or it belongs to the initial result).
    Release,
    /// A grouped field set finished; its result waits for delivery.
    Settle,
    /// Its results were delivered and it completed.
    Deliver,
    /// It failed as a whole.
    Fail,
    /// Its parent failed, its data became unreachable, or the response was
    /// cancelled.
    Cancel,
}

/// The record transition table. `None` for pairs that cannot happen.
pub(crate) const fn record_transition(
    phase: RecordPhase,
    event: RecordEvent,
) -> Option<RecordPhase> {
    use RecordEvent as E;
    use RecordPhase as P;
    Some(match (phase, event) {
        (P::Pending, E::Release) => P::Executing,
        (P::Executing, E::Settle) => P::Settled,
        (P::Executing | P::Settled, E::Deliver) => P::Delivered,
        (P::Executing, E::Fail) | (P::Failed, E::Release) => P::Errored,
        (P::Pending, E::Fail) => P::Failed,
        (P::Pending | P::Executing | P::Settled | P::Failed, E::Cancel) => P::Cancelled,
        (P::Delivered | P::Errored | P::Cancelled, E::Cancel) => phase,
        _ => return None,
    })
}

impl RecordPhase {
    /// `true` while the record can still run work and produce results.
    pub(crate) const fn is_live(self) -> bool {
        matches!(self, Self::Pending | Self::Executing | Self::Settled)
    }

    /// `true` while the record still owes the client output: it is live,
    /// or it failed and still has to be announced and completed.
    pub(crate) const fn owes_output(self) -> bool {
        self.is_live() || matches!(self, Self::Failed)
    }
}

/// Explicit lifecycle phase of [`IncrementalStream`](super::publisher::IncrementalStream).
///
/// Replaces the implicit `(publisher.is_some(), timeout.emitted_any)` flags so
/// whether an initial payload has already been yielded (determining
/// `request_timeout_response` vs `incremental_timeout_response` on timeout) is
/// a single source of truth.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum StreamPhase {
    /// No payload has been yielded yet; initial execution is still running.
    BeforeInitial,
    /// At least one `hasNext: true` payload has been yielded; deferred/streamed
    /// follow-up work is running.
    Streaming,
    /// Terminal payload, timeout payload, drop, or panic ended the stream.
    /// All further polls are fused (`Poll::Ready(None)`).
    Done,
}

/// Events driving [`stream_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum StreamEvent {
    /// Timeout budget expired or armed sleep fired before polling the publisher.
    PreTimeout,
    /// `publisher.poll` returned `Pending` and deposited a non-terminal payload.
    PublisherPendingPayload,
    /// `publisher.poll` returned `Pending` with no payload and budget not expired.
    PublisherPendingNoPayload,
    /// `publisher.poll` returned `Pending` with no payload, then budget expired
    /// or the newly armed sleep was immediately ready.
    PublisherPendingTimeout,
    /// `publisher.poll` returned `Ready(())` after `owned_hooks.finish(None)`
    /// and `out.finish_with(final_payload)` deposited the terminal payload.
    PublisherFinishedWithPayload,
    /// `publisher.poll` returned `Ready(())` without calling `finish_with`
    /// because the cooperative cancellation check aborted before `on_request_end`.
    PublisherFinishedCancelled,
    /// `publisher.poll` unwound with a panic.
    PublisherPanic,
    /// `IncrementalStream` is being dropped.
    Drop,
}

/// Side effect prescribed by [`stream_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum StreamAction {
    /// Yield the non-terminal payload and stay active in [`StreamPhase::Streaming`].
    YieldPayload,
    /// Lazily arm the timeout sleep (if timed) and return `Poll::Pending`.
    ArmSleepAndPend,
    /// Disarm the cancellation guard, drop the publisher, and yield the terminal payload.
    DisarmAndYieldFinal,
    /// Cancel guard BEFORE dropping publisher, transition `Shared.phase` via
    /// `Cancel`, and yield `request_timeout_response()`.
    AbortRequestTimeout,
    /// Cancel guard BEFORE dropping publisher, transition `Shared.phase` via
    /// `Cancel`, and yield `incremental_timeout_response()` (`hasNext: false`).
    AbortIncrementalTimeout,
    /// Cancel guard BEFORE dropping publisher and transition `Shared.phase` via `Panic`.
    RecordPanicAndDrop,
    /// Cancel guard BEFORE dropping publisher and transition `Shared.phase` via `Cancel`/`Panic`.
    CancelOnDrop,
    /// Fused post-terminal poll: return `Poll::Ready(None)`.
    ReturnNone,
    /// Already `Done`; no cleanup needed.
    Noop,
}

/// Pure transition table for `IncrementalStream` (24 `(StreamPhase, StreamEvent)` pairs).
///
/// Mirrors `StreamTransition(p, ev)` in `spec/StreamTimeout.tla`.
pub(crate) const fn stream_transition(
    phase: StreamPhase,
    event: StreamEvent,
) -> (StreamPhase, StreamAction) {
    use StreamAction as A;
    use StreamEvent as E;
    use StreamPhase as P;
    match (phase, event) {
        (
            P::BeforeInitial,
            E::PreTimeout | E::PublisherPendingTimeout | E::PublisherFinishedCancelled,
        ) => (P::Done, A::AbortRequestTimeout),
        (
            P::Streaming,
            E::PreTimeout | E::PublisherPendingTimeout | E::PublisherFinishedCancelled,
        ) => (P::Done, A::AbortIncrementalTimeout),
        (P::BeforeInitial | P::Streaming, E::PublisherPendingPayload) => {
            (P::Streaming, A::YieldPayload)
        }
        (P::BeforeInitial, E::PublisherPendingNoPayload) => (P::BeforeInitial, A::ArmSleepAndPend),
        (P::Streaming, E::PublisherPendingNoPayload) => (P::Streaming, A::ArmSleepAndPend),
        (P::BeforeInitial | P::Streaming, E::PublisherFinishedWithPayload) => {
            (P::Done, A::DisarmAndYieldFinal)
        }
        (P::BeforeInitial | P::Streaming, E::PublisherPanic) => (P::Done, A::RecordPanicAndDrop),
        (P::BeforeInitial | P::Streaming, E::Drop) => (P::Done, A::CancelOnDrop),
        (P::Done, E::Drop) => (P::Done, A::Noop),
        (
            P::Done,
            E::PreTimeout
            | E::PublisherPendingPayload
            | E::PublisherPendingNoPayload
            | E::PublisherPendingTimeout
            | E::PublisherFinishedWithPayload
            | E::PublisherFinishedCancelled
            | E::PublisherPanic,
        ) => (P::Done, A::ReturnNone),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(clippy::too_many_lines)]
    fn stream_table_is_pinned() {
        use StreamAction as A;
        use StreamEvent as E;
        use StreamPhase as P;

        let expected = [
            (
                P::BeforeInitial,
                E::PreTimeout,
                P::Done,
                A::AbortRequestTimeout,
            ),
            (
                P::BeforeInitial,
                E::PublisherPendingPayload,
                P::Streaming,
                A::YieldPayload,
            ),
            (
                P::BeforeInitial,
                E::PublisherPendingNoPayload,
                P::BeforeInitial,
                A::ArmSleepAndPend,
            ),
            (
                P::BeforeInitial,
                E::PublisherPendingTimeout,
                P::Done,
                A::AbortRequestTimeout,
            ),
            (
                P::BeforeInitial,
                E::PublisherFinishedWithPayload,
                P::Done,
                A::DisarmAndYieldFinal,
            ),
            (
                P::BeforeInitial,
                E::PublisherFinishedCancelled,
                P::Done,
                A::AbortRequestTimeout,
            ),
            (
                P::BeforeInitial,
                E::PublisherPanic,
                P::Done,
                A::RecordPanicAndDrop,
            ),
            (P::BeforeInitial, E::Drop, P::Done, A::CancelOnDrop),
            (
                P::Streaming,
                E::PreTimeout,
                P::Done,
                A::AbortIncrementalTimeout,
            ),
            (
                P::Streaming,
                E::PublisherPendingPayload,
                P::Streaming,
                A::YieldPayload,
            ),
            (
                P::Streaming,
                E::PublisherPendingNoPayload,
                P::Streaming,
                A::ArmSleepAndPend,
            ),
            (
                P::Streaming,
                E::PublisherPendingTimeout,
                P::Done,
                A::AbortIncrementalTimeout,
            ),
            (
                P::Streaming,
                E::PublisherFinishedWithPayload,
                P::Done,
                A::DisarmAndYieldFinal,
            ),
            (
                P::Streaming,
                E::PublisherFinishedCancelled,
                P::Done,
                A::AbortIncrementalTimeout,
            ),
            (
                P::Streaming,
                E::PublisherPanic,
                P::Done,
                A::RecordPanicAndDrop,
            ),
            (P::Streaming, E::Drop, P::Done, A::CancelOnDrop),
            (P::Done, E::PreTimeout, P::Done, A::ReturnNone),
            (P::Done, E::PublisherPendingPayload, P::Done, A::ReturnNone),
            (
                P::Done,
                E::PublisherPendingNoPayload,
                P::Done,
                A::ReturnNone,
            ),
            (P::Done, E::PublisherPendingTimeout, P::Done, A::ReturnNone),
            (
                P::Done,
                E::PublisherFinishedWithPayload,
                P::Done,
                A::ReturnNone,
            ),
            (
                P::Done,
                E::PublisherFinishedCancelled,
                P::Done,
                A::ReturnNone,
            ),
            (P::Done, E::PublisherPanic, P::Done, A::ReturnNone),
            (P::Done, E::Drop, P::Done, A::Noop),
        ];
        assert_eq!(expected.len(), 3 * 8);
        for (phase, event, want_phase, want_action) in expected {
            assert_eq!(
                stream_transition(phase, event),
                (want_phase, want_action),
                "stream_transition({phase:?}, {event:?})"
            );
        }
    }
}
