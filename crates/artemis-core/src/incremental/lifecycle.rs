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
