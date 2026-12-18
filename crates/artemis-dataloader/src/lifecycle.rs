//! The lifecycles of the loader, each written down as one explicit state
//! machine with one pure transition function.
//!
//! - [`transition`]: a key's cache entry ([`KeyPhase`]) and what the loader's
//!   bookkeeping owes when a caller evicts it. Model-checked in
//!   `spec/KeyCache.tla`.
//! - [`batch_transition`]: a [`Batch`](crate::slot::Batch) from the moment it
//!   is the loader's pending batch until it is settled ([`BatchPhase`]), and
//!   when its unresolved slots must be aborted so no waiter hangs.
//! - [`waiter_transition`]: one future's registration in a batch's waiter list
//!   ([`WaiterPhase`]), and when it must remove its entry.
//! - [`chunk_dispatch_transition`]: a chunked `dispatch()` call's storage mode
//!   ([`ChunkDispatchPhase`]), governing the one-way `Unified -> Chunked`
//!   switch and prefix flush.
//! - [`wave_transition`]: the chained / re-entrant wave-driver loop shared by
//!   `DataLoader::dispatch` and `LoaderRegistry::dispatch_all` ([`WavePhase`]).
//! - [`pending_queue_transition`]: the pending-queue lifecycle
//!   ([`PendingQueuePhase`]) coupling `pending_keys`, `pending_batch`,
//!   `pending_may_have_dups`, and `has_pending` across enqueues, unwind /
//!   cached-error rollbacks, evictions, dispatches, and loader drops.
//!
//! The batch and waiter machines are model-checked together in
//! `spec/BatchWaiters.tla`, chunked dispatch coordination is model-checked
//! in `spec/ChunkedDispatch.tla`, wave-loop dispatch is model-checked in
//! `spec/WaveDispatch.tla`, and pending-queue coordination is model-checked in
//! `spec/PendingQueue.tla`. `cargo test -p artemis-dataloader lifecycle`
//! checks that the transition tables agree with their specs on every pair.

/// Where a key is in its lifecycle, as far as the cache can tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyPhase {
    /// No cache entry. The next `load` queues the key.
    Absent,
    /// Waiting in the queue for the next `dispatch()`: a `Batch` entry that
    /// points at the pending batch. The key occupies a slot in `pending_keys`.
    Queued,
    /// A `Batch` entry whose batch has left the queue: in flight, or published.
    Dispatched,
    /// Holds a value (or a known miss) directly: primed by the caller.
    Resolved,
}

/// A caller action that pushes a key's entry out of the cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Eviction {
    /// `DataLoader::clear`: the entry is removed.
    Clear,
    /// `DataLoader::prime_overwrite`: the entry is replaced by a value.
    Overwrite,
}

/// Bookkeeping the loader owes after an eviction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Effects {
    /// Advance `cache_mutation_epoch`: some batch can no longer find all of its
    /// slots by looking its keys up in the cache.
    pub(crate) bump_epoch: bool,
    /// Set `pending_may_have_dups`: the key still holds a slot in the queue but
    /// the cache no longer knows, so a later `load` can queue it a second time.
    pub(crate) mark_dups: bool,
}

const NOTHING: Effects = Effects {
    bump_epoch: false,
    mark_dups: false,
};

/// The whole transition table: the phase a key is left in and what the loader
/// must update, for every phase a key can be evicted from.
#[inline]
pub(crate) const fn transition(phase: KeyPhase, eviction: Eviction) -> (KeyPhase, Effects) {
    let next = match eviction {
        Eviction::Clear => KeyPhase::Absent,
        Eviction::Overwrite => KeyPhase::Resolved,
    };
    // The effects depend only on the phase the key is evicted from, never on
    // how: a queued key keeps its slot in `pending_keys` either way.
    let effects = match phase {
        KeyPhase::Absent | KeyPhase::Resolved => NOTHING,
        KeyPhase::Dispatched => Effects {
            bump_epoch: true,
            mark_dups: false,
        },
        KeyPhase::Queued => Effects {
            bump_epoch: true,
            mark_dups: true,
        },
    };
    (next, effects)
}

/// Where a batch is, as seen by whoever owns it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BatchPhase {
    /// `LoaderState::pending_batch`: keys can still join; nothing has run.
    Queued,
    /// Taken by `dispatch()`; its `DispatchGuard` is armed.
    InFlight,
    /// Every slot has an outcome (published or aborted), or will get one from
    /// a publish already under way. Nothing is owed any more.
    Settled,
}

/// Something that happens to the owner of a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BatchEvent {
    /// `dispatch()` takes the pending batch.
    Dispatch,
    /// `dispatch()` returns after publishing every chunk.
    Settle,
    /// The `dispatch()` future is dropped, or the batch loader panics.
    Cancel,
    /// The last `DataLoader` handle is dropped.
    LoaderDropped,
}

/// What the owner must do to the batch after a [`BatchEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BatchEffect {
    Nothing,
    /// Give every unresolved slot the `Aborted` outcome and wake its waiters
    /// (`Batch::abort_unresolved`), so no waiter is left without a way out.
    Abort,
}

/// The batch owner's transition table, for every `(phase, event)` pair.
///
/// A queued batch whose loader is dropped can never be dispatched, so it is
/// aborted exactly like a cancelled dispatch.
#[inline]
pub(crate) const fn batch_transition(
    phase: BatchPhase,
    event: BatchEvent,
) -> (BatchPhase, BatchEffect) {
    use BatchEffect::{Abort, Nothing};
    use BatchEvent::{Cancel, Dispatch, LoaderDropped, Settle};
    use BatchPhase::{InFlight, Queued, Settled};
    match (phase, event) {
        (Queued, LoaderDropped) | (InFlight, Cancel) => (Settled, Abort),
        (InFlight, Settle) | (Settled, _) => (Settled, Nothing),
        // A queued batch is neither settled nor cancelled by a dispatch that
        // never took it.
        (Queued, Settle | Cancel) => (Queued, Nothing),
        // An in-flight batch is no longer the loader's, and `dispatch()`
        // borrows the loader, so it cannot be dropped under it.
        (Queued, Dispatch) | (InFlight, Dispatch | LoaderDropped) => (InFlight, Nothing),
    }
}

/// Where one future (`LoadFuture`, or a single-batch `LoadManyFuture` /
/// `LoadManyOrderedFuture`) is in a batch's waiter list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaiterPhase {
    /// The future owns no entry.
    Unregistered,
    /// It registered its waker on a slot that has no outcome yet: only the
    /// future itself can remove that entry before the slot resolves.
    Registered,
    /// It registered on a slot that already has an outcome: the publisher
    /// takes (or already took) the entry and wakes it.
    RegisteredOnPublished,
}

/// Something that happens to a waiting future.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaiterEvent {
    /// A poll returns `Pending` and must be woken when its slot resolves.
    Park,
    /// A poll returns `Ready` (a value, an error, or an abort panic).
    Finish,
    /// The future is dropped.
    Drop,
}

/// What the future must do to the batch's waiter list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaiterEffect {
    Nothing,
    /// Add an entry, or point the existing one at the new slot and waker.
    Register,
    /// Remove the future's entry (`Batch::unregister`).
    Unregister,
}

/// The waiter transition table, for every `(phase, event)` pair.
///
/// A future that finishes while its entry sits on an unpublished slot (a
/// multi-key future that saw an error on another chunk first) removes the
/// entry, so the batch does not keep its waker alive, or wake it, after it
/// has finished.
#[inline]
pub(crate) const fn waiter_transition(
    phase: WaiterPhase,
    event: WaiterEvent,
) -> (WaiterPhase, WaiterEffect) {
    use WaiterEffect::{Nothing, Register, Unregister};
    use WaiterEvent::{Drop, Finish, Park};
    use WaiterPhase::{Registered, RegisteredOnPublished, Unregistered};
    match (phase, event) {
        (_, Park) => (Registered, Register),
        (Unregistered, Finish | Drop) | (RegisteredOnPublished, Finish) => (Unregistered, Nothing),
        (Registered, Finish | Drop) | (RegisteredOnPublished, Drop) => (Unregistered, Unregister),
    }
}

/// Storage mode of an in-flight chunked dispatch (`dispatch_chunked()`).
///
/// A chunked dispatch starts in [`Unified`](Self::Unified), buffering
/// synchronously ready `Ok` chunks in a flat buffer so an all-synchronous
/// batch resolves via a single `Batch::resolve_all_ok` with zero per-chunk
/// `OnceLock` allocation. On the first chunk that returns `Err` or `Pending`,
/// it switches once to [`Chunked`](Self::Chunked), initializing
/// `Batch::chunked` and flushing every already-completed prefix chunk before
/// publishing any chunk from the current group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChunkDispatchPhase {
    /// No per-chunk storage exists yet; completed prefix groups are buffered in
    /// `unified` and completed earlier slots in the current group are buffered
    /// in `maps`.
    Unified,
    /// `Batch::chunked` has been initialized exactly once and every prior
    /// prefix chunk has been flushed; all chunks publish directly to
    /// `Batch::chunked`.
    Chunked,
    /// All chunks have been published or aborted.
    Settled,
}

/// An event observed by `dispatch_chunked()` / `poll_group_slots()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChunkDispatchEvent {
    /// A chunk future returned `Poll::Ready(Ok(_))`.
    ChunkOk,
    /// A chunk future returned `Poll::Ready(Err(_))`.
    ChunkErr,
    /// A chunk future returned `Poll::Pending`.
    ChunkPending,
    /// Every chunk group finished with no remaining pending futures.
    AllGroupsDone,
}

/// Side effect owed by `dispatch_chunked()` / `poll_group_slots()` for a
/// [`ChunkDispatchEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChunkDispatchEffect {
    /// Keep buffering the `Ok` map in the current group's `maps` array.
    BufferUnified,
    /// Publish this chunk directly to `Batch::chunked`.
    PublishChunk,
    /// Switch `Unified -> Chunked`: call `Batch::init_chunks` once, flush
    /// `unified` (`0..group_start_chunk`), flush `maps[..offset]`, then publish
    /// the triggering `Err` chunk to `Batch::chunked`.
    InitFlushAndPublishChunk,
    /// Switch `Unified -> Chunked`: call `Batch::init_chunks` once, flush
    /// `unified` (`0..group_start_chunk`), and flush `maps[..offset]`.
    InitAndFlush,
    /// All groups finished in `Unified` mode: publish via `Batch::resolve_all_ok`.
    PublishAllUnified,
    /// No storage action required.
    Nothing,
}

/// The chunked dispatch storage transition table, for every `(phase, event)` pair.
///
/// Cancellation and panics are handled independently by `DispatchGuard::drop`
/// via [`batch_transition`]. Matches `ChunkDispatchNext` / `ChunkDispatchFx` in
/// `spec/ChunkedDispatch.tla`.
#[inline]
pub(crate) const fn chunk_dispatch_transition(
    phase: ChunkDispatchPhase,
    event: ChunkDispatchEvent,
) -> (ChunkDispatchPhase, ChunkDispatchEffect) {
    use ChunkDispatchEffect::{
        BufferUnified, InitAndFlush, InitFlushAndPublishChunk, Nothing, PublishAllUnified,
        PublishChunk,
    };
    use ChunkDispatchEvent::{AllGroupsDone, ChunkErr, ChunkOk, ChunkPending};
    use ChunkDispatchPhase::{Chunked, Settled, Unified};
    match (phase, event) {
        (Unified, ChunkOk) => (Unified, BufferUnified),
        (Unified, ChunkErr) => (Chunked, InitFlushAndPublishChunk),
        (Unified, ChunkPending) => (Chunked, InitAndFlush),
        (Unified, AllGroupsDone) => (Settled, PublishAllUnified),
        (Chunked, ChunkOk | ChunkErr) => (Chunked, PublishChunk),
        (Chunked, ChunkPending) => (Chunked, Nothing),
        (Chunked, AllGroupsDone) | (Settled, _) => (Settled, Nothing),
    }
}

/// Explicit lifecycle phase of the chained / re-entrant wave-driver loop
/// shared by [`DataLoader::dispatch`](crate::DataLoader::dispatch) and
/// [`LoaderRegistry::dispatch_all`](crate::LoaderRegistry::dispatch_all).
///
/// Matches `WaveTransition(p, ev)` in `spec/WaveDispatch.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WavePhase {
    /// Ready to poll active waves and spawn chained / re-entrant waves when
    /// keys are pending.
    Polling,
    /// An empty (`Ready(0)`) wave finished during the latest pass without any
    /// non-empty (`Ready(n > 0)`) wave progressing. If pending keys remain,
    /// yield via `wake_by_ref()` instead of spinning.
    AfterEmptyWave,
    /// All active waves completed (or unwound via panic); owns no futures.
    Done,
}

/// Events observed by the wave-driver loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaveEvent {
    /// A fresh `Future::poll` call began (clears any prior `AfterEmptyWave` guard).
    PollEntered,
    /// A poll pass completed every active wave (no waves remain pending).
    PassAllDone,
    /// At least one wave returned `Ready(n > 0)` while >=1 wave remains pending.
    /// Clears `AfterEmptyWave` so newly queued chained keys dispatch immediately.
    PassProgressed,
    /// No wave returned `Ready(n > 0)`, >=1 returned `Ready(0)`, and >=1 remains pending.
    PassEmptyOnly,
    /// Every active wave returned `Poll::Pending`.
    PassQuiet,
    /// Pending keys exist (`has_pending() == true`).
    PendingKeys,
    /// No pending keys exist (`has_pending() == false`).
    NoPendingKeys,
}

/// Side effect prescribed by [`wave_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaveAction {
    /// Poll all active waves once.
    PollPass,
    /// Check whether pending keys exist (`has_pending()`).
    CheckPending,
    /// Spawn newly pending chained / re-entrant wave(s) and run another poll pass.
    SpawnChained,
    /// Call `cx.waker().wake_by_ref()` and return `Poll::Pending`.
    YieldAndWake,
    /// Return `Poll::Pending` (relying on armed wakers).
    ReturnPending,
    /// Return `Poll::Ready(total)`.
    ReturnReady,
}

/// Pure transition table for the wave-driver loop (21 `(WavePhase, WaveEvent)` pairs).
///
/// Mirrors `WaveTransition(p, ev)` in `spec/WaveDispatch.tla`.
#[inline]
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

/// Explicit lifecycle phase of `LoaderState`'s pending queue (`PendingQueue` in
/// `src/loader.rs`), coupling `pending_keys`, `pending_batch`,
/// `pending_may_have_dups`, and `LoaderInner::has_pending`.
///
/// Matches `PendingQueueTransition(p, ev)` in `spec/PendingQueue.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingQueuePhase {
    /// No keys queued, no open `PendingBatch`, `may_have_dups == false`, and
    /// `has_pending == false`.
    Empty,
    /// At least one key is queued (`keys.len() >= 1`), `batch` is open, and
    /// `has_pending == true`.
    Open,
}

/// Events acting on `LoaderState`'s pending queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingQueueEvent {
    /// Push a key into the pending queue (opening a batch if `Empty`).
    EnqueueKey,
    /// Roll back an unwound or cached-error-short-circuited enqueue whose
    /// pre-call queue length was `0` (closing any newly-opened batch).
    RollbackToEmpty,
    /// Roll back an unwound or cached-error-short-circuited enqueue whose
    /// pre-call queue length was `> 0` (keeping prior keys and open batch).
    RollbackKeepOpen,
    /// Mark `may_have_dups = true` (eviction of a queued key or uncached
    /// no-dedup enqueue).
    MarkDups,
    /// `dispatch_once` drains the pending queue to start a batch.
    Drain,
    /// `LoaderInner::drop` tears down the last handle to the loader.
    LoaderDropped,
}

/// Side effect prescribed by [`pending_queue_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingQueueEffect {
    /// No state change required.
    Nothing,
    /// Allocate a fresh `PendingBatch` (and register it in `BatchTable` when
    /// caching), transition `Empty -> Open` with the first key, and store
    /// `has_pending = true`.
    OpenBatchAndSetHasPending,
    /// Append the key to the already-open `keys` vector (`has_pending` is
    /// already `true`).
    AppendToOpen,
    /// Remove rolled-back keys from `index`, pop any newly-pushed cached batch
    /// from `BatchTable`, transition `Open -> Empty`, and store
    /// `has_pending = false`.
    CloseAndClearHasPending,
    /// Remove rolled-back keys from `index`, truncate `keys` back to its
    /// pre-call length, and restore `may_have_dups` to its pre-call value.
    TruncateOpen,
    /// Set `may_have_dups = true` on the open queue.
    MarkMayHaveDups,
    /// Take `(keys, batch, may_have_dups)`, transition `Open -> Empty`, and
    /// store `has_pending = false`.
    DrainAndClearHasPending,
    /// Take `batch`, transition `Open -> Empty`, store `has_pending = false`,
    /// and abort unresolved slots via [`batch_transition`].
    AbortAndClearHasPending,
}

/// Pure transition table for `LoaderState`'s pending queue (12
/// `(PendingQueuePhase, PendingQueueEvent)` pairs).
///
/// Mirrors `PendingQueueTransition(p, ev)` in `spec/PendingQueue.tla`.
#[inline]
pub(crate) const fn pending_queue_transition(
    phase: PendingQueuePhase,
    event: PendingQueueEvent,
) -> Option<(PendingQueuePhase, PendingQueueEffect)> {
    use PendingQueueEffect as Fx;
    use PendingQueueEvent as E;
    use PendingQueuePhase as P;

    match (phase, event) {
        (P::Empty, E::EnqueueKey) => Some((P::Open, Fx::OpenBatchAndSetHasPending)),
        (P::Empty, E::RollbackToEmpty | E::MarkDups | E::Drain | E::LoaderDropped) => {
            Some((P::Empty, Fx::Nothing))
        }
        (P::Empty, E::RollbackKeepOpen) => None,
        (P::Open, E::EnqueueKey) => Some((P::Open, Fx::AppendToOpen)),
        (P::Open, E::RollbackToEmpty) => Some((P::Empty, Fx::CloseAndClearHasPending)),
        (P::Open, E::RollbackKeepOpen) => Some((P::Open, Fx::TruncateOpen)),
        (P::Open, E::MarkDups) => Some((P::Open, Fx::MarkMayHaveDups)),
        (P::Open, E::Drain) => Some((P::Empty, Fx::DrainAndClearHasPending)),
        (P::Open, E::LoaderDropped) => Some((P::Empty, Fx::AbortAndClearHasPending)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins every `(PendingQueuePhase, PendingQueueEvent)` pair (12 rows) of
    /// `pending_queue_transition` to `PendingQueueTransition(p, ev)` in
    /// `spec/PendingQueue.tla`.
    #[test]
    fn pending_queue_transition_agrees_with_spec_on_every_pair() {
        use PendingQueueEffect as Fx;
        use PendingQueueEvent as E;
        use PendingQueuePhase as P;

        let phases = [P::Empty, P::Open];
        let events = [
            E::EnqueueKey,
            E::RollbackToEmpty,
            E::RollbackKeepOpen,
            E::MarkDups,
            E::Drain,
            E::LoaderDropped,
        ];

        let expected = |p: P, e: E| -> Option<(P, Fx)> {
            match (p, e) {
                (P::Empty, E::EnqueueKey) => Some((P::Open, Fx::OpenBatchAndSetHasPending)),
                (P::Empty, E::RollbackToEmpty | E::MarkDups | E::Drain | E::LoaderDropped) => {
                    Some((P::Empty, Fx::Nothing))
                }
                (P::Empty, E::RollbackKeepOpen) => None,
                (P::Open, E::EnqueueKey) => Some((P::Open, Fx::AppendToOpen)),
                (P::Open, E::RollbackToEmpty) => Some((P::Empty, Fx::CloseAndClearHasPending)),
                (P::Open, E::RollbackKeepOpen) => Some((P::Open, Fx::TruncateOpen)),
                (P::Open, E::MarkDups) => Some((P::Open, Fx::MarkMayHaveDups)),
                (P::Open, E::Drain) => Some((P::Empty, Fx::DrainAndClearHasPending)),
                (P::Open, E::LoaderDropped) => Some((P::Empty, Fx::AbortAndClearHasPending)),
            }
        };

        let mut checked = 0;
        for &p in &phases {
            for &e in &events {
                assert_eq!(
                    pending_queue_transition(p, e),
                    expected(p, e),
                    "mismatch on ({p:?}, {e:?})"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 12);
    }

    /// Pins every `(WavePhase, WaveEvent)` pair (21 rows) of `wave_transition`
    /// to `WaveTransition(p, ev)` in `spec/WaveDispatch.tla`.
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
                    "mismatch on ({p:?}, {e:?})"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 21);
    }
}
