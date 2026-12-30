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
//! - [`run_driver_transition`]: the standalone `run_with_dispatch` future
//!   driver ([`RunDriverPhase`]) coordinating an arbitrary inner future with
//!   concurrent dispatch waves.
//!
//! The batch and waiter machines are model-checked together in
//! `spec/BatchWaiters.tla`, chunked dispatch coordination is model-checked
//! in `spec/ChunkedDispatch.tla`, wave-loop dispatch is model-checked in
//! `spec/WaveDispatch.tla`, pending-queue coordination is model-checked in
//! `spec/PendingQueue.tla`, and the standalone `run_with_dispatch` driver is
//! model-checked in `spec/RunDriver.tla`. No unit test compares the transition
//! tables to their specs, so change both together.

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
#[deny(clippy::wildcard_enum_match_arm)]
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
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn batch_transition(
    phase: BatchPhase,
    event: BatchEvent,
) -> (BatchPhase, BatchEffect) {
    use BatchEffect::{Abort, Nothing};
    use BatchEvent::{Cancel, Dispatch, LoaderDropped, Settle};
    use BatchPhase::{InFlight, Queued, Settled};
    match phase {
        Queued => match event {
            Dispatch => (InFlight, Nothing),
            // A queued batch is neither settled nor cancelled by a dispatch that
            // never took it.
            Settle | Cancel => (Queued, Nothing),
            LoaderDropped => (Settled, Abort),
        },
        InFlight => match event {
            // An in-flight batch is no longer the loader's, and `dispatch()`
            // borrows the loader, so it cannot be dropped under it.
            Dispatch | LoaderDropped => (InFlight, Nothing),
            Settle => (Settled, Nothing),
            Cancel => (Settled, Abort),
        },
        Settled => match event {
            Dispatch | Settle | Cancel | LoaderDropped => (Settled, Nothing),
        },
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
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn waiter_transition(
    phase: WaiterPhase,
    event: WaiterEvent,
) -> (WaiterPhase, WaiterEffect) {
    use WaiterEffect::{Nothing, Register, Unregister};
    use WaiterEvent::{Drop, Finish, Park};
    use WaiterPhase::{Registered, RegisteredOnPublished, Unregistered};
    match phase {
        Unregistered => match event {
            Park => (Registered, Register),
            Finish | Drop => (Unregistered, Nothing),
        },
        Registered => match event {
            Park => (Registered, Register),
            Finish | Drop => (Unregistered, Unregister),
        },
        RegisteredOnPublished => match event {
            Park => (Registered, Register),
            Finish => (Unregistered, Nothing),
            Drop => (Unregistered, Unregister),
        },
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
///
/// A dispatch with a [`LoaderObserver`](crate::LoaderObserver) attached starts
/// in [`Chunked`](Self::Chunked) instead, so each chunk is published before its
/// `on_batch_end` fires.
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
#[deny(clippy::wildcard_enum_match_arm)]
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
    match phase {
        Unified => match event {
            ChunkOk => (Unified, BufferUnified),
            ChunkErr => (Chunked, InitFlushAndPublishChunk),
            ChunkPending => (Chunked, InitAndFlush),
            AllGroupsDone => (Settled, PublishAllUnified),
        },
        Chunked => match event {
            ChunkOk | ChunkErr => (Chunked, PublishChunk),
            ChunkPending => (Chunked, Nothing),
            AllGroupsDone => (Settled, Nothing),
        },
        Settled => match event {
            ChunkOk | ChunkErr | ChunkPending | AllGroupsDone => (Settled, Nothing),
        },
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
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn wave_transition(
    phase: WavePhase,
    event: WaveEvent,
) -> Option<(WavePhase, WaveAction)> {
    use WaveAction as A;
    use WaveEvent as E;
    use WavePhase as P;

    match phase {
        P::Polling => match event {
            E::PollEntered | E::PassProgressed => Some((P::Polling, A::PollPass)),
            E::PassAllDone => Some((P::Done, A::ReturnReady)),
            E::PassEmptyOnly => Some((P::AfterEmptyWave, A::CheckPending)),
            E::PassQuiet => Some((P::Polling, A::CheckPending)),
            E::PendingKeys => Some((P::Polling, A::SpawnChained)),
            E::NoPendingKeys => Some((P::Polling, A::ReturnPending)),
        },
        P::AfterEmptyWave => match event {
            E::PollEntered | E::PassProgressed => Some((P::Polling, A::PollPass)),
            E::PassAllDone => Some((P::Done, A::ReturnReady)),
            E::PassEmptyOnly | E::PassQuiet => Some((P::AfterEmptyWave, A::CheckPending)),
            E::PendingKeys => Some((P::Polling, A::YieldAndWake)),
            E::NoPendingKeys => Some((P::Polling, A::ReturnPending)),
        },
        P::Done => match event {
            E::PollEntered
            | E::PassAllDone
            | E::PassProgressed
            | E::PassEmptyOnly
            | E::PassQuiet
            | E::PendingKeys
            | E::NoPendingKeys => None,
        },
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
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn pending_queue_transition(
    phase: PendingQueuePhase,
    event: PendingQueueEvent,
) -> Option<(PendingQueuePhase, PendingQueueEffect)> {
    use PendingQueueEffect as Fx;
    use PendingQueueEvent as E;
    use PendingQueuePhase as P;

    match phase {
        P::Empty => match event {
            E::EnqueueKey => Some((P::Open, Fx::OpenBatchAndSetHasPending)),
            E::RollbackToEmpty | E::MarkDups | E::Drain | E::LoaderDropped => {
                Some((P::Empty, Fx::Nothing))
            }
            E::RollbackKeepOpen => None,
        },
        P::Open => match event {
            E::EnqueueKey => Some((P::Open, Fx::AppendToOpen)),
            E::RollbackToEmpty => Some((P::Empty, Fx::CloseAndClearHasPending)),
            E::RollbackKeepOpen => Some((P::Open, Fx::TruncateOpen)),
            E::MarkDups => Some((P::Open, Fx::MarkMayHaveDups)),
            E::Drain => Some((P::Empty, Fx::DrainAndClearHasPending)),
            E::LoaderDropped => Some((P::Empty, Fx::AbortAndClearHasPending)),
        },
    }
}

/// Explicit lifecycle phase of the standalone `run_with_dispatch` future
/// driver shared by [`DataLoader::run_with_dispatch`](crate::DataLoader::run_with_dispatch)
/// and [`LoaderRegistry::run_with_dispatch`](crate::LoaderRegistry::run_with_dispatch).
///
/// Matches `RunDriverTransition(p, ev)` in `spec/RunDriver.tla`.
///
/// Storage alignment invariant:
/// - `Idle`, `IdleAfterEmptyWave`, and `StartingWaves` correspond to `RunStorage::Idle`.
/// - `DispatchingFresh`, `DispatchingFutPolled`, `DispatchingAfterEmptyWave`,
///   and `SpawningWaves` correspond to `RunStorage::Dispatching`.
/// - `Done` corresponds to `RunStorage::Done`.
///
/// Only `Idle`, `DispatchingFresh`, and `Done` persist across `Poll::Pending`
/// boundaries; all other phases are strictly intra-poll and normalize on
/// `ReturnPending` / `YieldAndWake`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunDriverPhase {
    /// No dispatch waves are currently in flight; only the inner future is active.
    Idle,
    /// No dispatch waves are currently in flight, and an empty (`Ready(0)`)
    /// wave finished during the current `poll()` call without progress. If the
    /// inner future stays pending while pending keys remain, yield via
    /// `wake_by_ref()` rather than spinning.
    IdleAfterEmptyWave,
    /// No dispatch waves are in flight yet; collecting the initial wave set
    /// from `WaveSource::collect_pending()`.
    StartingWaves,
    /// At least one dispatch wave is in flight concurrently alongside the inner
    /// future, and the inner future has not yet been polled since poll entry or
    /// since active waves last made progress.
    DispatchingFresh,
    /// At least one dispatch wave is in flight, and the inner future has
    /// already been polled since the last wave progress.
    DispatchingFutPolled,
    /// At least one dispatch wave is in flight, and an empty (`Ready(0)`) wave
    /// finished without any `n > 0` progress in this `poll()` call; awaiting
    /// either the `PollFut` or `CheckPending` outcome to yield or park.
    DispatchingAfterEmptyWave,
    /// At least one dispatch wave is in flight; appending newly queued wave(s)
    /// via `WaveSource::spawn_pending_into()`.
    SpawningWaves,
    /// The inner future completed (or unwound via panic); owns no live futures.
    Done,
}

/// Events observed by the standalone `run_with_dispatch` driver loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunDriverEvent {
    /// A fresh `Future::poll` call began.
    PollEntered,
    /// The inner future returned `Poll::Ready(output)`.
    FutReady,
    /// The inner future returned `Poll::Pending` with `has_pending() == true`.
    FutPendingWithKeys,
    /// The inner future returned `Poll::Pending` with `has_pending() == false`.
    FutPendingIdle,
    /// All active dispatch waves finished with `total > 0`.
    WavesAllDoneNonEmpty,
    /// All active dispatch waves finished with `total == 0`.
    WavesAllDoneEmpty,
    /// At least one active wave finished with `n > 0` while >=1 remains pending.
    WavesProgressed,
    /// Every active wave returned `Poll::Pending`.
    WavesPendingQuiet,
    /// No wave finished with `n > 0`, >=1 finished with `0`, and >=1 remains pending.
    WavesPendingEmptyOnly,
    /// `collect_pending()` returned `Some(active)` or `spawn_pending_into()` returned `true`.
    WavesCollected,
    /// Another task concurrently drained pending keys (`collect_pending()` returned `None`
    /// or `spawn_pending_into()` returned `false`).
    WavesDrained,
    /// Pending keys exist (`has_pending() == true`).
    PendingKeys,
    /// No pending keys exist (`has_pending() == false`).
    NoPendingKeys,
}

/// Side effect prescribed by [`run_driver_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunDriverAction {
    /// Poll the inner future once.
    PollFut,
    /// Poll all active dispatch waves once.
    PollWaves,
    /// Start the initial active wave set from `Idle` (`collect_pending()`).
    StartWaves,
    /// Append newly queued wave(s) into the active wave set (`spawn_pending_into()`).
    SpawnWaves,
    /// Inspect `has_pending()` to decide whether to spawn chained waves or park.
    CheckPending,
    /// Call `cx.waker().wake_by_ref()` and return `Poll::Pending`.
    YieldAndWake,
    /// Return `Poll::Pending` (relying on armed wakers).
    ReturnPending,
    /// Return `Poll::Ready(output)` (dropping any remaining active waves).
    ReturnReady,
}

/// Pure transition table for the standalone `run_with_dispatch` driver
/// (104 `(RunDriverPhase, RunDriverEvent)` pairs: 32 reachable transitions,
/// 72 rejected pairs).
///
/// Mirrors `RunDriverTransition(p, ev)` in `spec/RunDriver.tla`.
#[inline]
#[allow(clippy::too_many_lines)]
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn run_driver_transition(
    phase: RunDriverPhase,
    event: RunDriverEvent,
) -> Option<(RunDriverPhase, RunDriverAction)> {
    use RunDriverAction as A;
    use RunDriverEvent as E;
    use RunDriverPhase as P;

    match phase {
        P::Idle => match event {
            E::PollEntered => Some((P::Idle, A::PollFut)),
            E::FutReady => Some((P::Done, A::ReturnReady)),
            E::FutPendingWithKeys => Some((P::StartingWaves, A::StartWaves)),
            E::FutPendingIdle => Some((P::Idle, A::ReturnPending)),
            E::WavesAllDoneNonEmpty
            | E::WavesAllDoneEmpty
            | E::WavesProgressed
            | E::WavesPendingQuiet
            | E::WavesPendingEmptyOnly
            | E::WavesCollected
            | E::WavesDrained
            | E::PendingKeys
            | E::NoPendingKeys => None,
        },
        P::IdleAfterEmptyWave => match event {
            E::FutReady => Some((P::Done, A::ReturnReady)),
            E::FutPendingWithKeys => Some((P::Idle, A::YieldAndWake)),
            E::FutPendingIdle => Some((P::Idle, A::ReturnPending)),
            E::PollEntered
            | E::WavesAllDoneNonEmpty
            | E::WavesAllDoneEmpty
            | E::WavesProgressed
            | E::WavesPendingQuiet
            | E::WavesPendingEmptyOnly
            | E::WavesCollected
            | E::WavesDrained
            | E::PendingKeys
            | E::NoPendingKeys => None,
        },
        P::StartingWaves => match event {
            E::WavesCollected => Some((P::DispatchingFutPolled, A::PollWaves)),
            E::WavesDrained => Some((P::Idle, A::ReturnPending)),
            E::PollEntered
            | E::FutReady
            | E::FutPendingWithKeys
            | E::FutPendingIdle
            | E::WavesAllDoneNonEmpty
            | E::WavesAllDoneEmpty
            | E::WavesProgressed
            | E::WavesPendingQuiet
            | E::WavesPendingEmptyOnly
            | E::PendingKeys
            | E::NoPendingKeys => None,
        },
        P::DispatchingFresh => match event {
            E::PollEntered | E::WavesProgressed => Some((P::DispatchingFresh, A::PollWaves)),
            E::FutReady => Some((P::Done, A::ReturnReady)),
            E::FutPendingWithKeys => Some((P::SpawningWaves, A::SpawnWaves)),
            E::FutPendingIdle => Some((P::DispatchingFresh, A::ReturnPending)),
            E::WavesAllDoneNonEmpty => Some((P::Idle, A::PollFut)),
            E::WavesAllDoneEmpty => Some((P::IdleAfterEmptyWave, A::PollFut)),
            E::WavesPendingQuiet => Some((P::DispatchingFresh, A::PollFut)),
            E::WavesPendingEmptyOnly => Some((P::DispatchingAfterEmptyWave, A::PollFut)),
            E::WavesCollected | E::WavesDrained | E::PendingKeys | E::NoPendingKeys => None,
        },
        P::DispatchingFutPolled => match event {
            E::WavesProgressed => Some((P::DispatchingFresh, A::PollWaves)),
            E::WavesAllDoneNonEmpty => Some((P::Idle, A::PollFut)),
            E::WavesAllDoneEmpty => Some((P::IdleAfterEmptyWave, A::PollFut)),
            E::WavesPendingQuiet => Some((P::DispatchingFutPolled, A::CheckPending)),
            E::WavesPendingEmptyOnly => Some((P::DispatchingAfterEmptyWave, A::CheckPending)),
            E::PendingKeys => Some((P::SpawningWaves, A::SpawnWaves)),
            E::NoPendingKeys => Some((P::DispatchingFresh, A::ReturnPending)),
            E::PollEntered
            | E::FutReady
            | E::FutPendingWithKeys
            | E::FutPendingIdle
            | E::WavesCollected
            | E::WavesDrained => None,
        },
        P::DispatchingAfterEmptyWave => match event {
            E::FutReady => Some((P::Done, A::ReturnReady)),
            E::FutPendingWithKeys | E::PendingKeys => Some((P::DispatchingFresh, A::YieldAndWake)),
            E::FutPendingIdle | E::NoPendingKeys => Some((P::DispatchingFresh, A::ReturnPending)),
            E::PollEntered
            | E::WavesAllDoneNonEmpty
            | E::WavesAllDoneEmpty
            | E::WavesProgressed
            | E::WavesPendingQuiet
            | E::WavesPendingEmptyOnly
            | E::WavesCollected
            | E::WavesDrained => None,
        },
        P::SpawningWaves => match event {
            E::WavesCollected => Some((P::DispatchingFutPolled, A::PollWaves)),
            E::WavesDrained => Some((P::DispatchingFresh, A::ReturnPending)),
            E::PollEntered
            | E::FutReady
            | E::FutPendingWithKeys
            | E::FutPendingIdle
            | E::WavesAllDoneNonEmpty
            | E::WavesAllDoneEmpty
            | E::WavesProgressed
            | E::WavesPendingQuiet
            | E::WavesPendingEmptyOnly
            | E::PendingKeys
            | E::NoPendingKeys => None,
        },
        P::Done => match event {
            E::PollEntered
            | E::FutReady
            | E::FutPendingWithKeys
            | E::FutPendingIdle
            | E::WavesAllDoneNonEmpty
            | E::WavesAllDoneEmpty
            | E::WavesProgressed
            | E::WavesPendingQuiet
            | E::WavesPendingEmptyOnly
            | E::WavesCollected
            | E::WavesDrained
            | E::PendingKeys
            | E::NoPendingKeys => None,
        },
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashSet, VecDeque};

    use super::*;

    const ALL_PHASES: [RunDriverPhase; 8] = [
        RunDriverPhase::Idle,
        RunDriverPhase::IdleAfterEmptyWave,
        RunDriverPhase::StartingWaves,
        RunDriverPhase::DispatchingFresh,
        RunDriverPhase::DispatchingFutPolled,
        RunDriverPhase::DispatchingAfterEmptyWave,
        RunDriverPhase::SpawningWaves,
        RunDriverPhase::Done,
    ];

    const ALL_EVENTS: [RunDriverEvent; 13] = [
        RunDriverEvent::PollEntered,
        RunDriverEvent::FutReady,
        RunDriverEvent::FutPendingWithKeys,
        RunDriverEvent::FutPendingIdle,
        RunDriverEvent::WavesAllDoneNonEmpty,
        RunDriverEvent::WavesAllDoneEmpty,
        RunDriverEvent::WavesProgressed,
        RunDriverEvent::WavesPendingQuiet,
        RunDriverEvent::WavesPendingEmptyOnly,
        RunDriverEvent::WavesCollected,
        RunDriverEvent::WavesDrained,
        RunDriverEvent::PendingKeys,
        RunDriverEvent::NoPendingKeys,
    ];

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    enum StorageKind {
        Idle,
        Dispatching,
        Done,
    }

    const fn storage_for_phase(phase: RunDriverPhase) -> StorageKind {
        match phase {
            RunDriverPhase::Idle
            | RunDriverPhase::IdleAfterEmptyWave
            | RunDriverPhase::StartingWaves => StorageKind::Idle,
            RunDriverPhase::DispatchingFresh
            | RunDriverPhase::DispatchingFutPolled
            | RunDriverPhase::DispatchingAfterEmptyWave
            | RunDriverPhase::SpawningWaves => StorageKind::Dispatching,
            RunDriverPhase::Done => StorageKind::Done,
        }
    }

    /// Storage kind after `poll_run_with_dispatch` reports `event`, given the
    /// kind it held before.
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn storage_after(before: StorageKind, event: RunDriverEvent) -> StorageKind {
        match event {
            RunDriverEvent::FutReady => StorageKind::Done,
            RunDriverEvent::WavesAllDoneNonEmpty | RunDriverEvent::WavesAllDoneEmpty => {
                StorageKind::Idle
            }
            RunDriverEvent::WavesCollected => StorageKind::Dispatching,
            RunDriverEvent::PollEntered
            | RunDriverEvent::FutPendingWithKeys
            | RunDriverEvent::FutPendingIdle
            | RunDriverEvent::WavesProgressed
            | RunDriverEvent::WavesPendingQuiet
            | RunDriverEvent::WavesPendingEmptyOnly
            | RunDriverEvent::WavesDrained
            | RunDriverEvent::PendingKeys
            | RunDriverEvent::NoPendingKeys => before,
        }
    }

    /// Every `Done` transition must be rejected, every `ReturnPending` /
    /// `YieldAndWake` transition must normalize the phase to a storable
    /// between-poll phase (`Idle` or `DispatchingFresh`) matching the storage
    /// variant, and every single `Some(...)` row in `run_driver_transition`
    /// must be reachable from the driver loop (zero dead rows, zero panics on
    /// `.expect(...)` in `poll_run_with_dispatch`).
    #[test]
    #[allow(clippy::too_many_lines)]
    fn run_driver_transition_invariants_and_zero_dead_rows() {
        for event in ALL_EVENTS {
            assert_eq!(
                run_driver_transition(RunDriverPhase::Done, event),
                None,
                "Done must reject event {event:?}"
            );
        }

        let mut all_some_rows = HashSet::new();
        for (pi, &phase) in ALL_PHASES.iter().enumerate() {
            for (ei, &event) in ALL_EVENTS.iter().enumerate() {
                if let Some((next, action)) = run_driver_transition(phase, event) {
                    all_some_rows.insert((pi, ei));
                    match action {
                        RunDriverAction::ReturnPending | RunDriverAction::YieldAndWake => {
                            assert!(
                                matches!(
                                    next,
                                    RunDriverPhase::Idle | RunDriverPhase::DispatchingFresh
                                ),
                                "park action {action:?} from ({phase:?}, {event:?}) must normalize to Idle or DispatchingFresh, got {next:?}"
                            );
                            assert_eq!(
                                storage_for_phase(next),
                                storage_for_phase(phase),
                                "park action {action:?} from ({phase:?}, {event:?}) must preserve storage kind"
                            );
                        }
                        RunDriverAction::ReturnReady => {
                            assert_eq!(next, RunDriverPhase::Done);
                        }
                        RunDriverAction::StartWaves => {
                            assert_eq!(storage_for_phase(next), StorageKind::Idle);
                        }
                        RunDriverAction::SpawnWaves | RunDriverAction::PollWaves => {
                            assert_eq!(storage_for_phase(next), StorageKind::Dispatching);
                        }
                        RunDriverAction::PollFut | RunDriverAction::CheckPending => {
                            assert_ne!(next, RunDriverPhase::Done);
                        }
                    }
                }
            }
        }

        // BFS over reachable `(phase, action)` pairs emitted by `poll_run_with_dispatch`
        // to prove:
        // 1. Every action can only produce events accepted (`Some`) by `run_driver_transition`.
        // 2. Every `Some` row in `run_driver_transition` is reached (zero dead rows).
        // 3. Storage transitions match `storage_for_phase(next)` at every step.
        let phase_idx = |p: RunDriverPhase| ALL_PHASES.iter().position(|&x| x == p).unwrap();
        let event_idx = |e: RunDriverEvent| ALL_EVENTS.iter().position(|&x| x == e).unwrap();

        let mut visited_states: HashSet<(usize, Option<usize>)> = HashSet::new();
        let mut visited_rows: HashSet<(usize, usize)> = HashSet::new();
        let mut queue: VecDeque<(RunDriverPhase, Option<RunDriverAction>)> = VecDeque::new();

        // Driver starts in `Idle` between polls (`action = None`).
        queue.push_back((RunDriverPhase::Idle, None));
        visited_states.insert((phase_idx(RunDriverPhase::Idle), None));

        let action_id = |a: RunDriverAction| match a {
            RunDriverAction::PollFut => 0,
            RunDriverAction::PollWaves => 1,
            RunDriverAction::StartWaves => 2,
            RunDriverAction::SpawnWaves => 3,
            RunDriverAction::CheckPending => 4,
            RunDriverAction::YieldAndWake => 5,
            RunDriverAction::ReturnPending => 6,
            RunDriverAction::ReturnReady => 7,
        };

        while let Some((phase, action)) = queue.pop_front() {
            let cur_storage = storage_for_phase(phase);
            let emitted: &[RunDriverEvent] = match action {
                None => &[RunDriverEvent::PollEntered],
                Some(RunDriverAction::PollFut) => &[
                    RunDriverEvent::FutReady,
                    RunDriverEvent::FutPendingWithKeys,
                    RunDriverEvent::FutPendingIdle,
                ],
                Some(RunDriverAction::PollWaves) => &[
                    RunDriverEvent::WavesAllDoneNonEmpty,
                    RunDriverEvent::WavesAllDoneEmpty,
                    RunDriverEvent::WavesProgressed,
                    RunDriverEvent::WavesPendingQuiet,
                    RunDriverEvent::WavesPendingEmptyOnly,
                ],
                Some(RunDriverAction::StartWaves | RunDriverAction::SpawnWaves) => {
                    &[RunDriverEvent::WavesCollected, RunDriverEvent::WavesDrained]
                }
                Some(RunDriverAction::CheckPending) => {
                    &[RunDriverEvent::PendingKeys, RunDriverEvent::NoPendingKeys]
                }
                Some(RunDriverAction::YieldAndWake | RunDriverAction::ReturnPending) => {
                    // Parks and re-enters on next `poll()` from the normalized phase.
                    assert!(matches!(
                        phase,
                        RunDriverPhase::Idle | RunDriverPhase::DispatchingFresh
                    ));
                    if visited_states.insert((phase_idx(phase), None)) {
                        queue.push_back((phase, None));
                    }
                    continue;
                }
                Some(RunDriverAction::ReturnReady) => continue,
            };

            for &event in emitted {
                let Some((next_phase, next_action)) = run_driver_transition(phase, event) else {
                    panic!(
                        "driver loop emitted unhandled event ({phase:?}, {event:?}) from action {action:?}"
                    );
                };
                // Check storage kind updates performed by `poll_run_with_dispatch` match `next_phase`.
                assert_eq!(
                    storage_for_phase(next_phase),
                    storage_after(cur_storage, event),
                    "storage desync on ({phase:?}, {event:?}) -> {next_phase:?}"
                );

                visited_rows.insert((phase_idx(phase), event_idx(event)));
                if visited_states.insert((phase_idx(next_phase), Some(action_id(next_action)))) {
                    queue.push_back((next_phase, Some(next_action)));
                }
            }
        }

        let dead_rows: Vec<_> = all_some_rows
            .difference(&visited_rows)
            .map(|&(pi, ei)| (ALL_PHASES[pi], ALL_EVENTS[ei]))
            .collect();
        assert!(
            dead_rows.is_empty(),
            "unreachable Some(...) rows in run_driver_transition: {dead_rows:?}"
        );
        assert_eq!(all_some_rows.len(), 32);
    }
}
