//! Synchronized loader state, pending queue, batch table, and RAII rollback guard.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::hash::{FastBuildHasher, FastHashMap};
use crate::lifecycle::{
    BatchEffect, BatchEvent, BatchPhase, Eviction, KeyPhase, PendingQueueEffect, PendingQueueEvent,
    PendingQueuePhase, batch_transition, pending_queue_transition, transition,
};
use crate::slot::{Batch, ChunkLayout};

use super::{BatchLoader, LoaderConfig};

#[inline]
pub(super) fn next_slot_idx(len: usize) -> u32 {
    #[cold]
    #[inline(never)]
    fn batch_overflow() -> ! {
        panic!("artemis-dataloader: batch size exceeds u32::MAX")
    }
    u32::try_from(len).unwrap_or_else(|_| batch_overflow())
}

#[cold]
#[inline(never)]
pub(super) fn reserve_initial_map<K: Eq + Hash, V>(map: &mut FastHashMap<K, V>) {
    // 32 buckets (cap 28) avoids an immediate 16 -> 32 rehash for batches
    // larger than 14 keys. `PendingQueue` opens `keys` with capacity 32 so
    // neither structure grows before key #29.
    map.reserve(28);
}

#[cold]
#[inline(never)]
pub(super) fn grow_map_4x<K: Eq + Hash, V>(
    map: &mut FastHashMap<K, V>,
    pending_keys: &mut Vec<K>,
    len: usize,
) {
    if len <= 1_792 {
        // Jump 4x across medium batch sizes (32 -> 128 -> 512 -> 2048 -> 8192)
        // to cut rehashing work by ~65% without over-allocating small batches.
        map.reserve(len * 3);
        let pending_len = pending_keys.len();
        if (28..=112).contains(&pending_len) {
            // Mirror 32 -> 128 -> 512 on `pending_keys` while staying power-of-two
            // aligned for subsequent doubling (512 -> 1024 -> ...).
            let target = if pending_len < 112 { 128 } else { 512 };
            if pending_keys.capacity() < target {
                pending_keys.reserve(target - pending_len);
            }
        }
    }
}

/// Compact 8-byte, `Copy`, drop-free cache entry stored in `LoaderState::cache`.
///
/// Primed entries live in a separate `LoaderState::primed` map (which stays
/// unallocated whenever `prime*` is unused), keeping `LoaderState::cache` entries
/// 8 bytes and drop-free regardless of `V`'s size or `Drop` impl.
#[derive(Clone, Copy)]
pub(super) struct CacheEntry {
    pub(super) batch_id: u32,
    pub(super) slot_idx: u32,
}

impl CacheEntry {
    #[inline]
    pub(super) const fn batch(batch_id: u32, slot_idx: u32) -> Self {
        Self { batch_id, slot_idx }
    }
}

pub(super) struct PendingBatch<V, E> {
    pub(super) id: u32,
    pub(super) epoch: u64,
    pub(super) batch: Arc<Batch<V, E>>,
}

/// Explicit batch storage table mapping monotonic `batch_id`s (`base_id..`)
/// to [`Arc<Batch<V, E>>`].
///
/// Replaces coupled `first: Option<Arc<Batch>>` + `extra: Vec<Arc<Batch>>` +
/// `base_id: u32`, making `first == None && !extra.is_empty()` unrepresentable
/// and eliminating `.expect(...)` on hot-path `get()` lookups with zero extra
/// heap allocations (single-batch requests stay inline in `first` with an empty
/// unallocated `extra`).
///
/// Model-checked in `spec/BatchTable.tla`.
pub(super) enum BatchTable<V, E> {
    Empty {
        base_id: u32,
    },
    NonEmpty {
        base_id: u32,
        first: Arc<Batch<V, E>>,
        extra: Vec<Arc<Batch<V, E>>>,
    },
}

const _: () = assert!(
    std::mem::size_of::<BatchTable<(), ()>>()
        <= std::mem::size_of::<(Option<Arc<Batch<(), ()>>>, Vec<Arc<Batch<(), ()>>>, u32)>()
);

impl<V, E> BatchTable<V, E> {
    pub(super) const fn new() -> Self {
        Self::Empty { base_id: 0 }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(super) fn get(&self, batch_id: u32) -> &Arc<Batch<V, E>> {
        match self {
            Self::Empty { base_id } => {
                panic!(
                    "artemis-dataloader: batch_id {batch_id} looked up in empty BatchTable (base_id={base_id})"
                )
            }
            Self::NonEmpty {
                base_id,
                first,
                extra,
            } => {
                if batch_id == *base_id {
                    first
                } else {
                    let Some(offset) = batch_id.checked_sub(*base_id) else {
                        panic!(
                            "artemis-dataloader: stale batch_id {batch_id} precedes base_id {base_id}"
                        );
                    };
                    &extra[offset as usize - 1]
                }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(super) fn push(&mut self, batch: Arc<Batch<V, E>>) -> u32 {
        match self {
            Self::Empty { base_id } => {
                let id = *base_id;
                *self = Self::NonEmpty {
                    base_id: id,
                    first: batch,
                    extra: Vec::new(),
                };
                id
            }
            Self::NonEmpty {
                base_id,
                first: _,
                extra,
            } => {
                let offset = next_slot_idx(extra.len() + 1);
                let id = base_id
                    .checked_add(offset)
                    .expect("artemis-dataloader: batch count exceeds u32::MAX");
                extra.push(batch);
                id
            }
        }
    }

    /// Undo the most recent [`BatchTable::push`] when rolling back a batch
    /// newly opened inside a failed or short-circuited enqueue transaction.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(super) fn pop_last(&mut self, expected_id: u32) {
        match self {
            Self::Empty { base_id } => {
                panic!(
                    "artemis-dataloader: pop_last({expected_id}) called on empty BatchTable (base_id={base_id})"
                );
            }
            Self::NonEmpty {
                base_id,
                first: _,
                extra,
            } => {
                if extra.is_empty() {
                    let base = *base_id;
                    assert_eq!(
                        base, expected_id,
                        "artemis-dataloader: pop_last expected_id {expected_id} does not match last batch id {base}"
                    );
                    *self = Self::Empty { base_id: base };
                } else {
                    let last_id = *base_id + next_slot_idx(extra.len());
                    assert_eq!(
                        last_id, expected_id,
                        "artemis-dataloader: pop_last expected_id {expected_id} does not match last batch id {last_id}"
                    );
                    extra.pop();
                }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(super) fn clear_keeping(&mut self, pending: Option<&mut PendingBatch<V, E>>, epoch: u64) {
        let new_base_id = match self {
            Self::Empty { base_id } => *base_id,
            Self::NonEmpty {
                base_id,
                first: _,
                extra,
            } => {
                let released = next_slot_idx(1 + extra.len());
                base_id
                    .checked_add(released)
                    .expect("artemis-dataloader: batch count exceeds u32::MAX")
            }
        };
        *self = match pending {
            Some(pb) => {
                pb.id = new_base_id;
                pb.epoch = epoch;
                Self::NonEmpty {
                    base_id: new_base_id,
                    first: Arc::clone(&pb.batch),
                    extra: Vec::new(),
                }
            }
            None => Self::Empty {
                base_id: new_base_id,
            },
        };
    }
}

/// Mode-specific key lookup table inside [`LoaderState`].
///
/// `cache` (used only when `caching == true`) and `pending_index` (used only
/// when `caching == false && deduplicate == true`) are mutually exclusive, so
/// storing them in one enum shrinks `LoaderState`, eliminates an unused map
/// init/drop on every request, and lets hot paths dispatch on one discriminant.
pub(super) enum KeyIndex<K> {
    Cached(FastHashMap<K, CacheEntry>),
    UncachedDedup(FastHashMap<K, u32>),
    Uncached,
}

impl<K> KeyIndex<K> {
    #[inline]
    pub(super) fn cache(&self) -> Option<&FastHashMap<K, CacheEntry>> {
        match self {
            Self::Cached(map) => Some(map),
            Self::UncachedDedup(_) | Self::Uncached => None,
        }
    }

    #[inline]
    pub(super) fn cache_mut(&mut self) -> Option<&mut FastHashMap<K, CacheEntry>> {
        match self {
            Self::Cached(map) => Some(map),
            Self::UncachedDedup(_) | Self::Uncached => None,
        }
    }
}

/// Explicit pending-queue state replacing the separate `pending_keys`,
/// `pending_batch`, and `pending_may_have_dups` fields on [`LoaderState`].
///
/// Governed by [`pending_queue_transition`] (`spec/PendingQueue.tla`):
/// - [`Empty`](Self::Empty): zero keys queued, no open batch,
///   `may_have_dups == false`, and `LoaderInner::has_pending == false`.
/// - [`Open`](Self::Open): at least one key queued (`!keys.is_empty()`),
///   an open [`PendingBatch`], `may_have_dups`, and
///   `LoaderInner::has_pending == true`.
pub(super) enum PendingQueue<K, V, E> {
    Empty,
    Open {
        batch: PendingBatch<V, E>,
        keys: Vec<K>,
        may_have_dups: bool,
    },
}

impl<K, V, E> PendingQueue<K, V, E> {
    #[inline]
    pub(super) const fn phase(&self) -> PendingQueuePhase {
        match self {
            Self::Empty => PendingQueuePhase::Empty,
            Self::Open { .. } => PendingQueuePhase::Open,
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Open { keys, .. } => keys.len(),
        }
    }

    #[inline]
    pub(super) const fn may_have_dups(&self) -> bool {
        match self {
            Self::Empty => false,
            Self::Open { may_have_dups, .. } => *may_have_dups,
        }
    }

    #[inline]
    pub(super) fn open_batch(&self) -> Option<&PendingBatch<V, E>> {
        match self {
            Self::Empty => None,
            Self::Open { batch, .. } => Some(batch),
        }
    }

    #[inline]
    pub(super) fn open_batch_mut(&mut self) -> Option<&mut PendingBatch<V, E>> {
        match self {
            Self::Empty => None,
            Self::Open { batch, .. } => Some(batch),
        }
    }

    #[inline]
    pub(super) fn reserve_if_open(&mut self, additional: usize) {
        if let Self::Open { keys, .. } = self {
            keys.reserve(additional);
        }
    }

    #[inline]
    pub(super) fn mark_may_have_dups(&mut self) {
        let (_, effect) = pending_queue_transition(self.phase(), PendingQueueEvent::MarkDups)
            .expect("MarkDups is valid in every PendingQueuePhase");
        if effect == PendingQueueEffect::MarkMayHaveDups
            && let Self::Open { may_have_dups, .. } = self
        {
            *may_have_dups = true;
        }
    }

    #[cold]
    #[inline(never)]
    fn open_cached(
        &mut self,
        key: K,
        batches: &mut BatchTable<V, E>,
        cache_mutation_epoch: u64,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        initial_cap: usize,
    ) -> (u32, &Arc<Batch<V, E>>, &mut Vec<K>) {
        let b = Arc::new(Batch::new(chunk_layout));
        let id = batches.push(Arc::clone(&b));
        let mut keys = if initial_cap > 0 {
            Vec::with_capacity(initial_cap)
        } else {
            Vec::new()
        };
        keys.push(key);
        *self = Self::Open {
            batch: PendingBatch {
                id,
                epoch: cache_mutation_epoch,
                batch: b,
            },
            keys,
            may_have_dups: false,
        };
        has_pending.store(true, Ordering::Release);
        let Self::Open { batch, keys, .. } = self else {
            unreachable!("PendingQueue is Open after open_cached");
        };
        (batch.id, &batch.batch, keys)
    }

    #[inline]
    pub(super) fn push_cached(
        &mut self,
        key: K,
        batches: &mut BatchTable<V, E>,
        cache_mutation_epoch: u64,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        initial_cap: usize,
    ) -> (u32, &Arc<Batch<V, E>>, &mut Vec<K>) {
        match self {
            Self::Empty => {
                const {
                    let Some((
                        PendingQueuePhase::Open,
                        PendingQueueEffect::OpenBatchAndSetHasPending,
                    )) = pending_queue_transition(
                        PendingQueuePhase::Empty,
                        PendingQueueEvent::EnqueueKey,
                    )
                    else {
                        panic!("Empty + EnqueueKey must open batch");
                    };
                }
                self.open_cached(
                    key,
                    batches,
                    cache_mutation_epoch,
                    chunk_layout,
                    has_pending,
                    initial_cap,
                )
            }
            Self::Open { batch, keys, .. } => {
                const {
                    let Some((PendingQueuePhase::Open, PendingQueueEffect::AppendToOpen)) =
                        pending_queue_transition(
                            PendingQueuePhase::Open,
                            PendingQueueEvent::EnqueueKey,
                        )
                    else {
                        panic!("Open + EnqueueKey must append");
                    };
                }
                keys.push(key);
                (batch.id, &batch.batch, keys)
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn open_uncached(
        &mut self,
        key: K,
        mark_dups: bool,
        initial_cap: usize,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
    ) -> (&Arc<Batch<V, E>>, &mut Vec<K>) {
        let mut keys = if initial_cap > 0 {
            Vec::with_capacity(initial_cap)
        } else {
            Vec::new()
        };
        keys.push(key);
        *self = Self::Open {
            batch: PendingBatch {
                id: 0,
                epoch: 0,
                batch: Arc::new(Batch::new(chunk_layout)),
            },
            keys,
            may_have_dups: mark_dups,
        };
        has_pending.store(true, Ordering::Release);
        let Self::Open { batch, keys, .. } = self else {
            unreachable!("PendingQueue is Open after open_uncached");
        };
        (&batch.batch, keys)
    }

    #[inline]
    pub(super) fn push_uncached(
        &mut self,
        key: K,
        mark_dups: bool,
        initial_cap: usize,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
    ) -> &Arc<Batch<V, E>> {
        let (batch, _) =
            self.push_uncached_and_get_keys(key, mark_dups, initial_cap, chunk_layout, has_pending);
        batch
    }

    #[inline]
    pub(super) fn push_uncached_and_get_keys(
        &mut self,
        key: K,
        mark_dups: bool,
        initial_cap: usize,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
    ) -> (&Arc<Batch<V, E>>, &mut Vec<K>) {
        match self {
            Self::Empty => {
                const {
                    let Some((
                        PendingQueuePhase::Open,
                        PendingQueueEffect::OpenBatchAndSetHasPending,
                    )) = pending_queue_transition(
                        PendingQueuePhase::Empty,
                        PendingQueueEvent::EnqueueKey,
                    )
                    else {
                        panic!("Empty + EnqueueKey must open batch");
                    };
                }
                self.open_uncached(key, mark_dups, initial_cap, chunk_layout, has_pending)
            }
            Self::Open {
                batch,
                keys,
                may_have_dups,
            } => {
                const {
                    let Some((PendingQueuePhase::Open, PendingQueueEffect::AppendToOpen)) =
                        pending_queue_transition(
                            PendingQueuePhase::Open,
                            PendingQueueEvent::EnqueueKey,
                        )
                    else {
                        panic!("Open + EnqueueKey must append");
                    };
                }
                if mark_dups {
                    *may_have_dups = true;
                }
                keys.push(key);
                (&batch.batch, keys)
            }
        }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(super) fn drain(
        &mut self,
        has_pending: &AtomicBool,
    ) -> Option<(Vec<K>, PendingBatch<V, E>, bool)> {
        let (_, effect) = pending_queue_transition(self.phase(), PendingQueueEvent::Drain)
            .expect("Drain is valid in every PendingQueuePhase");
        match effect {
            PendingQueueEffect::Nothing => None,
            PendingQueueEffect::DrainAndClearHasPending => {
                let Self::Open {
                    batch,
                    keys,
                    may_have_dups,
                } = std::mem::replace(self, Self::Empty)
                else {
                    unreachable!("DrainAndClearHasPending only occurs in Open phase");
                };
                has_pending.store(false, Ordering::Release);
                Some((keys, batch, may_have_dups))
            }
            PendingQueueEffect::OpenBatchAndSetHasPending
            | PendingQueueEffect::AppendToOpen
            | PendingQueueEffect::CloseAndClearHasPending
            | PendingQueueEffect::TruncateOpen
            | PendingQueueEffect::MarkMayHaveDups
            | PendingQueueEffect::AbortAndClearHasPending => {
                unreachable!("Drain only does Nothing or DrainAndClearHasPending")
            }
        }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(super) fn drop_for_loader(
        &mut self,
        has_pending: &AtomicBool,
    ) -> Option<PendingBatch<V, E>> {
        let (_, effect) = pending_queue_transition(self.phase(), PendingQueueEvent::LoaderDropped)
            .expect("LoaderDropped is valid in every PendingQueuePhase");
        match effect {
            PendingQueueEffect::Nothing => None,
            PendingQueueEffect::AbortAndClearHasPending => {
                let Self::Open { batch, .. } = std::mem::replace(self, Self::Empty) else {
                    unreachable!("AbortAndClearHasPending only occurs in Open phase");
                };
                has_pending.store(false, Ordering::Release);
                Some(batch)
            }
            PendingQueueEffect::OpenBatchAndSetHasPending
            | PendingQueueEffect::AppendToOpen
            | PendingQueueEffect::CloseAndClearHasPending
            | PendingQueueEffect::TruncateOpen
            | PendingQueueEffect::MarkMayHaveDups
            | PendingQueueEffect::DrainAndClearHasPending => {
                unreachable!("LoaderDropped only does Nothing or AbortAndClearHasPending")
            }
        }
    }
}

/// Zero-allocation RAII transaction guard ensuring multi-key enqueues
/// (`load_many`, `load_many_ordered`) are atomic across unwinds (`iter.next()`,
/// `K::clone()`, `K::hash()`, `K::eq()`, `V::clone()`, overflow) and
/// synchronous cached-error early returns.
pub(super) struct PendingTx<'a, K: Eq + Hash, V, E> {
    pub(super) state: &'a mut LoaderState<K, V, E>,
    pub(super) has_pending: &'a AtomicBool,
    initial_len: usize,
    initial_may_have_dups: bool,
    committed: bool,
}

impl<'a, K: Eq + Hash, V, E> PendingTx<'a, K, V, E> {
    #[inline]
    pub(super) fn begin(state: &'a mut LoaderState<K, V, E>, has_pending: &'a AtomicBool) -> Self {
        let initial_len = state.pending.len();
        let initial_may_have_dups = state.pending.may_have_dups();
        Self {
            state,
            has_pending,
            initial_len,
            initial_may_have_dups,
            committed: false,
        }
    }

    #[inline]
    pub(super) fn commit(mut self) {
        self.committed = true;
    }

    #[cold]
    #[inline(never)]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn rollback(&mut self) {
        if self.state.pending.len() <= self.initial_len {
            if self.initial_len == 0 {
                let (_, effect) = pending_queue_transition(
                    self.state.pending.phase(),
                    PendingQueueEvent::RollbackToEmpty,
                )
                .expect("RollbackToEmpty is valid in every phase");
                debug_assert_eq!(effect, PendingQueueEffect::Nothing);
            }
            return;
        }

        let event = if self.initial_len == 0 {
            PendingQueueEvent::RollbackToEmpty
        } else {
            PendingQueueEvent::RollbackKeepOpen
        };
        let (_, effect) = pending_queue_transition(self.state.pending.phase(), event)
            .expect("rollback event valid on non-empty Open queue");

        if let PendingQueue::Open { keys, .. } = &mut self.state.pending {
            match &mut self.state.index {
                KeyIndex::Cached(cache) => {
                    for key in keys.drain(self.initial_len..) {
                        cache.remove(&key);
                    }
                }
                KeyIndex::UncachedDedup(pending_index) => {
                    for key in keys.drain(self.initial_len..) {
                        pending_index.remove(&key);
                    }
                }
                KeyIndex::Uncached => {
                    keys.truncate(self.initial_len);
                }
            }
        }

        match effect {
            PendingQueueEffect::CloseAndClearHasPending => {
                let PendingQueue::Open { batch, .. } =
                    std::mem::replace(&mut self.state.pending, PendingQueue::Empty)
                else {
                    unreachable!("CloseAndClearHasPending only occurs in Open phase");
                };
                // Clear `has_pending` before `pop_last`, which panics on a broken
                // table invariant: the queue is already `Empty` here, so a stale
                // `true` would keep dispatch drivers chasing keys that are gone.
                self.has_pending.store(false, Ordering::Release);
                if matches!(self.state.index, KeyIndex::Cached(_)) {
                    self.state.batches.pop_last(batch.id);
                }
            }
            PendingQueueEffect::TruncateOpen => {
                if let PendingQueue::Open { may_have_dups, .. } = &mut self.state.pending {
                    *may_have_dups = self.initial_may_have_dups;
                }
            }
            PendingQueueEffect::Nothing
            | PendingQueueEffect::OpenBatchAndSetHasPending
            | PendingQueueEffect::AppendToOpen
            | PendingQueueEffect::MarkMayHaveDups
            | PendingQueueEffect::DrainAndClearHasPending
            | PendingQueueEffect::AbortAndClearHasPending => {
                unreachable!("Open rollback only closes or truncates")
            }
        }
    }
}

impl<K: Eq + Hash, V, E> Drop for PendingTx<'_, K, V, E> {
    #[inline]
    fn drop(&mut self) {
        if !self.committed {
            self.rollback();
        }
    }
}

pub(super) struct LoaderState<K, V, E> {
    /// Mode-specific lookup table (`cache` when caching, `pending_index` when
    /// uncached+dedup, empty when uncached+non-dedup).
    pub(super) index: KeyIndex<K>,
    /// Batches referenced by [`CacheEntry`] values in `index` (`Cached` mode).
    pub(super) batches: BatchTable<V, E>,
    /// Entries inserted via `prime*` (disjoint from `index`). Stays unallocated
    /// whenever priming is not used, keeping `cache` entries 8 bytes and drop-free
    /// while preserving single-lookup inline reads for primed keys.
    pub(super) primed: FastHashMap<K, Option<V>>,
    /// Explicit pending-queue state (`Empty` vs `Open { batch, keys, may_have_dups }`).
    pub(super) pending: PendingQueue<K, V, E>,
    /// Monotonically incremented whenever a batch-backed `CacheEntry` is removed
    /// or overwritten. Written only by [`LoaderState::entry_evicted`] and `clear_all`.
    pub(super) cache_mutation_epoch: u64,
}

impl<K, V, E> LoaderState<K, V, E> {
    pub(super) fn new(config: &LoaderConfig) -> Self {
        let hasher = FastBuildHasher::new();
        let index = if config.caching {
            KeyIndex::Cached(HashMap::with_hasher(hasher))
        } else if config.deduplicate {
            KeyIndex::UncachedDedup(HashMap::with_hasher(hasher))
        } else {
            KeyIndex::Uncached
        };
        Self {
            index,
            batches: BatchTable::new(),
            primed: HashMap::with_hasher(hasher),
            pending: PendingQueue::Empty,
            cache_mutation_epoch: 0,
        }
    }

    /// Where an entry just taken out of `cache` was in the key lifecycle.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn phase_of(&self, entry: Option<CacheEntry>, was_primed: bool) -> KeyPhase {
        if was_primed {
            return KeyPhase::Resolved;
        }
        match entry {
            None => KeyPhase::Absent,
            Some(e) => match self.pending.open_batch() {
                Some(pb) if pb.id == e.batch_id => KeyPhase::Queued,
                Some(_) | None => KeyPhase::Dispatched,
            },
        }
    }

    /// Take `key` out of `index` or `primed` (which are disjoint) without
    /// dropping the stored key or value.
    ///
    /// The caller passes the result to [`Self::entry_evicted`], then drops it
    /// after unlocking: a panicking user `Drop` run in between would skip the
    /// accounting, and one that uses the loader would deadlock.
    #[inline]
    #[allow(clippy::type_complexity)]
    pub(super) fn take_entry(
        &mut self,
        key: &K,
    ) -> (Option<(K, CacheEntry)>, Option<(K, Option<V>)>)
    where
        K: Eq + Hash,
    {
        let cached = self
            .index
            .cache_mut()
            .filter(|cache| !cache.is_empty())
            .and_then(|cache| cache.remove_entry(key));
        let primed = if cached.is_none() && !self.primed.is_empty() {
            self.primed.remove_entry(key)
        } else {
            None
        };
        (cached, primed)
    }

    /// Account for one key's entry leaving the cache. Every per-key eviction
    /// goes through here, so [`transition`] alone decides what happens to
    /// `cache_mutation_epoch` and `pending.may_have_dups`.
    #[inline]
    pub(super) fn entry_evicted(
        &mut self,
        evicted: Option<CacheEntry>,
        was_primed: bool,
        eviction: Eviction,
    ) {
        let (_, effects) = transition(self.phase_of(evicted, was_primed), eviction);
        if effects.bump_epoch {
            self.cache_mutation_epoch = self.cache_mutation_epoch.wrapping_add(1);
        }
        if effects.mark_dups {
            self.pending.mark_may_have_dups();
        }
    }
}

pub(super) struct LoaderInner<L: BatchLoader> {
    pub(super) batch_loader: L,
    pub(super) config: LoaderConfig,
    pub(super) has_pending: AtomicBool,
    pub(super) state: Mutex<LoaderState<L::Key, L::Value, L::Error>>,
}

impl<L: BatchLoader> LoaderInner<L> {
    /// Lock the synchronized loader state, recovering from mutex poison.
    ///
    /// Poison recovery is safe because every mutating operation maintains
    /// structural invariants across panics in user `K`/`V`/`E` impls:
    /// - Single-key `enqueue` clones `K` before opening or mutating `pending`,
    ///   `batches`, `index`, or `has_pending`.
    /// - Multi-key `load_many` / `load_many_ordered` wrap mutations in
    ///   [`PendingTx`], rolling back partial queue/index/batch writes on unwind.
    /// - `prime_overwrite` accounts for any evicted batch entry before inserting
    ///   into `primed` and drops displaced keys/values outside the lock.
    /// - `clear` and `clear_all` swap/remove entries, update epoch and batch
    ///   tables atomically, and drop old keys/values outside the lock.
    /// - `BatchTable::push` / `clear_keeping` check `u32::MAX` overflow before
    ///   mutating state.
    #[inline]
    pub(super) fn lock_state(&self) -> MutexGuard<'_, LoaderState<L::Key, L::Value, L::Error>> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl<L: BatchLoader> Drop for LoaderInner<L> {
    /// The last handle is gone, so a still-queued batch can never be
    /// dispatched: abort it so its waiters panic (as for a cancelled
    /// dispatch) instead of staying pending forever.
    fn drop(&mut self) {
        let has_pending = &self.has_pending;
        let state = self
            .state
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(pending) = state.pending.drop_for_loader(has_pending) {
            let (_, effect) = batch_transition(BatchPhase::Queued, BatchEvent::LoaderDropped);
            if effect == BatchEffect::Abort {
                pending.batch.abort_unresolved();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;

    use super::*;

    fn panic_message(f: impl FnOnce()) -> String {
        let panic = catch_unwind(AssertUnwindSafe(f)).expect_err("expected a panic");
        panic
            .downcast_ref::<&str>()
            .map(ToString::to_string)
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default()
    }

    fn mk_batch() -> Arc<Batch<u64, String>> {
        Arc::new(Batch::new(ChunkLayout::from_max_batch_size(None)))
    }

    #[test]
    fn batch_table_push_get_pop_last_clear_keeping_invariants() {
        let mut table: BatchTable<u64, String> = BatchTable::new();
        let b0 = mk_batch();
        let b1 = mk_batch();
        let b2 = mk_batch();

        assert_eq!(table.push(Arc::clone(&b0)), 0);
        assert!(Arc::ptr_eq(table.get(0), &b0));

        assert_eq!(table.push(Arc::clone(&b1)), 1);
        assert_eq!(table.push(Arc::clone(&b2)), 2);
        assert!(Arc::ptr_eq(table.get(0), &b0));
        assert!(Arc::ptr_eq(table.get(1), &b1));
        assert!(Arc::ptr_eq(table.get(2), &b2));

        // Rollback LIFO all the way back to empty; base_id stays 0.
        table.pop_last(2);
        assert!(Arc::ptr_eq(table.get(0), &b0));
        assert!(Arc::ptr_eq(table.get(1), &b1));
        table.pop_last(1);
        assert!(Arc::ptr_eq(table.get(0), &b0));
        table.pop_last(0);

        // Next push after full rollback reuses base_id 0.
        let b3 = mk_batch();
        let b4 = mk_batch();
        assert_eq!(table.push(Arc::clone(&b3)), 0);
        assert_eq!(table.push(Arc::clone(&b4)), 1);

        // Clear without pending advances base_id by count (2).
        table.clear_keeping(None, 7);
        let b5 = mk_batch();
        assert_eq!(table.push(Arc::clone(&b5)), 2);
        assert!(Arc::ptr_eq(table.get(2), &b5));

        // Clear keeping a pending batch advances base_id past old ids and updates pb.
        let b6 = mk_batch();
        let id6 = table.push(Arc::clone(&b6));
        assert_eq!(id6, 3);
        let mut pb = PendingBatch {
            id: id6,
            epoch: 7,
            batch: Arc::clone(&b6),
        };
        table.clear_keeping(Some(&mut pb), 9);
        assert_eq!(pb.id, 4);
        assert_eq!(pb.epoch, 9);
        assert!(Arc::ptr_eq(table.get(4), &b6));

        // Stale id < base_id must panic cleanly.
        let msg = panic_message(|| {
            let _ = table.get(3);
        });
        assert!(
            msg.contains("stale batch_id 3 precedes base_id 4"),
            "unexpected panic message: {msg}"
        );

        // An id past the last batch must panic instead of aliasing another batch.
        let msg = panic_message(|| {
            let _ = table.get(5);
        });
        assert!(
            msg.contains("index out of bounds"),
            "unexpected panic message: {msg}"
        );
    }

    #[test]
    fn batch_table_pop_last_on_empty_panics() {
        let mut table: BatchTable<u64, String> = BatchTable::new();
        let msg = panic_message(|| table.pop_last(0));
        assert!(
            msg.contains("called on empty BatchTable"),
            "unexpected panic message: {msg}"
        );
    }

    #[test]
    fn batch_table_get_on_empty_panics() {
        let table: BatchTable<u64, String> = BatchTable::new();
        let msg = panic_message(|| {
            let _ = table.get(0);
        });
        assert!(
            msg.contains("looked up in empty BatchTable"),
            "unexpected panic message: {msg}"
        );
    }

    #[test]
    fn batch_table_pop_last_mismatched_id_panics_without_corrupting() {
        let mut table: BatchTable<u64, String> = BatchTable::new();
        let b0 = mk_batch();
        let b1 = mk_batch();
        assert_eq!(table.push(Arc::clone(&b0)), 0);
        assert_eq!(table.push(Arc::clone(&b1)), 1);

        // Mismatched expected_id on NonEmpty with extra must panic before popping.
        let msg = panic_message(|| table.pop_last(0));
        assert!(
            msg.contains("does not match last batch id 1"),
            "unexpected panic message: {msg}"
        );
        assert!(Arc::ptr_eq(table.get(0), &b0));
        assert!(Arc::ptr_eq(table.get(1), &b1));

        // Pop 1 cleanly, then mismatch expected_id on single-entry NonEmpty.
        table.pop_last(1);
        let msg = panic_message(|| table.pop_last(1));
        assert!(
            msg.contains("does not match last batch id 0"),
            "unexpected panic message: {msg}"
        );
        assert!(Arc::ptr_eq(table.get(0), &b0));
    }

    #[test]
    fn batch_table_u32_max_boundary_and_overflow_preserves_state() {
        let mut table: BatchTable<u64, String> = BatchTable::Empty { base_id: u32::MAX };
        let b0 = mk_batch();
        assert_eq!(table.push(Arc::clone(&b0)), u32::MAX);
        assert!(Arc::ptr_eq(table.get(u32::MAX), &b0));

        // Pushing a second batch overflows u32::MAX and must leave existing batch intact.
        let b1 = mk_batch();
        let msg = panic_message(|| {
            let _ = table.push(Arc::clone(&b1));
        });
        assert!(
            msg.contains("batch count exceeds u32::MAX"),
            "unexpected panic message: {msg}"
        );
        assert!(Arc::ptr_eq(table.get(u32::MAX), &b0));

        // clear_keeping from base_id == u32::MAX with 1 entry overflows before mutating state.
        let msg = panic_message(|| table.clear_keeping(None, 1));
        assert!(
            msg.contains("batch count exceeds u32::MAX"),
            "unexpected panic message: {msg}"
        );
        assert!(Arc::ptr_eq(table.get(u32::MAX), &b0));

        // Rolling back the single u32::MAX batch returns cleanly to Empty { base_id: u32::MAX }.
        table.pop_last(u32::MAX);
        assert!(matches!(table, BatchTable::Empty { base_id: u32::MAX }));
    }

    #[test]
    fn batch_table_clear_keeping_overflow_leaves_table_and_pending_untouched() {
        let mut table: BatchTable<u64, String> = BatchTable::Empty {
            base_id: u32::MAX - 1,
        };
        let b0 = mk_batch();
        let b1 = mk_batch();
        assert_eq!(table.push(Arc::clone(&b0)), u32::MAX - 1);
        assert_eq!(table.push(Arc::clone(&b1)), u32::MAX);

        let mut pb = PendingBatch {
            id: u32::MAX,
            epoch: 3,
            batch: Arc::clone(&b1),
        };
        let msg = panic_message(|| table.clear_keeping(Some(&mut pb), 4));
        assert!(
            msg.contains("batch count exceeds u32::MAX"),
            "unexpected panic message: {msg}"
        );
        assert_eq!((pb.id, pb.epoch), (u32::MAX, 3));
        assert!(Arc::ptr_eq(table.get(u32::MAX - 1), &b0));
        assert!(Arc::ptr_eq(table.get(u32::MAX), &b1));
    }
}
