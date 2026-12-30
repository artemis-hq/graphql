//! Synchronous single-key and multi-key enqueue paths on [`LoaderState`].

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use crate::hash::FastHashMap;
use crate::lifecycle::{
    PendingQueueEffect, PendingQueueEvent, PendingQueuePhase, pending_queue_transition,
};
use crate::slot::{
    Batch, ChunkLayout, LoadFuture, LoadManyOrderedState, LoadManyState, OrderedEntry, OrderedSlot,
    SlotWaiter,
};

use super::state::{
    BatchTable, CacheEntry, KeyIndex, LoaderState, PendingQueue, grow_map_4x, next_slot_idx,
    reserve_initial_map,
};

/// Result of resolving a `CacheEntry` against the open pending batch or
/// `BatchTable`.
enum CachedSlot<'a, V, E> {
    Ready(Result<Option<V>, E>),
    Pending(&'a Arc<Batch<V, E>>, u32),
}

#[inline]
fn resolve_cached_entry<'a, K, V, E>(
    entry: CacheEntry,
    pending: &'a PendingQueue<K, V, E>,
    batches: &'a BatchTable<V, E>,
) -> CachedSlot<'a, V, E>
where
    V: Clone,
    E: Clone,
{
    if let Some(pb) = pending.open_batch()
        && pb.id == entry.batch_id
    {
        CachedSlot::Pending(&pb.batch, entry.slot_idx)
    } else {
        let batch = batches.get(entry.batch_id);
        match batch.try_read_fast(entry.slot_idx) {
            Some(res) => CachedSlot::Ready(res),
            None => CachedSlot::Pending(batch, entry.slot_idx),
        }
    }
}

struct WarmManyBuilder<K, V, E> {
    results: HashMap<K, V>,
    results_reserved: bool,
    pending_acc: LoadManyAcc<K, V, E>,
    reserve_hint: usize,
}

impl<K, V, E> WarmManyBuilder<K, V, E>
where
    K: Eq + Hash,
    V: Clone,
    E: Clone,
{
    #[inline]
    fn new(reserve_hint: usize) -> Self {
        Self {
            results: HashMap::new(),
            results_reserved: false,
            pending_acc: LoadManyAcc::Empty,
            reserve_hint,
        }
    }

    #[inline]
    fn insert_value(&mut self, key: K, val: V) {
        if !self.results_reserved && self.reserve_hint > 0 {
            self.results.reserve(self.reserve_hint);
            self.results_reserved = true;
        }
        self.results.insert(key, val);
    }

    #[inline]
    fn push_pending(&mut self, key: K, batch: &Arc<Batch<V, E>>, slot_idx: u32, acc_hint: usize) {
        self.pending_acc
            .push_batch_slot(key, batch, slot_idx, acc_hint, self.results.is_empty());
    }

    #[inline]
    fn record_hit(
        &mut self,
        entry: CacheEntry,
        key: K,
        pending: &PendingQueue<K, V, E>,
        batches: &BatchTable<V, E>,
        acc_hint: usize,
    ) -> Result<(), E> {
        match resolve_cached_entry(entry, pending, batches) {
            CachedSlot::Ready(Ok(Some(val))) => self.insert_value(key, val),
            CachedSlot::Ready(Ok(None)) => {}
            CachedSlot::Ready(Err(err)) => return Err(err),
            CachedSlot::Pending(batch, slot_idx) => {
                self.push_pending(key, batch, slot_idx, acc_hint);
            }
        }
        Ok(())
    }

    #[inline]
    fn into_state(self) -> LoadManyState<K, V, E> {
        self.pending_acc.into_state(self.results)
    }
}

#[inline]
fn record_warm_ordered_hit<K, V, E>(
    entry: CacheEntry,
    pending: &PendingQueue<K, V, E>,
    batches: &BatchTable<V, E>,
    acc: &mut OrderedAcc<V, E>,
    hint: usize,
) -> Result<(), E>
where
    V: Clone,
    E: Clone,
{
    match resolve_cached_entry(entry, pending, batches) {
        CachedSlot::Ready(Ok(val)) => acc.push_ready(val, hint),
        CachedSlot::Ready(Err(err)) => return Err(err),
        CachedSlot::Pending(batch, slot_idx) => acc.push_pending(batch, slot_idx, hint),
    }
    Ok(())
}

enum LoadManyAcc<K, V, E> {
    Empty,
    SingleContiguous {
        batch: Arc<Batch<V, E>>,
        start_slot: u32,
        keys: Vec<K>,
    },
    SingleIndexed {
        batch: Arc<Batch<V, E>>,
        entries: Vec<(K, u32)>,
    },
    Multi(Vec<(K, LoadFuture<V, E>)>),
}

impl<K, V, E> LoadManyAcc<K, V, E> {
    fn push_batch_slot(
        &mut self,
        key: K,
        batch: &Arc<Batch<V, E>>,
        slot_idx: u32,
        hint: usize,
        allow_contiguous: bool,
    ) {
        match self {
            Self::Empty => {
                if allow_contiguous {
                    let mut keys = Vec::with_capacity(hint);
                    keys.push(key);
                    *self = Self::SingleContiguous {
                        batch: Arc::clone(batch),
                        start_slot: slot_idx,
                        keys,
                    };
                } else {
                    let mut entries = Vec::with_capacity(hint);
                    entries.push((key, slot_idx));
                    *self = Self::SingleIndexed {
                        batch: Arc::clone(batch),
                        entries,
                    };
                }
            }
            Self::SingleContiguous {
                batch: existing_batch,
                start_slot,
                keys,
            } => {
                if Arc::ptr_eq(existing_batch, batch)
                    && start_slot.checked_add(next_slot_idx(keys.len())) == Some(slot_idx)
                {
                    keys.push(key);
                } else if Arc::ptr_eq(existing_batch, batch) {
                    let base = *start_slot;
                    let old_keys = std::mem::take(keys);
                    let mut entries = Vec::with_capacity((old_keys.len() + 1).max(hint));
                    for (offset, k) in old_keys.into_iter().enumerate() {
                        entries.push((k, base + next_slot_idx(offset)));
                    }
                    entries.push((key, slot_idx));
                    *self = Self::SingleIndexed {
                        batch: Arc::clone(existing_batch),
                        entries,
                    };
                } else {
                    let old_batch = Arc::clone(existing_batch);
                    let base = *start_slot;
                    let old_keys = std::mem::take(keys);
                    let mut multi = Vec::with_capacity(old_keys.len() + 1);
                    for (offset, k) in old_keys.into_iter().enumerate() {
                        multi.push((
                            k,
                            LoadFuture::pending(
                                Arc::clone(&old_batch),
                                base + next_slot_idx(offset),
                            ),
                        ));
                    }
                    multi.push((key, LoadFuture::pending(Arc::clone(batch), slot_idx)));
                    *self = Self::Multi(multi);
                }
            }
            Self::SingleIndexed {
                batch: existing_batch,
                entries,
            } => {
                if Arc::ptr_eq(existing_batch, batch) {
                    entries.push((key, slot_idx));
                } else {
                    let old_batch = Arc::clone(existing_batch);
                    let old_entries = std::mem::take(entries);
                    let mut multi = Vec::with_capacity(old_entries.len() + 1);
                    for (k, s) in old_entries {
                        multi.push((k, LoadFuture::pending(Arc::clone(&old_batch), s)));
                    }
                    multi.push((key, LoadFuture::pending(Arc::clone(batch), slot_idx)));
                    *self = Self::Multi(multi);
                }
            }
            Self::Multi(multi) => {
                multi.push((key, LoadFuture::pending(Arc::clone(batch), slot_idx)));
            }
        }
    }

    fn into_state(self, results: HashMap<K, V>) -> LoadManyState<K, V, E> {
        match self {
            Self::Empty => LoadManyState::Ready(Ok(results)),
            Self::SingleContiguous {
                batch,
                start_slot,
                keys,
            } => {
                if results.is_empty() {
                    LoadManyState::SingleContiguous {
                        batch,
                        start_slot,
                        keys,
                        waiter: SlotWaiter::UNREGISTERED,
                    }
                } else {
                    let entries = keys
                        .into_iter()
                        .enumerate()
                        .map(|(offset, k)| (k, start_slot + next_slot_idx(offset)))
                        .collect();
                    LoadManyState::SingleIndexed {
                        batch,
                        entries,
                        waiter: SlotWaiter::UNREGISTERED,
                        results,
                    }
                }
            }
            Self::SingleIndexed { batch, entries } => LoadManyState::SingleIndexed {
                batch,
                entries,
                waiter: SlotWaiter::UNREGISTERED,
                results,
            },
            Self::Multi(pending) => LoadManyState::Multi { pending, results },
        }
    }
}

enum OrderedAcc<V, E> {
    Ready(Vec<Option<V>>),
    SingleContiguous {
        batch: Arc<Batch<V, E>>,
        start_slot: u32,
        len: u32,
    },
    SingleSlots {
        batch: Arc<Batch<V, E>>,
        slots: Vec<u32>,
    },
    SingleIndexed {
        batch: Arc<Batch<V, E>>,
        entries: Vec<OrderedSlot<V>>,
    },
    Multi {
        entries: Vec<OrderedEntry<V, E>>,
    },
}

impl<V, E> OrderedAcc<V, E> {
    fn push_ready(&mut self, val: Option<V>, hint: usize) {
        match self {
            Self::Ready(values) => {
                if values.capacity() == 0 && hint > 0 {
                    values.reserve(hint);
                }
                values.push(val);
            }
            Self::SingleContiguous {
                batch,
                start_slot,
                len,
            } => {
                let mut entries = Vec::with_capacity((*len as usize + 1).max(hint));
                let base = *start_slot;
                for offset in 0..*len {
                    entries.push(OrderedSlot::Slot(base + offset));
                }
                entries.push(OrderedSlot::Ready(val));
                *self = Self::SingleIndexed {
                    batch: Arc::clone(batch),
                    entries,
                };
            }
            Self::SingleSlots { batch, slots } => {
                let mut entries = Vec::with_capacity((slots.len() + 1).max(hint));
                for &idx in slots.iter() {
                    entries.push(OrderedSlot::Slot(idx));
                }
                entries.push(OrderedSlot::Ready(val));
                *self = Self::SingleIndexed {
                    batch: Arc::clone(batch),
                    entries,
                };
            }
            Self::SingleIndexed { entries, .. } => {
                entries.push(OrderedSlot::Ready(val));
            }
            Self::Multi { entries, .. } => {
                entries.push(OrderedEntry::Ready(val));
            }
        }
    }

    fn upgrade_slots_to_multi(
        old_batch: &Arc<Batch<V, E>>,
        slots: impl ExactSizeIterator<Item = u32>,
        new_batch: &Arc<Batch<V, E>>,
        new_slot: u32,
        hint: usize,
    ) -> Self {
        let mut entries = Vec::with_capacity((slots.len() + 1).max(hint));
        for idx in slots {
            entries.push(OrderedEntry::Pending(LoadFuture::pending(
                Arc::clone(old_batch),
                idx,
            )));
        }
        entries.push(OrderedEntry::Pending(LoadFuture::pending(
            Arc::clone(new_batch),
            new_slot,
        )));
        Self::Multi { entries }
    }

    fn push_pending(&mut self, batch: &Arc<Batch<V, E>>, slot_idx: u32, hint: usize) {
        match self {
            Self::Ready(values) if values.is_empty() => {
                *self = Self::SingleContiguous {
                    batch: Arc::clone(batch),
                    start_slot: slot_idx,
                    len: 1,
                };
            }
            Self::Ready(values) => {
                let mut entries = Vec::with_capacity((values.len() + 1).max(hint));
                for v in std::mem::take(values) {
                    entries.push(OrderedSlot::Ready(v));
                }
                entries.push(OrderedSlot::Slot(slot_idx));
                *self = Self::SingleIndexed {
                    batch: Arc::clone(batch),
                    entries,
                };
            }
            Self::SingleContiguous {
                batch: existing_batch,
                start_slot,
                len,
            } => {
                if Arc::ptr_eq(existing_batch, batch) && *start_slot + *len == slot_idx {
                    *len += 1;
                } else if Arc::ptr_eq(existing_batch, batch) {
                    let mut slots = Vec::with_capacity((*len as usize + 1).max(hint));
                    let base = *start_slot;
                    for offset in 0..*len {
                        slots.push(base + offset);
                    }
                    slots.push(slot_idx);
                    *self = Self::SingleSlots {
                        batch: Arc::clone(existing_batch),
                        slots,
                    };
                } else {
                    let old_batch = Arc::clone(existing_batch);
                    let range = *start_slot..(*start_slot + *len);
                    *self = Self::upgrade_slots_to_multi(&old_batch, range, batch, slot_idx, hint);
                }
            }
            Self::SingleSlots {
                batch: existing_batch,
                slots,
            } => {
                if Arc::ptr_eq(existing_batch, batch) {
                    slots.push(slot_idx);
                } else {
                    let old_batch = Arc::clone(existing_batch);
                    let old_slots = std::mem::take(slots);
                    *self = Self::upgrade_slots_to_multi(
                        &old_batch,
                        old_slots.into_iter(),
                        batch,
                        slot_idx,
                        0,
                    );
                }
            }
            Self::SingleIndexed {
                batch: existing_batch,
                entries,
            } => {
                if Arc::ptr_eq(existing_batch, batch) {
                    entries.push(OrderedSlot::Slot(slot_idx));
                } else {
                    let old_batch = Arc::clone(existing_batch);
                    let old_entries = std::mem::take(entries);
                    let mut multi = Vec::with_capacity(old_entries.len() + 1);
                    for slot in old_entries {
                        match slot {
                            OrderedSlot::Ready(v) => multi.push(OrderedEntry::Ready(v)),
                            OrderedSlot::Slot(idx) => {
                                multi.push(OrderedEntry::Pending(LoadFuture::pending(
                                    Arc::clone(&old_batch),
                                    idx,
                                )));
                            }
                        }
                    }
                    multi.push(OrderedEntry::Pending(LoadFuture::pending(
                        Arc::clone(batch),
                        slot_idx,
                    )));
                    *self = Self::Multi { entries: multi };
                }
            }
            Self::Multi { entries } => {
                entries.push(OrderedEntry::Pending(LoadFuture::pending(
                    Arc::clone(batch),
                    slot_idx,
                )));
            }
        }
    }

    fn into_state(self) -> LoadManyOrderedState<V, E> {
        match self {
            Self::Ready(values) => LoadManyOrderedState::Ready(Ok(values)),
            Self::SingleContiguous {
                batch,
                start_slot,
                len,
            } => LoadManyOrderedState::SingleContiguous {
                batch,
                start_slot,
                len,
                waiter: SlotWaiter::UNREGISTERED,
            },
            Self::SingleSlots { batch, slots } => LoadManyOrderedState::SingleSlots {
                batch,
                slots,
                waiter: SlotWaiter::UNREGISTERED,
            },
            Self::SingleIndexed { batch, entries } => LoadManyOrderedState::SingleIndexed {
                batch,
                entries,
                waiter: SlotWaiter::UNREGISTERED,
            },
            Self::Multi { entries } => LoadManyOrderedState::Multi { entries },
        }
    }
}

#[inline(never)]
fn enqueue_uncached_dedup<K, V, E>(
    pending_index: &mut FastHashMap<K, u32>,
    pending: &mut PendingQueue<K, V, E>,
    chunk_layout: ChunkLayout,
    has_pending: &AtomicBool,
    key: K,
) -> LoadFuture<V, E>
where
    K: Eq + Hash + Clone,
{
    let initial_cap = if pending_index.capacity() == 0 {
        reserve_initial_map(pending_index);
        32
    } else {
        0
    };
    match pending_index.entry(key) {
        Entry::Occupied(occ) => {
            let slot_idx = *occ.get();
            let pb = pending
                .open_batch()
                .expect("pending batch must be open when pending_index is occupied");
            LoadFuture::pending(Arc::clone(&pb.batch), slot_idx)
        }
        Entry::Vacant(vac) => {
            let slot_idx = next_slot_idx(pending.len());
            // Clone BEFORE opening the batch so a panicking `K::clone()`
            // leaves `PendingQueue`, `pending_index`, and `has_pending`
            // completely untouched.
            let key_for_pending = vac.key().clone();
            let (batch_ref, pending_keys) = pending.push_uncached_and_get_keys(
                key_for_pending,
                false,
                initial_cap,
                chunk_layout,
                has_pending,
            );
            let batch = Arc::clone(batch_ref);
            vac.insert(slot_idx);
            let len = pending_index.len();
            if len >= 28 && len == pending_index.capacity() {
                grow_map_4x(pending_index, pending_keys, len);
            }
            LoadFuture::pending(batch, slot_idx)
        }
    }
}

#[cold]
#[inline(never)]
fn enqueue_uncached<K, V, E>(
    pending: &mut PendingQueue<K, V, E>,
    chunk_layout: ChunkLayout,
    has_pending: &AtomicBool,
    key: K,
) -> LoadFuture<V, E> {
    let slot_idx = next_slot_idx(pending.len());
    let batch = Arc::clone(pending.push_uncached(key, true, 0, chunk_layout, has_pending));
    LoadFuture::pending(batch, slot_idx)
}

impl<K, V, E> LoaderState<K, V, E>
where
    K: Eq + Hash + Clone,
    V: Clone,
    E: Clone,
{
    #[inline]
    pub(super) fn enqueue_locked(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        key: K,
    ) -> LoadFuture<V, E> {
        match &mut self.index {
            KeyIndex::Cached(cache) => {
                if !self.primed.is_empty()
                    && let Some(val) = self.primed.get(&key)
                {
                    return LoadFuture::ready(Ok(val.clone()));
                }
                let initial_cap = if cache.capacity() == 0 {
                    reserve_initial_map(cache);
                    32
                } else {
                    cache.len().clamp(4, 32)
                };
                match cache.entry(key) {
                    Entry::Occupied(occ) => {
                        match resolve_cached_entry(*occ.get(), &self.pending, &self.batches) {
                            CachedSlot::Ready(res) => LoadFuture::ready(res),
                            CachedSlot::Pending(batch, slot_idx) => {
                                LoadFuture::pending(Arc::clone(batch), slot_idx)
                            }
                        }
                    }
                    Entry::Vacant(vac) => {
                        let slot_idx = next_slot_idx(self.pending.len());
                        // Clone BEFORE opening the batch so a panicking `K::clone()`
                        // leaves `PendingQueue`, `BatchTable`, `cache`, and `has_pending`
                        // completely untouched.
                        let key_for_pending = vac.key().clone();
                        let (batch_id, batch_ref, pending_keys) = self.pending.push_cached(
                            key_for_pending,
                            &mut self.batches,
                            self.cache_mutation_epoch,
                            chunk_layout,
                            has_pending,
                            initial_cap,
                        );
                        let batch = Arc::clone(batch_ref);
                        vac.insert(CacheEntry::batch(batch_id, slot_idx));
                        let len = cache.len();
                        if len >= 28 && len == cache.capacity() {
                            grow_map_4x(cache, pending_keys, len);
                        }
                        LoadFuture::pending(batch, slot_idx)
                    }
                }
            }
            KeyIndex::UncachedDedup(pending_index) => enqueue_uncached_dedup(
                pending_index,
                &mut self.pending,
                chunk_layout,
                has_pending,
                key,
            ),
            KeyIndex::Uncached => {
                enqueue_uncached(&mut self.pending, chunk_layout, has_pending, key)
            }
        }
    }

    pub(super) fn load_many<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        iter: I,
        lower: usize,
    ) -> LoadManyState<K, V, E>
    where
        I: Iterator<Item = K>,
    {
        match &self.index {
            KeyIndex::Cached(cache) => {
                if cache.is_empty() && self.primed.is_empty() {
                    self.load_many_cached_cold(chunk_layout, has_pending, iter, lower)
                } else {
                    self.load_many_cached_warm(chunk_layout, has_pending, iter, lower)
                }
            }
            KeyIndex::UncachedDedup(_) => {
                self.load_many_uncached_dedup(chunk_layout, has_pending, iter, lower)
            }
            KeyIndex::Uncached => {
                self.load_many_uncached_no_dedup(chunk_layout, has_pending, iter, lower)
            }
        }
    }

    pub(super) fn load_many_ordered<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        iter: I,
        lower: usize,
    ) -> LoadManyOrderedState<V, E>
    where
        I: Iterator<Item = K>,
    {
        match &self.index {
            KeyIndex::Cached(cache) => {
                if cache.is_empty() && self.primed.is_empty() {
                    self.load_many_ordered_cached_cold(chunk_layout, has_pending, iter, lower)
                } else {
                    self.load_many_ordered_cached_warm(chunk_layout, has_pending, iter, lower)
                }
            }
            KeyIndex::UncachedDedup(_) => {
                self.load_many_ordered_uncached_dedup(chunk_layout, has_pending, iter, lower)
            }
            KeyIndex::Uncached => {
                self.load_many_ordered_uncached_no_dedup(chunk_layout, has_pending, iter, lower)
            }
        }
    }

    #[inline]
    fn load_many_cached_cold<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        mut iter: I,
        lower: usize,
    ) -> LoadManyState<K, V, E>
    where
        I: Iterator<Item = K>,
    {
        let KeyIndex::Cached(cache) = &mut self.index else {
            unreachable!("load_many_cached_cold requires KeyIndex::Cached");
        };
        let Some(first_key) = iter.next() else {
            return LoadManyState::Ready(Ok(HashMap::new()));
        };
        let start_slot = next_slot_idx(self.pending.len());
        let mut keys_vec = Vec::with_capacity(lower.min(64));
        let init_cap = lower.min(28);
        if init_cap > 0 {
            cache.reserve(init_cap);
            self.pending.reserve_if_open(init_cap);
        }
        let mut seen = 1usize;
        let mut unique = 1usize;
        // `cache` started empty, so the very first key is guaranteed vacant.
        let (first_batch_id, batch) = match cache.entry(first_key) {
            Entry::Vacant(vac) => {
                // Clone BEFORE opening/mutating `pending` so a panicking `K::clone()`
                // leaves the queue unchanged before `PendingTx` rolls back prior keys.
                let key_for_keys_vec = vac.key().clone();
                let key_for_pending = vac.key().clone();
                let (batch_id, batch_ref, _) = self.pending.push_cached(
                    key_for_pending,
                    &mut self.batches,
                    self.cache_mutation_epoch,
                    chunk_layout,
                    has_pending,
                    init_cap,
                );
                let batch = Arc::clone(batch_ref);
                vac.insert(CacheEntry::batch(batch_id, start_slot));
                keys_vec.push(key_for_keys_vec);
                (batch_id, batch)
            }
            Entry::Occupied(_) => unreachable!("cache started empty"),
        };
        let PendingQueue::Open {
            keys: pending_keys, ..
        } = &mut self.pending
        else {
            unreachable!("PendingQueue is Open after push_cached");
        };
        const {
            let Some((PendingQueuePhase::Open, PendingQueueEffect::AppendToOpen)) =
                pending_queue_transition(PendingQueuePhase::Open, PendingQueueEvent::EnqueueKey)
            else {
                panic!("Open + EnqueueKey must append");
            };
        }
        for key in iter {
            seen += 1;
            if let Entry::Vacant(vac) = cache.entry(key) {
                unique += 1;
                let slot_idx = next_slot_idx(pending_keys.len());
                let key_for_keys_vec = vac.key().clone();
                let key_for_pending = vac.key().clone();
                pending_keys.push(key_for_pending);
                vac.insert(CacheEntry::batch(first_batch_id, slot_idx));
                keys_vec.push(key_for_keys_vec);
                // Adaptively reserve right at the initial 28-entry capacity boundary
                // (before key #29 would trigger a throwaway 32 -> 64 rehash) for large
                // mostly-unique batches without over-allocating high-duplication inputs.
                if seen == 28 && unique >= 25 && lower > 28 {
                    let remaining = lower - 28;
                    pending_keys.reserve(remaining);
                    cache.reserve(remaining);
                    keys_vec.reserve(remaining);
                }
            }
        }
        LoadManyState::SingleContiguous {
            batch,
            start_slot,
            keys: keys_vec,
            waiter: SlotWaiter::UNREGISTERED,
        }
    }

    #[inline]
    fn load_many_cached_warm<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        mut iter: I,
        lower: usize,
    ) -> LoadManyState<K, V, E>
    where
        I: Iterator<Item = K>,
    {
        let call_start_slot = next_slot_idx(self.pending.len());
        let mut builder = WarmManyBuilder::new(lower);
        let had_miss = match self.load_many_cached_warm_phase1(
            chunk_layout,
            has_pending,
            &mut iter,
            lower,
            &mut builder,
        ) {
            Ok(had_miss) => had_miss,
            Err(err) => return LoadManyState::Ready(Err(err)),
        };

        if had_miss
            && let Err(err) =
                self.load_many_cached_warm_phase2(call_start_slot, iter, lower, &mut builder)
        {
            return LoadManyState::Ready(Err(err));
        }

        builder.into_state()
    }

    /// Phase 1 of warm `load_many`: before the first cache miss, look up by
    /// reference so cache-hit batches never clone `K` or reserve `cache`/`pending`.
    #[inline]
    fn load_many_cached_warm_phase1<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        iter: &mut I,
        lower: usize,
        builder: &mut WarmManyBuilder<K, V, E>,
    ) -> Result<bool, E>
    where
        I: Iterator<Item = K>,
    {
        let KeyIndex::Cached(cache) = &mut self.index else {
            unreachable!("load_many_cached_warm requires KeyIndex::Cached");
        };
        let has_primed = !self.primed.is_empty();
        let primed_only = has_primed && cache.is_empty();
        let mut reserved_miss = false;
        let mut seen = 0usize;

        for key in iter {
            seen += 1;
            if has_primed && let Some(opt) = self.primed.get(&key) {
                if let Some(val) = opt {
                    builder.insert_value(key, val.clone());
                }
                continue;
            }
            if !primed_only && let Some(&entry) = cache.get(&key) {
                builder.record_hit(entry, key, &self.pending, &self.batches, lower)?;
                continue;
            }

            let remaining = lower.saturating_sub(seen - 1);
            let cap_hint = if !reserved_miss && remaining > 1 {
                reserved_miss = true;
                self.pending.reserve_if_open(remaining);
                cache.reserve(remaining);
                remaining
            } else {
                0
            };
            match cache.entry(key) {
                Entry::Vacant(vac) => {
                    let slot_idx = next_slot_idx(self.pending.len());
                    // Clone both copies BEFORE opening/mutating `pending` so a
                    // panicking `K::clone()` cannot leave `pending` and `cache`
                    // out of sync.
                    let key_for_pending = vac.key().clone();
                    let key_for_acc = vac.key().clone();
                    let (batch_id, batch_ref, _) = self.pending.push_cached(
                        key_for_pending,
                        &mut self.batches,
                        self.cache_mutation_epoch,
                        chunk_layout,
                        has_pending,
                        cap_hint,
                    );
                    vac.insert(CacheEntry::batch(batch_id, slot_idx));
                    builder.push_pending(key_for_acc, batch_ref, slot_idx, remaining);
                    return Ok(true);
                }
                Entry::Occupied(occ) => {
                    // Only reachable if `K`'s `Hash`/`Eq` is inconsistent across calls.
                    let entry = *occ.get();
                    builder.record_hit(
                        entry,
                        occ.key().clone(),
                        &self.pending,
                        &self.batches,
                        remaining,
                    )?;
                }
            }
        }
        Ok(false)
    }

    /// Phase 2 of warm `load_many`: once a miss has opened `pending` and reserved
    /// `cache`, probe `cache` once per key via `cache.entry(key)` and append misses
    /// directly to `pending_keys`, skipping duplicate keys already queued in this call.
    #[inline]
    fn load_many_cached_warm_phase2<I>(
        &mut self,
        call_start_slot: u32,
        iter: I,
        lower: usize,
        builder: &mut WarmManyBuilder<K, V, E>,
    ) -> Result<(), E>
    where
        I: Iterator<Item = K>,
    {
        let KeyIndex::Cached(cache) = &mut self.index else {
            unreachable!("load_many_cached_warm requires KeyIndex::Cached");
        };
        let PendingQueue::Open {
            batch: open_batch,
            keys: pending_keys,
            ..
        } = &mut self.pending
        else {
            unreachable!("PendingQueue is Open after push_cached");
        };
        const {
            let Some((PendingQueuePhase::Open, PendingQueueEffect::AppendToOpen)) =
                pending_queue_transition(PendingQueuePhase::Open, PendingQueueEvent::EnqueueKey)
            else {
                panic!("Open + EnqueueKey must append");
            };
        }
        let open_batch_id = open_batch.id;
        let has_primed = !self.primed.is_empty();
        for key in iter {
            if has_primed && let Some(opt) = self.primed.get(&key) {
                if let Some(val) = opt {
                    builder.insert_value(key, val.clone());
                }
                continue;
            }
            match cache.entry(key) {
                Entry::Vacant(vac) => {
                    let slot_idx = next_slot_idx(pending_keys.len());
                    let key_for_pending = vac.key().clone();
                    let key_for_acc = vac.key().clone();
                    pending_keys.push(key_for_pending);
                    vac.insert(CacheEntry::batch(open_batch_id, slot_idx));
                    builder.push_pending(key_for_acc, &open_batch.batch, slot_idx, lower);
                }
                Entry::Occupied(occ) => {
                    let entry = *occ.get();
                    if entry.batch_id == open_batch_id {
                        if entry.slot_idx >= call_start_slot {
                            // Already queued and recorded earlier in this call.
                            continue;
                        }
                        builder.push_pending(
                            occ.key().clone(),
                            &open_batch.batch,
                            entry.slot_idx,
                            lower,
                        );
                    } else {
                        let batch = self.batches.get(entry.batch_id);
                        match batch.try_read_fast(entry.slot_idx) {
                            Some(Ok(Some(val))) => builder.insert_value(occ.key().clone(), val),
                            Some(Ok(None)) => {}
                            Some(Err(err)) => return Err(err),
                            None => builder.push_pending(
                                occ.key().clone(),
                                batch,
                                entry.slot_idx,
                                lower,
                            ),
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[inline]
    fn load_many_uncached_dedup_cold<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        mut iter: I,
        lower: usize,
    ) -> LoadManyState<K, V, E>
    where
        I: Iterator<Item = K>,
    {
        let KeyIndex::UncachedDedup(pending_index) = &mut self.index else {
            unreachable!("load_many_uncached_dedup_cold requires KeyIndex::UncachedDedup");
        };
        let start_slot = next_slot_idx(self.pending.len());
        let mut keys_vec = Vec::with_capacity(lower.min(64));
        let mut batch: Option<Arc<Batch<V, E>>> = None;
        let mut seen = 0usize;
        let mut unique = 0usize;
        for key in iter.by_ref() {
            seen += 1;
            if let Entry::Vacant(vac) = pending_index.entry(key) {
                unique += 1;
                let slot_idx = next_slot_idx(self.pending.len());
                // Clone BEFORE opening/pushing so a panicking `K::clone()`
                // leaves the queue unchanged.
                let key_for_keys_vec = vac.key().clone();
                let key_for_pending = vac.key().clone();
                let batch_ref = self.pending.push_uncached(
                    key_for_pending,
                    false,
                    lower,
                    chunk_layout,
                    has_pending,
                );
                batch = Some(Arc::clone(batch_ref));
                vac.insert(slot_idx);
                keys_vec.push(key_for_keys_vec);
                break;
            }
        }
        let Some(batch) = batch else {
            return LoadManyState::Ready(Ok(HashMap::new()));
        };
        let PendingQueue::Open {
            keys: pending_keys, ..
        } = &mut self.pending
        else {
            unreachable!("PendingQueue is Open after push_uncached");
        };
        const {
            let Some((PendingQueuePhase::Open, PendingQueueEffect::AppendToOpen)) =
                pending_queue_transition(PendingQueuePhase::Open, PendingQueueEvent::EnqueueKey)
            else {
                panic!("Open + EnqueueKey must append");
            };
        }
        for key in iter {
            seen += 1;
            if let Entry::Vacant(vac) = pending_index.entry(key) {
                unique += 1;
                let slot_idx = next_slot_idx(pending_keys.len());
                let key_for_keys_vec = vac.key().clone();
                let key_for_pending = vac.key().clone();
                pending_keys.push(key_for_pending);
                vac.insert(slot_idx);
                keys_vec.push(key_for_keys_vec);
                if seen == 28 && unique >= 25 && lower > 64 {
                    keys_vec.reserve(lower - 28);
                }
            }
        }
        LoadManyState::SingleContiguous {
            batch,
            start_slot,
            keys: keys_vec,
            waiter: SlotWaiter::UNREGISTERED,
        }
    }

    #[inline]
    fn load_many_uncached_dedup<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        iter: I,
        lower: usize,
    ) -> LoadManyState<K, V, E>
    where
        I: Iterator<Item = K>,
    {
        let KeyIndex::UncachedDedup(pending_index) = &mut self.index else {
            unreachable!("load_many_uncached_dedup requires KeyIndex::UncachedDedup");
        };
        if lower > 0 {
            self.pending.reserve_if_open(lower);
            pending_index.reserve(lower);
        }
        if pending_index.is_empty() {
            return self.load_many_uncached_dedup_cold(chunk_layout, has_pending, iter, lower);
        }

        let PendingQueue::Open {
            batch: open_pending_batch,
            keys: pending_keys,
            ..
        } = &mut self.pending
        else {
            unreachable!("pending batch must be open when pending_index is non-empty");
        };
        const {
            let Some((PendingQueuePhase::Open, PendingQueueEffect::AppendToOpen)) =
                pending_queue_transition(PendingQueuePhase::Open, PendingQueueEvent::EnqueueKey)
            else {
                panic!("Open + EnqueueKey must append");
            };
        }
        let call_start_slot = next_slot_idx(pending_keys.len());
        let open_batch = Arc::clone(&open_pending_batch.batch);
        let mut entries = Vec::with_capacity(lower);
        for key in iter {
            match pending_index.entry(key) {
                Entry::Occupied(occ) => {
                    let idx = *occ.get();
                    if idx >= call_start_slot {
                        // Already queued and recorded in `entries` earlier in this call.
                        continue;
                    }
                    entries.push((occ.key().clone(), idx));
                }
                Entry::Vacant(vac) => {
                    let idx = next_slot_idx(pending_keys.len());
                    // Clone both copies BEFORE pushing to `pending_keys` so a
                    // panicking `K::clone()` cannot desynchronize `pending` and
                    // `pending_index`.
                    let key_for_pending = vac.key().clone();
                    let key_for_entries = vac.key().clone();
                    pending_keys.push(key_for_pending);
                    vac.insert(idx);
                    entries.push((key_for_entries, idx));
                }
            }
        }
        if entries.is_empty() {
            LoadManyState::Ready(Ok(HashMap::new()))
        } else {
            LoadManyState::SingleIndexed {
                batch: open_batch,
                entries,
                waiter: SlotWaiter::UNREGISTERED,
                results: HashMap::new(),
            }
        }
    }

    #[inline]
    fn load_many_uncached_no_dedup<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        mut iter: I,
        lower: usize,
    ) -> LoadManyState<K, V, E>
    where
        I: Iterator<Item = K>,
    {
        let Some(first) = iter.next() else {
            return LoadManyState::Ready(Ok(HashMap::new()));
        };
        let start_slot = next_slot_idx(self.pending.len());
        let mut keys_vec = Vec::with_capacity(lower);
        let first_for_pending = first.clone();
        let (batch_ref, pending_keys) = self.pending.push_uncached_and_get_keys(
            first_for_pending,
            true,
            lower,
            chunk_layout,
            has_pending,
        );
        let batch = Arc::clone(batch_ref);
        if lower > 1 {
            pending_keys.reserve(lower - 1);
        }
        keys_vec.push(first);
        for key in iter {
            let _ = next_slot_idx(pending_keys.len());
            let key_for_pending = key.clone();
            pending_keys.push(key_for_pending);
            keys_vec.push(key);
        }
        LoadManyState::SingleContiguous {
            batch,
            start_slot,
            keys: keys_vec,
            waiter: SlotWaiter::UNREGISTERED,
        }
    }

    #[inline]
    fn load_many_ordered_cached_cold<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        mut iter: I,
        lower: usize,
    ) -> LoadManyOrderedState<V, E>
    where
        I: Iterator<Item = K>,
    {
        enum ColdSlots {
            Contiguous(u32),
            Slots(Vec<u32>),
        }

        let KeyIndex::Cached(cache) = &mut self.index else {
            unreachable!("load_many_ordered_cached_cold requires KeyIndex::Cached");
        };
        let Some(first_key) = iter.next() else {
            return LoadManyOrderedState::Ready(Ok(Vec::new()));
        };
        let start_slot = next_slot_idx(self.pending.len());
        // Reserve directly for small/medium batches (<= 112 keys) to eliminate
        // throwaway rehashes/reallocs; for larger inputs reserve 28 and expand
        // adaptively once uniqueness is observed.
        let init = if lower <= 112 { lower } else { 28 };
        if init > 0 {
            cache.reserve(init);
            self.pending.reserve_if_open(init);
        }
        let mut seen = 1usize;
        let mut unique = 1usize;
        // `cache` started empty, so the very first key is guaranteed vacant.
        let key_for_pending = first_key.clone();
        let (first_batch_id, batch) = match cache.entry(first_key) {
            Entry::Vacant(vac) => {
                let (batch_id, batch_ref, _) = self.pending.push_cached(
                    key_for_pending,
                    &mut self.batches,
                    self.cache_mutation_epoch,
                    chunk_layout,
                    has_pending,
                    init,
                );
                let batch = Arc::clone(batch_ref);
                vac.insert(CacheEntry::batch(batch_id, start_slot));
                (batch_id, batch)
            }
            Entry::Occupied(_) => unreachable!("cache started empty"),
        };
        let PendingQueue::Open {
            keys: pending_keys, ..
        } = &mut self.pending
        else {
            unreachable!("PendingQueue is Open after push_cached");
        };
        const {
            let Some((PendingQueuePhase::Open, PendingQueueEffect::AppendToOpen)) =
                pending_queue_transition(PendingQueuePhase::Open, PendingQueueEvent::EnqueueKey)
            else {
                panic!("Open + EnqueueKey must append");
            };
        }
        let mut slots = ColdSlots::Contiguous(1);
        for key in iter {
            seen += 1;
            let slot_idx = match cache.entry(key) {
                Entry::Occupied(occ) => occ.get().slot_idx,
                Entry::Vacant(vac) => {
                    unique += 1;
                    let idx = next_slot_idx(pending_keys.len());
                    let key_for_pending = vac.key().clone();
                    pending_keys.push(key_for_pending);
                    vac.insert(CacheEntry::batch(first_batch_id, idx));
                    if seen == 28 && unique >= 25 && lower > 112 {
                        let remaining = lower - 28;
                        pending_keys.reserve(remaining);
                        cache.reserve(remaining);
                    }
                    idx
                }
            };
            match &mut slots {
                ColdSlots::Contiguous(len) => {
                    if start_slot + *len == slot_idx {
                        *len += 1;
                    } else {
                        let mut vec = Vec::with_capacity((*len as usize + 1).max(lower));
                        for offset in 0..*len {
                            vec.push(start_slot + offset);
                        }
                        vec.push(slot_idx);
                        slots = ColdSlots::Slots(vec);
                    }
                }
                ColdSlots::Slots(vec) => vec.push(slot_idx),
            }
        }
        match slots {
            ColdSlots::Contiguous(len) => LoadManyOrderedState::SingleContiguous {
                batch,
                start_slot,
                len,
                waiter: SlotWaiter::UNREGISTERED,
            },
            ColdSlots::Slots(slots) => LoadManyOrderedState::SingleSlots {
                batch,
                slots,
                waiter: SlotWaiter::UNREGISTERED,
            },
        }
    }

    #[inline]
    fn load_many_ordered_cached_warm<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        iter: I,
        lower: usize,
    ) -> LoadManyOrderedState<V, E>
    where
        I: Iterator<Item = K>,
    {
        let KeyIndex::Cached(cache) = &mut self.index else {
            unreachable!("load_many_ordered_cached_warm requires KeyIndex::Cached");
        };
        let mut acc = OrderedAcc::Ready(Vec::new());
        let mut reserved_miss = false;
        let mut seen = 0usize;
        let has_primed = !self.primed.is_empty();
        for key in iter {
            seen += 1;
            if has_primed && let Some(val) = self.primed.get(&key) {
                acc.push_ready(val.clone(), lower);
                continue;
            }
            match cache.entry(key) {
                Entry::Occupied(occ) => {
                    if let Err(err) = record_warm_ordered_hit(
                        *occ.get(),
                        &self.pending,
                        &self.batches,
                        &mut acc,
                        lower,
                    ) {
                        return LoadManyOrderedState::Ready(Err(err));
                    }
                }
                Entry::Vacant(vac) => {
                    let remaining = lower.saturating_sub(seen - 1);
                    // Reserve `cache` BEFORE `vac.insert(...)` on the first miss so a
                    // full table grows once to the final size instead of triggering a
                    // throwaway 2x rehash followed by a second reserve rehash.
                    let (vac, cap_hint) = if !reserved_miss && remaining > 1 {
                        reserved_miss = true;
                        let key = vac.into_key();
                        self.pending.reserve_if_open(remaining);
                        cache.reserve(remaining);
                        match cache.entry(key) {
                            Entry::Vacant(vac) => (vac, remaining),
                            Entry::Occupied(occ) => {
                                if let Err(err) = record_warm_ordered_hit(
                                    *occ.get(),
                                    &self.pending,
                                    &self.batches,
                                    &mut acc,
                                    lower,
                                ) {
                                    return LoadManyOrderedState::Ready(Err(err));
                                }
                                continue;
                            }
                        }
                    } else {
                        (vac, 0)
                    };
                    let slot_idx = next_slot_idx(self.pending.len());
                    // Clone BEFORE opening/mutating `pending` so a panicking `K::clone()`
                    // leaves the queue unchanged before `PendingTx` rolls back prior keys.
                    let key_for_pending = vac.key().clone();
                    let (batch_id, batch_ref, _) = self.pending.push_cached(
                        key_for_pending,
                        &mut self.batches,
                        self.cache_mutation_epoch,
                        chunk_layout,
                        has_pending,
                        cap_hint,
                    );
                    vac.insert(CacheEntry::batch(batch_id, slot_idx));
                    acc.push_pending(batch_ref, slot_idx, lower);
                }
            }
        }
        acc.into_state()
    }

    #[inline]
    fn load_many_ordered_uncached_dedup<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        iter: I,
        lower: usize,
    ) -> LoadManyOrderedState<V, E>
    where
        I: Iterator<Item = K>,
    {
        let KeyIndex::UncachedDedup(pending_index) = &mut self.index else {
            unreachable!("load_many_ordered_uncached_dedup requires KeyIndex::UncachedDedup");
        };
        if lower > 0 {
            self.pending.reserve_if_open(lower);
            pending_index.reserve(lower);
        }
        let mut acc = OrderedAcc::Ready(Vec::new());
        for key in iter {
            let (batch_ref, slot_idx) = match pending_index.entry(key) {
                Entry::Occupied(occ) => {
                    let idx = *occ.get();
                    let pb = self
                        .pending
                        .open_batch()
                        .expect("pending batch must be open when pending_index is occupied");
                    (&pb.batch, idx)
                }
                Entry::Vacant(vac) => {
                    let idx = next_slot_idx(self.pending.len());
                    let key_for_pending = vac.key().clone();
                    let batch_ref = self.pending.push_uncached(
                        key_for_pending,
                        false,
                        lower,
                        chunk_layout,
                        has_pending,
                    );
                    vac.insert(idx);
                    (batch_ref, idx)
                }
            };
            acc.push_pending(batch_ref, slot_idx, lower);
        }
        acc.into_state()
    }

    #[inline]
    fn load_many_ordered_uncached_no_dedup<I>(
        &mut self,
        chunk_layout: ChunkLayout,
        has_pending: &AtomicBool,
        mut iter: I,
        lower: usize,
    ) -> LoadManyOrderedState<V, E>
    where
        I: Iterator<Item = K>,
    {
        let Some(first) = iter.next() else {
            return LoadManyOrderedState::Ready(Ok(Vec::new()));
        };
        let start_slot = next_slot_idx(self.pending.len());
        let (batch_ref, pending_keys) =
            self.pending
                .push_uncached_and_get_keys(first, true, lower, chunk_layout, has_pending);
        let batch = Arc::clone(batch_ref);
        if lower > 1 {
            pending_keys.reserve(lower - 1);
        }
        let mut count = 1u32;
        for key in iter {
            let _ = next_slot_idx(pending_keys.len());
            pending_keys.push(key);
            count += 1;
        }
        LoadManyOrderedState::SingleContiguous {
            batch,
            start_slot,
            len: count,
            waiter: SlotWaiter::UNREGISTERED,
        }
    }
}
