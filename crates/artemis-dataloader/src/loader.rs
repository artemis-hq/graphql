//! Core [`BatchLoader`], [`LoaderConfig`], [`DataLoader`], [`DispatchFuture`], and [`Dispatchable`] types.

use std::any::{TypeId, type_name};
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::hash::Hash;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::Instant;

use crate::hash::{FastBuildHasher, FastHashMap};
use crate::join::{ActiveDispatches, WavePass, WaveSource, run_with_dispatch};
use crate::lifecycle::{
    BatchEffect, BatchEvent, BatchPhase, ChunkDispatchEffect, ChunkDispatchEvent,
    ChunkDispatchPhase, Eviction, KeyPhase, PendingQueueEffect, PendingQueueEvent,
    PendingQueuePhase, WaveAction, WaveEvent, WavePhase, batch_transition,
    chunk_dispatch_transition, pending_queue_transition, transition, wave_transition,
};
use crate::observer::{
    ActiveObserver, BatchCounts, ChunkTiming, LoaderObserver, SharedObserver, combine_observers,
    fire_batch_end, fire_batch_start,
};
use crate::slot::{
    Batch, ChunkLayout, LoadFuture, LoadManyFuture, LoadManyOrderedFuture, LoadManyOrderedState,
    LoadManyState, OrderedEntry, OrderedSlot, SlotWaiter,
};

/// Internal batch output representation used by [`DataLoader`] so
/// [`PositionalBatchLoader`], [`TryBatchLoader`], and
/// [`TryPositionalBatchLoader`] can settle batch slots directly without
/// double-wrapping `Result` or allocating unnecessary `HashMap`s.
#[doc(hidden)]
pub enum BatchOutput<K, V, E = std::convert::Infallible> {
    /// Keyed map output returned by [`BatchLoader::load_batch`].
    Map(HashMap<K, V>),
    /// Positional output aligned 1:1 with `keys` returned by
    /// [`PositionalBatchLoader::load_batch_positional`].
    Positional(Vec<Option<V>>),
    /// Per-key fallible map output returned by [`TryBatchLoader::load_batch_try`].
    TryMap(HashMap<K, Result<V, E>>),
    /// Per-key fallible positional output aligned 1:1 with `keys` returned by
    /// [`TryPositionalBatchLoader::load_batch_try_positional`].
    TryPositional(Vec<Option<Result<V, E>>>),
}

/// Trait implemented by backend data sources to load a batch of keys at once.
///
/// The returned `HashMap` maps each found key to its value. Keys omitted from the
/// returned map resolve to `Ok(None)` in [`DataLoader::load`].
pub trait BatchLoader: Send + Sync {
    /// Key type used to identify items in a batch.
    type Key: Eq + Hash + Clone + Send + Sync + 'static;
    /// Value type returned for each key.
    type Value: Clone + Send + Sync + 'static;
    /// Error type returned if the batch load fails.
    type Error: Clone + Send + Sync + 'static;

    /// Load values for `keys` in a single batch call.
    fn load_batch(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<Output = Result<HashMap<Self::Key, Self::Value>, Self::Error>> + Send;

    /// Default [`LoaderConfig`] used by [`DataLoader::new`].
    ///
    /// Defaults to [`LoaderConfig::new()`]. Callers passing an explicit config
    /// to [`DataLoader::with_config`] always override this value.
    fn default_config(&self) -> LoaderConfig {
        LoaderConfig::new()
    }

    /// Internal dispatch entry point used by [`DataLoader`].
    ///
    /// Regular [`BatchLoader`] implementations inherit this default method,
    /// which forwards to [`Self::load_batch`]. [`Positional`], [`TryLoader`],
    /// and [`TryPositional`] override it to preserve positional or per-key
    /// failure structure directly.
    #[doc(hidden)]
    #[allow(clippy::type_complexity)]
    fn load_batch_output(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<Output = Result<BatchOutput<Self::Key, Self::Value, Self::Error>, Self::Error>> + Send
    {
        async move { self.load_batch(keys).await.map(BatchOutput::Map) }
    }
}

/// Variant of [`BatchLoader`] for backends that return values aligned 1:1 with
/// the input `keys` slice (`results.len() == keys.len()`), avoiding
/// intermediate `HashMap` allocation and key re-hashing.
///
/// Use [`DataLoader::from_positional`] or
/// [`DataLoader::from_positional_with_config`] to construct a [`DataLoader`]
/// backed by a `PositionalBatchLoader`.
pub trait PositionalBatchLoader: Send + Sync {
    /// Key type used to identify items in a batch.
    type Key: Eq + Hash + Clone + Send + Sync + 'static;
    /// Value type returned for each key.
    type Value: Clone + Send + Sync + 'static;
    /// Error type returned if the batch load fails.
    type Error: Clone + Send + Sync + 'static;

    /// Load values positionally for `keys`.
    ///
    /// Element `i` corresponds to `keys[i]` (`None` means not found).
    /// If the returned `Vec` is shorter than `keys`, trailing keys resolve to
    /// `Ok(None)`; if longer, extra elements are ignored.
    fn load_batch_positional(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<Output = Result<Vec<Option<Self::Value>>, Self::Error>> + Send;

    /// Default [`LoaderConfig`] used by [`DataLoader::from_positional`].
    ///
    /// Defaults to [`LoaderConfig::new()`]. Callers passing an explicit config
    /// to [`DataLoader::from_positional_with_config`] always override this value.
    fn default_config(&self) -> LoaderConfig {
        LoaderConfig::new()
    }
}

/// Adapter wrapping a [`PositionalBatchLoader`] so it can be stored in a
/// [`DataLoader`] and registered in a [`LoaderRegistry`](crate::LoaderRegistry).
///
/// Prefer constructing a positional loader via [`DataLoader::from_positional`]
/// or [`DataLoader::from_positional_with_config`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Positional<L>(pub L);

impl<L> Positional<L> {
    /// Wrap a [`PositionalBatchLoader`].
    #[inline]
    pub const fn new(loader: L) -> Self {
        Self(loader)
    }

    /// Borrow the underlying [`PositionalBatchLoader`].
    #[inline]
    pub const fn inner(&self) -> &L {
        &self.0
    }

    /// Unwrap and return the underlying [`PositionalBatchLoader`].
    #[inline]
    pub fn into_inner(self) -> L {
        self.0
    }
}

impl<L> BatchLoader for Positional<L>
where
    L: PositionalBatchLoader,
{
    type Key = L::Key;
    type Value = L::Value;
    type Error = L::Error;

    async fn load_batch(
        &self,
        keys: &[Self::Key],
    ) -> Result<HashMap<Self::Key, Self::Value>, Self::Error> {
        let values = self.0.load_batch_positional(keys).await?;
        let mut map = HashMap::with_capacity(values.len().min(keys.len()));
        for (key, value) in keys.iter().zip(values) {
            if let Some(v) = value {
                map.entry(key.clone()).or_insert(v);
            }
        }
        Ok(map)
    }

    fn default_config(&self) -> LoaderConfig {
        self.0.default_config()
    }

    #[doc(hidden)]
    async fn load_batch_output(
        &self,
        keys: &[Self::Key],
    ) -> Result<BatchOutput<Self::Key, Self::Value, Self::Error>, Self::Error> {
        self.0
            .load_batch_positional(keys)
            .await
            .map(BatchOutput::Positional)
    }
}

/// Variant of [`BatchLoader`] whose batch call can succeed or fail independently
/// for each key (analogous to `DataLoader<K, Try<V>>`).
///
/// - Key absent from the returned map -> resolves to `Ok(None)`.
/// - Key mapped to `Ok(v)` -> resolves to `Ok(Some(v))`.
/// - Key mapped to `Err(e)` -> resolves to `Err(e)` (and respects
///   [`LoaderConfig::cache_errors`] individually without affecting sibling keys).
/// - Outer `Err(e)` -> fails every key in the batch with `Err(e)`.
///
/// Use [`DataLoader::from_try`] or [`DataLoader::from_try_with_config`] to
/// construct a [`DataLoader`] backed by a `TryBatchLoader`.
pub trait TryBatchLoader: Send + Sync {
    /// Key type used to identify items in a batch.
    type Key: Eq + Hash + Clone + Send + Sync + 'static;
    /// Value type returned for each successful key.
    type Value: Clone + Send + Sync + 'static;
    /// Error type returned for a per-key or whole-batch failure.
    type Error: Clone + Send + Sync + 'static;

    /// Load per-key fallible values for `keys` in a single batch call.
    #[allow(clippy::type_complexity)]
    fn load_batch_try(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<
        Output = Result<HashMap<Self::Key, Result<Self::Value, Self::Error>>, Self::Error>,
    > + Send;

    /// Default [`LoaderConfig`] used by [`DataLoader::from_try`].
    ///
    /// Defaults to [`LoaderConfig::new()`]. Callers passing an explicit config
    /// to [`DataLoader::from_try_with_config`] always override this value.
    fn default_config(&self) -> LoaderConfig {
        LoaderConfig::new()
    }
}

/// Adapter wrapping a [`TryBatchLoader`] so it can be stored in a [`DataLoader`]
/// and registered in a [`LoaderRegistry`](crate::LoaderRegistry).
///
/// Prefer constructing a try loader via [`DataLoader::from_try`] or
/// [`DataLoader::from_try_with_config`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TryLoader<L>(pub L);

impl<L> TryLoader<L> {
    /// Wrap a [`TryBatchLoader`].
    #[inline]
    pub const fn new(loader: L) -> Self {
        Self(loader)
    }

    /// Borrow the underlying [`TryBatchLoader`].
    #[inline]
    pub const fn inner(&self) -> &L {
        &self.0
    }

    /// Unwrap and return the underlying [`TryBatchLoader`].
    #[inline]
    pub fn into_inner(self) -> L {
        self.0
    }
}

impl<L> BatchLoader for TryLoader<L>
where
    L: TryBatchLoader,
{
    type Key = L::Key;
    type Value = L::Value;
    type Error = L::Error;

    async fn load_batch(
        &self,
        keys: &[Self::Key],
    ) -> Result<HashMap<Self::Key, Self::Value>, Self::Error> {
        let mut try_map = self.0.load_batch_try(keys).await?;
        let mut map = HashMap::with_capacity(try_map.len().min(keys.len()));
        for key in keys {
            if let Some(res) = try_map.remove(key) {
                map.insert(key.clone(), res?);
            }
        }
        Ok(map)
    }

    fn default_config(&self) -> LoaderConfig {
        self.0.default_config()
    }

    #[doc(hidden)]
    async fn load_batch_output(
        &self,
        keys: &[Self::Key],
    ) -> Result<BatchOutput<Self::Key, Self::Value, Self::Error>, Self::Error> {
        self.0.load_batch_try(keys).await.map(BatchOutput::TryMap)
    }
}

/// Positional variant of [`TryBatchLoader`] for backends that return per-key
/// fallible results aligned 1:1 with the input `keys` slice, avoiding
/// intermediate `HashMap` allocation and key re-hashing.
///
/// - Element `None` -> resolves to `Ok(None)`.
/// - Element `Some(Ok(v))` -> resolves to `Ok(Some(v))`.
/// - Element `Some(Err(e))` -> resolves to `Err(e)` (and respects
///   [`LoaderConfig::cache_errors`] individually without affecting sibling keys).
/// - Outer `Err(e)` -> fails every key in the batch with `Err(e)`.
/// - If the returned `Vec` is shorter than `keys`, trailing keys resolve to
///   `Ok(None)`; if longer, extra elements are ignored.
///
/// Use [`DataLoader::from_try_positional`] or
/// [`DataLoader::from_try_positional_with_config`] to construct a [`DataLoader`]
/// backed by a `TryPositionalBatchLoader`.
pub trait TryPositionalBatchLoader: Send + Sync {
    /// Key type used to identify items in a batch.
    type Key: Eq + Hash + Clone + Send + Sync + 'static;
    /// Value type returned for each successful key.
    type Value: Clone + Send + Sync + 'static;
    /// Error type returned for a per-key or whole-batch failure.
    type Error: Clone + Send + Sync + 'static;

    /// Load per-key fallible values positionally for `keys`.
    #[allow(clippy::type_complexity)]
    fn load_batch_try_positional(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<Output = Result<Vec<Option<Result<Self::Value, Self::Error>>>, Self::Error>> + Send;

    /// Default [`LoaderConfig`] used by [`DataLoader::from_try_positional`].
    ///
    /// Defaults to [`LoaderConfig::new()`]. Callers passing an explicit config
    /// to [`DataLoader::from_try_positional_with_config`] always override this
    /// value.
    fn default_config(&self) -> LoaderConfig {
        LoaderConfig::new()
    }
}

/// Adapter wrapping a [`TryPositionalBatchLoader`] so it can be stored in a
/// [`DataLoader`] and registered in a [`LoaderRegistry`](crate::LoaderRegistry).
///
/// Prefer constructing a try positional loader via
/// [`DataLoader::from_try_positional`] or
/// [`DataLoader::from_try_positional_with_config`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TryPositional<L>(pub L);

impl<L> TryPositional<L> {
    /// Wrap a [`TryPositionalBatchLoader`].
    #[inline]
    pub const fn new(loader: L) -> Self {
        Self(loader)
    }

    /// Borrow the underlying [`TryPositionalBatchLoader`].
    #[inline]
    pub const fn inner(&self) -> &L {
        &self.0
    }

    /// Unwrap and return the underlying [`TryPositionalBatchLoader`].
    #[inline]
    pub fn into_inner(self) -> L {
        self.0
    }
}

impl<L> BatchLoader for TryPositional<L>
where
    L: TryPositionalBatchLoader,
{
    type Key = L::Key;
    type Value = L::Value;
    type Error = L::Error;

    async fn load_batch(
        &self,
        keys: &[Self::Key],
    ) -> Result<HashMap<Self::Key, Self::Value>, Self::Error> {
        let values = self.0.load_batch_try_positional(keys).await?;
        let mut map = HashMap::with_capacity(values.len().min(keys.len()));
        for (key, value) in keys.iter().zip(values) {
            if let Some(res) = value {
                let v = res?;
                map.entry(key.clone()).or_insert(v);
            }
        }
        Ok(map)
    }

    fn default_config(&self) -> LoaderConfig {
        self.0.default_config()
    }

    #[doc(hidden)]
    async fn load_batch_output(
        &self,
        keys: &[Self::Key],
    ) -> Result<BatchOutput<Self::Key, Self::Value, Self::Error>, Self::Error> {
        self.0
            .load_batch_try_positional(keys)
            .await
            .map(BatchOutput::TryPositional)
    }
}

/// Configuration options for a [`DataLoader`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoaderConfig {
    /// Enable per-request memoization across dispatches (default: `true`).
    pub caching: bool,
    /// Deduplicate identical keys within the same pending batch even when
    /// `caching` is disabled (default: `true`).
    pub deduplicate: bool,
    /// Optional upper bound on the number of keys passed to a single
    /// [`BatchLoader::load_batch`] call. When exceeded, batches are split into chunks
    /// executed concurrently during [`DataLoader::dispatch`]. `None` means unlimited.
    pub max_batch_size: Option<usize>,
    /// Whether batch errors should be cached when `caching` is enabled (default: `false`).
    pub cache_errors: bool,
}

impl Default for LoaderConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl LoaderConfig {
    /// Create a default configuration: caching enabled, deduplication enabled,
    /// unlimited batch size, and error caching disabled.
    pub const fn new() -> Self {
        Self {
            caching: true,
            deduplicate: true,
            max_batch_size: None,
            cache_errors: false,
        }
    }

    /// Enable or disable per-request caching.
    pub const fn caching(mut self, enabled: bool) -> Self {
        self.caching = enabled;
        self
    }

    /// Enable or disable within-batch deduplication (applies when caching is disabled;
    /// when caching is enabled, duplicate keys always share the cached entry).
    pub const fn deduplication(mut self, enabled: bool) -> Self {
        self.deduplicate = enabled;
        self
    }

    /// Set the maximum number of keys per [`BatchLoader::load_batch`] invocation.
    ///
    /// A value of `0` is clamped to `1`.
    pub const fn max_batch_size(mut self, max_batch_size: usize) -> Self {
        let clamped = if max_batch_size == 0 {
            1
        } else {
            max_batch_size
        };
        self.max_batch_size = Some(clamped);
        self
    }

    /// Configure whether batch errors are cached (only applies when `caching` is `true`).
    pub const fn cache_errors(mut self, enabled: bool) -> Self {
        self.cache_errors = enabled;
        self
    }

    #[inline]
    fn chunk_layout(&self) -> ChunkLayout {
        ChunkLayout::from_max_batch_size(self.max_batch_size)
    }
}

#[inline]
fn next_slot_idx(len: usize) -> u32 {
    #[cold]
    #[inline(never)]
    fn batch_overflow() -> ! {
        panic!("artemis-dataloader: batch size exceeds u32::MAX")
    }
    u32::try_from(len).unwrap_or_else(|_| batch_overflow())
}

/// Compact 8-byte, `Copy`, drop-free cache entry stored in `LoaderState::cache`.
///
/// Primed entries live in a separate `LoaderState::primed` map (which stays
/// unallocated whenever `prime*` is unused), keeping `LoaderState::cache` entries
/// 8 bytes and drop-free regardless of `V`'s size or `Drop` impl.
#[derive(Clone, Copy)]
struct CacheEntry {
    batch_id: u32,
    slot_idx: u32,
}

impl CacheEntry {
    #[inline]
    const fn batch(batch_id: u32, slot_idx: u32) -> Self {
        Self { batch_id, slot_idx }
    }
}

struct PendingBatch<V, E> {
    id: u32,
    epoch: u64,
    batch: Arc<Batch<V, E>>,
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
enum BatchTable<V, E> {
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
    const fn new() -> Self {
        Self::Empty { base_id: 0 }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn get(&self, batch_id: u32) -> &Arc<Batch<V, E>> {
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
    fn push(&mut self, batch: Arc<Batch<V, E>>) -> u32 {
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
    fn pop_last(&mut self, expected_id: u32) {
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
    fn clear_keeping(&mut self, pending: Option<&mut PendingBatch<V, E>>, epoch: u64) {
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
enum KeyIndex<K> {
    Cached(FastHashMap<K, CacheEntry>),
    UncachedDedup(FastHashMap<K, u32>),
    Uncached,
}

impl<K> KeyIndex<K> {
    #[inline]
    fn cache(&self) -> Option<&FastHashMap<K, CacheEntry>> {
        match self {
            Self::Cached(map) => Some(map),
            Self::UncachedDedup(_) | Self::Uncached => None,
        }
    }

    #[inline]
    fn cache_mut(&mut self) -> Option<&mut FastHashMap<K, CacheEntry>> {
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
enum PendingQueue<K, V, E> {
    Empty,
    Open {
        batch: PendingBatch<V, E>,
        keys: Vec<K>,
        may_have_dups: bool,
    },
}

impl<K, V, E> PendingQueue<K, V, E> {
    #[inline]
    const fn phase(&self) -> PendingQueuePhase {
        match self {
            Self::Empty => PendingQueuePhase::Empty,
            Self::Open { .. } => PendingQueuePhase::Open,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Open { keys, .. } => keys.len(),
        }
    }

    #[inline]
    const fn may_have_dups(&self) -> bool {
        match self {
            Self::Empty => false,
            Self::Open { may_have_dups, .. } => *may_have_dups,
        }
    }

    #[inline]
    fn open_batch(&self) -> Option<&PendingBatch<V, E>> {
        match self {
            Self::Empty => None,
            Self::Open { batch, .. } => Some(batch),
        }
    }

    #[inline]
    fn open_batch_mut(&mut self) -> Option<&mut PendingBatch<V, E>> {
        match self {
            Self::Empty => None,
            Self::Open { batch, .. } => Some(batch),
        }
    }

    #[inline]
    fn reserve_if_open(&mut self, additional: usize) {
        if let Self::Open { keys, .. } = self {
            keys.reserve(additional);
        }
    }

    #[inline]
    fn mark_may_have_dups(&mut self) {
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
    fn push_cached(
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
    fn push_uncached(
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
    fn push_uncached_and_get_keys(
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
    fn drain(&mut self, has_pending: &AtomicBool) -> Option<(Vec<K>, PendingBatch<V, E>, bool)> {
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
    fn drop_for_loader(&mut self, has_pending: &AtomicBool) -> Option<PendingBatch<V, E>> {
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
struct PendingTx<'a, K: Eq + Hash, V, E> {
    state: &'a mut LoaderState<K, V, E>,
    has_pending: &'a AtomicBool,
    initial_len: usize,
    initial_may_have_dups: bool,
    committed: bool,
}

impl<'a, K: Eq + Hash, V, E> PendingTx<'a, K, V, E> {
    #[inline]
    fn begin(state: &'a mut LoaderState<K, V, E>, has_pending: &'a AtomicBool) -> Self {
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
    fn commit(mut self) {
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

struct LoaderState<K, V, E> {
    /// Mode-specific lookup table (`cache` when caching, `pending_index` when
    /// uncached+dedup, empty when uncached+non-dedup).
    index: KeyIndex<K>,
    /// Batches referenced by [`CacheEntry`] values in `index` (`Cached` mode).
    batches: BatchTable<V, E>,
    /// Entries inserted via `prime*` (disjoint from `index`). Stays unallocated
    /// whenever priming is not used, keeping `cache` entries 8 bytes and drop-free
    /// while preserving single-lookup inline reads for primed keys.
    primed: FastHashMap<K, Option<V>>,
    /// Explicit pending-queue state (`Empty` vs `Open { batch, keys, may_have_dups }`).
    pending: PendingQueue<K, V, E>,
    /// Monotonically incremented whenever a batch-backed `CacheEntry` is removed
    /// or overwritten. Written only by [`LoaderState::entry_evicted`] and `clear_all`.
    cache_mutation_epoch: u64,
}

impl<K, V, E> LoaderState<K, V, E> {
    fn new(config: &LoaderConfig) -> Self {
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

    /// Account for one key's entry leaving the cache. Every per-key eviction
    /// goes through here, so [`transition`] alone decides what happens to
    /// `cache_mutation_epoch` and `pending.may_have_dups`.
    #[inline]
    fn entry_evicted(&mut self, evicted: Option<CacheEntry>, was_primed: bool, eviction: Eviction) {
        let (_, effects) = transition(self.phase_of(evicted, was_primed), eviction);
        if effects.bump_epoch {
            self.cache_mutation_epoch = self.cache_mutation_epoch.wrapping_add(1);
        }
        if effects.mark_dups {
            self.pending.mark_may_have_dups();
        }
    }
}

struct LoaderInner<L: BatchLoader> {
    batch_loader: L,
    config: LoaderConfig,
    custom_name: Option<Cow<'static, str>>,
    observer: OnceLock<Box<ActiveObserver>>,
    has_pending: AtomicBool,
    state: Mutex<LoaderState<L::Key, L::Value, L::Error>>,
}

impl<L: BatchLoader> LoaderInner<L> {
    #[inline]
    fn active_observer(&self) -> Option<&ActiveObserver> {
        self.observer.get().map(Box::as_ref)
    }

    #[inline]
    fn effective_name(&self) -> Cow<'static, str> {
        self.custom_name
            .clone()
            .unwrap_or_else(|| Cow::Borrowed(type_name::<L>()))
    }
}

impl<L: BatchLoader> Drop for LoaderInner<L> {
    /// The last handle is gone, so a still-queued batch can never be
    /// dispatched: abort it so its waiters panic (as for a cancelled
    /// dispatch) instead of staying pending forever.
    fn drop(&mut self) {
        let state = self
            .state
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(pending) = state.pending.drop_for_loader(&self.has_pending) {
            let (_, effect) = batch_transition(BatchPhase::Queued, BatchEvent::LoaderDropped);
            if effect == BatchEffect::Abort {
                pending.batch.abort_unresolved();
            }
        }
    }
}

/// Per-request batching and caching loader wrapping a [`BatchLoader`].
///
/// Cloning a `DataLoader` is cheap (an `Arc` increment) and shares the same
/// pending queue and cache.
///
/// Dropping the last handle while keys are still queued aborts them: nothing
/// can dispatch them any more, so their futures are woken and panic when
/// polled, exactly as if their `dispatch()` had been cancelled.
pub struct DataLoader<L: BatchLoader> {
    inner: Arc<LoaderInner<L>>,
}

impl<L: BatchLoader> Clone for DataLoader<L> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<L> std::fmt::Debug for DataLoader<L>
where
    L: BatchLoader,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cache_len = state.index.cache().map_or(0, HashMap::len) + state.primed.len();
        f.debug_struct("DataLoader")
            .field("config", &self.inner.config)
            .field("cache_len", &cache_len)
            .field("pending_len", &state.pending.len())
            .field("observed", &self.inner.observer.get().is_some())
            .finish_non_exhaustive()
    }
}

impl<L> DataLoader<L>
where
    L: BatchLoader,
{
    /// Create a new `DataLoader` using `batch_loader.default_config()` (which
    /// defaults to [`LoaderConfig::new()`]).
    pub fn new(batch_loader: L) -> Self {
        let config = batch_loader.default_config();
        Self::with_config(batch_loader, config)
    }

    /// Create a new `DataLoader` with an explicit [`LoaderConfig`], overriding
    /// [`BatchLoader::default_config`].
    pub fn with_config(batch_loader: L, config: LoaderConfig) -> Self {
        let state = LoaderState::new(&config);
        Self {
            inner: Arc::new(LoaderInner {
                batch_loader,
                config,
                custom_name: None,
                observer: OnceLock::new(),
                has_pending: AtomicBool::new(false),
                state: Mutex::new(state),
            }),
        }
    }

    /// Return this loader's display name for observer events (defaults to
    /// `std::any::type_name::<L>()` unless overridden via [`Self::with_name`]
    /// or a registry/server registration name).
    pub fn loader_name(&self) -> &str {
        self.inner
            .custom_name
            .as_deref()
            .unwrap_or_else(|| type_name::<L>())
    }

    /// Override the loader name reported to [`LoaderObserver`] events.
    ///
    /// Intended to be called before cloning the handle; on a shared handle this
    /// is a no-op.
    pub fn with_name(mut self, name: impl Into<Cow<'static, str>>) -> Self {
        let name = name.into();
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            if let Some(active) = inner.observer.get_mut() {
                active.loader_name.clone_from(&name);
            }
            inner.custom_name = Some(name);
        }
        self
    }

    /// Set a fallback loader name reported to [`LoaderObserver`] events only if
    /// no explicit name has already been configured via [`Self::with_name`].
    ///
    /// Intended to be called before cloning the handle; on a shared handle this
    /// is a no-op.
    pub fn with_default_name(mut self, name: impl Into<Cow<'static, str>>) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner)
            && inner.custom_name.is_none()
        {
            let name = name.into();
            if let Some(active) = inner.observer.get_mut() {
                active.loader_name.clone_from(&name);
            }
            inner.custom_name = Some(name);
        }
        self
    }

    /// Poll `fut` to completion, automatically dispatching queued batches on
    /// this loader whenever `fut` yields `Pending` with pending keys.
    ///
    /// `fut` is always polled first so synchronous sibling loads (for example
    /// inside `join!` or `load_many`) coalesce into a single batch wave before
    /// dispatch begins. While a wave is in flight, `fut` and active waves are
    /// driven concurrently so multi-wave and re-entrant chains complete cleanly.
    ///
    /// Dropping the returned future mid-flight cancels any in-flight dispatch
    /// wave and cleans up uncached pending cache entries safely.
    pub async fn run_with_dispatch<F: Future>(&self, fut: F) -> F::Output {
        run_with_dispatch(self, fut).await
    }

    /// Inspect this loader's configuration.
    pub fn config(&self) -> &LoaderConfig {
        &self.inner.config
    }

    /// Access the underlying [`BatchLoader`].
    pub fn batch_loader(&self) -> &L {
        &self.inner.batch_loader
    }

    /// Enqueue `key` for loading (or return a cached result immediately).
    ///
    /// Enqueuing happens synchronously before the returned [`LoadFuture`] is polled,
    /// so callers may either collect futures and call [`DataLoader::dispatch`]
    /// directly or await them under an executor that drives dispatch between waves.
    #[inline]
    pub fn load(&self, key: L::Key) -> LoadFuture<L::Value, L::Error> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.enqueue_locked(&mut state, key)
    }

    /// Enqueue multiple keys under a single lock acquisition, returning a future
    /// that resolves to a `HashMap<L::Key, L::Value>` of found entries.
    pub fn load_many<I>(&self, keys: I) -> LoadManyFuture<L::Key, L::Value, L::Error>
    where
        I: IntoIterator<Item = L::Key>,
    {
        let iter = keys.into_iter();
        let (lower, _) = iter.size_hint();

        let mut state_guard = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tx = PendingTx::begin(&mut state_guard, &self.inner.has_pending);
        let state = &mut *tx.state;

        let chunk_layout = self.inner.config.chunk_layout();
        let many_state = match &mut state.index {
            KeyIndex::Cached(cache) => {
                if cache.is_empty() && state.primed.is_empty() {
                    load_many_cached_cold(
                        cache,
                        &mut state.pending,
                        &mut state.batches,
                        state.cache_mutation_epoch,
                        chunk_layout,
                        tx.has_pending,
                        iter,
                        lower,
                    )
                } else {
                    load_many_cached_warm(
                        cache,
                        &state.primed,
                        &mut state.pending,
                        &mut state.batches,
                        state.cache_mutation_epoch,
                        chunk_layout,
                        tx.has_pending,
                        iter,
                        lower,
                    )
                }
            }
            KeyIndex::UncachedDedup(pending_index) => load_many_uncached_dedup(
                pending_index,
                &mut state.pending,
                chunk_layout,
                tx.has_pending,
                iter,
                lower,
            ),
            KeyIndex::Uncached => load_many_uncached_no_dedup(
                &mut state.pending,
                chunk_layout,
                tx.has_pending,
                iter,
                lower,
            ),
        };

        if !matches!(many_state, LoadManyState::Ready(Err(_))) {
            tx.commit();
        }

        LoadManyFuture::new(many_state)
    }

    /// Enqueue multiple keys under a single lock acquisition, returning a future
    /// that resolves to a `Vec<Option<Value>>` in the exact order of the input keys.
    pub fn load_many_ordered<I>(&self, keys: I) -> LoadManyOrderedFuture<L::Value, L::Error>
    where
        I: IntoIterator<Item = L::Key>,
    {
        let iter = keys.into_iter();
        let (lower, _) = iter.size_hint();

        let mut state_guard = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tx = PendingTx::begin(&mut state_guard, &self.inner.has_pending);
        let state = &mut *tx.state;

        let chunk_layout = self.inner.config.chunk_layout();
        let ordered_state = match &mut state.index {
            KeyIndex::Cached(cache) => {
                if cache.is_empty() && state.primed.is_empty() {
                    load_many_ordered_cached_cold(
                        cache,
                        &mut state.pending,
                        &mut state.batches,
                        state.cache_mutation_epoch,
                        chunk_layout,
                        tx.has_pending,
                        iter,
                        lower,
                    )
                } else {
                    load_many_ordered_cached_warm(
                        cache,
                        &state.primed,
                        &mut state.pending,
                        &mut state.batches,
                        state.cache_mutation_epoch,
                        chunk_layout,
                        tx.has_pending,
                        iter,
                        lower,
                    )
                }
            }
            KeyIndex::UncachedDedup(pending_index) => load_many_ordered_uncached_dedup(
                pending_index,
                &mut state.pending,
                chunk_layout,
                tx.has_pending,
                iter,
                lower,
            ),
            KeyIndex::Uncached => load_many_ordered_uncached_no_dedup(
                &mut state.pending,
                chunk_layout,
                tx.has_pending,
                iter,
                lower,
            ),
        };

        if !matches!(ordered_state, LoadManyOrderedState::Ready(Err(_))) {
            tx.commit();
        }

        LoadManyOrderedFuture::new(ordered_state)
    }

    #[inline]
    fn enqueue_locked(
        &self,
        state: &mut LoaderState<L::Key, L::Value, L::Error>,
        key: L::Key,
    ) -> LoadFuture<L::Value, L::Error> {
        match &mut state.index {
            KeyIndex::Cached(cache) => {
                if !state.primed.is_empty()
                    && let Some(val) = state.primed.get(&key)
                {
                    return LoadFuture::ready(Ok(val.clone()));
                }
                let initial_cap = if cache.capacity() == 0 {
                    reserve_initial_cached(cache);
                    32
                } else {
                    cache.len().clamp(4, 32)
                };
                match cache.entry(key) {
                    Entry::Occupied(occ) => {
                        let entry = *occ.get();
                        if let Some(pb) = state.pending.open_batch()
                            && pb.id == entry.batch_id
                        {
                            LoadFuture::pending(Arc::clone(&pb.batch), entry.slot_idx)
                        } else {
                            let batch = state.batches.get(entry.batch_id);
                            if let Some(res) = batch.try_read_fast(entry.slot_idx) {
                                LoadFuture::ready(res)
                            } else {
                                LoadFuture::pending(Arc::clone(batch), entry.slot_idx)
                            }
                        }
                    }
                    Entry::Vacant(vac) => {
                        let slot_idx = next_slot_idx(state.pending.len());
                        // Clone BEFORE opening the batch so a panicking `K::clone()`
                        // leaves `PendingQueue`, `BatchTable`, `cache`, and `has_pending`
                        // completely untouched.
                        let key_for_pending = vac.key().clone();
                        let (batch_id, batch_ref, pending_keys) = state.pending.push_cached(
                            key_for_pending,
                            &mut state.batches,
                            state.cache_mutation_epoch,
                            self.inner.config.chunk_layout(),
                            &self.inner.has_pending,
                            initial_cap,
                        );
                        let batch = Arc::clone(batch_ref);
                        vac.insert(CacheEntry::batch(batch_id, slot_idx));
                        let len = cache.len();
                        if len >= 28 && len == cache.capacity() {
                            grow_cached_4x(cache, pending_keys, len);
                        }
                        LoadFuture::pending(batch, slot_idx)
                    }
                }
            }
            KeyIndex::UncachedDedup(pending_index) => enqueue_uncached_dedup(
                pending_index,
                &mut state.pending,
                self.inner.config.chunk_layout(),
                &self.inner.has_pending,
                key,
            ),
            KeyIndex::Uncached => enqueue_uncached(
                &mut state.pending,
                self.inner.config.chunk_layout(),
                &self.inner.has_pending,
                key,
            ),
        }
    }

    /// Prime the cache with `Ok(Some(value))` for `key` if `key` is not already
    /// present in the cache.
    ///
    /// Returns `true` if the entry was inserted, or `false` if caching is disabled
    /// or `key` already exists in the cache.
    pub fn prime(&self, key: L::Key, value: L::Value) -> bool {
        if !self.inner.config.caching {
            return false;
        }
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state
            .index
            .cache()
            .is_some_and(|c| !c.is_empty() && c.contains_key(&key))
        {
            return false;
        }
        match state.primed.entry(key) {
            Entry::Occupied(_) => false,
            Entry::Vacant(vac) => {
                vac.insert(Some(value));
                true
            }
        }
    }

    /// Prime the cache with `Ok(None)` (known-absent key) if `key` is not already
    /// present in the cache.
    ///
    /// Returns `true` if the entry was inserted.
    pub fn prime_none(&self, key: L::Key) -> bool {
        if !self.inner.config.caching {
            return false;
        }
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state
            .index
            .cache()
            .is_some_and(|c| !c.is_empty() && c.contains_key(&key))
        {
            return false;
        }
        match state.primed.entry(key) {
            Entry::Occupied(_) => false,
            Entry::Vacant(vac) => {
                vac.insert(None);
                true
            }
        }
    }

    /// Prime the cache with `Ok(Some(value))` for `key`, overwriting any existing
    /// cached entry. No-op when caching is disabled.
    pub fn prime_overwrite(&self, key: L::Key, value: L::Value) {
        if !self.inner.config.caching {
            return;
        }
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let evicted = state
            .index
            .cache_mut()
            .and_then(|c| (!c.is_empty()).then(|| c.remove(&key)).flatten());
        let was_primed = state.primed.insert(key, Some(value)).is_some();
        state.entry_evicted(evicted, was_primed, Eviction::Overwrite);
    }

    /// Prime multiple `(key, value)` pairs under a single lock acquisition,
    /// inserting only keys that are not already present in the cache.
    pub fn prime_many<I>(&self, entries: I)
    where
        I: IntoIterator<Item = (L::Key, L::Value)>,
    {
        if !self.inner.config.caching {
            return;
        }
        let iter = entries.into_iter();
        let (lower, _) = iter.size_hint();
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = &mut *state;
        if lower > 0 {
            state.primed.reserve(lower);
        }
        let cache = state.index.cache().filter(|c| !c.is_empty());
        for (key, value) in iter {
            if let Some(c) = cache
                && c.contains_key(&key)
            {
                continue;
            }
            state.primed.entry(key).or_insert(Some(value));
        }
    }

    /// Remove a single key from the cache.
    pub fn clear(&self, key: &L::Key) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.primed.is_empty() && state.primed.remove(key).is_some() {
            state.entry_evicted(None, true, Eviction::Clear);
            return;
        }
        let evicted = state.index.cache_mut().and_then(|c| c.remove(key));
        state.entry_evicted(evicted, false, Eviction::Clear);
    }

    /// Remove all entries from the cache.
    pub fn clear_all(&self) {
        let mut state_guard = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = &mut *state_guard;
        state.pending.mark_may_have_dups();
        let had_cache = state.index.cache().is_some_and(|c| !c.is_empty());
        if had_cache || !state.primed.is_empty() {
            state.cache_mutation_epoch = state.cache_mutation_epoch.wrapping_add(1);
            if let Some(c) = state.index.cache_mut() {
                c.clear();
            }
            state.primed.clear();
        }
        let pending = if self.inner.config.caching {
            state.pending.open_batch_mut()
        } else {
            None
        };
        state
            .batches
            .clear_keeping(pending, state.cache_mutation_epoch);
    }

    /// Number of entries currently stored in the cache.
    pub fn cache_len(&self) -> usize {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.index.cache().map_or(0, HashMap::len) + state.primed.len()
    }

    /// Returns `true` if there are keys queued for the next [`DataLoader::dispatch`].
    #[inline]
    pub fn has_pending(&self) -> bool {
        self.inner.has_pending.load(Ordering::Acquire)
    }

    /// Number of keys currently queued for the next [`DataLoader::dispatch`].
    pub fn pending_len(&self) -> usize {
        if !self.inner.has_pending.load(Ordering::Acquire) {
            return 0;
        }
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.pending.len()
    }

    /// Dispatch all currently queued keys to the underlying [`BatchLoader`].
    ///
    /// Returns the number of queued keys dispatched (`0` if the queue was empty),
    /// including any re-entrant loads against this same `DataLoader` awaited
    /// inside [`BatchLoader::load_batch`].
    ///
    /// If [`LoaderConfig::max_batch_size`] is exceeded, the queued keys are split
    /// into chunks of at most `max_batch_size` and executed concurrently.
    ///
    /// Re-entrant dependencies must be acyclic: awaiting a key that is already
    /// in flight inside the same `load_batch` invocation (or forming a cycle
    /// between keys) will deadlock.
    pub async fn dispatch(&self) -> usize {
        if !self.inner.has_pending.load(Ordering::Acquire) {
            return 0;
        }
        let first_fut = std::pin::pin!(self.dispatch_once());
        let mut waves = LoaderWaves::Primary {
            primary: first_fut,
            total: 0,
        };

        std::future::poll_fn(|cx| {
            let mut active = std::mem::replace(&mut waves, LoaderWaves::Done);
            if matches!(active, LoaderWaves::Done) {
                panic!("DataLoader::dispatch polled after completion");
            }
            let (mut phase, mut action) =
                wave_transition(WavePhase::Polling, WaveEvent::PollEntered)
                    .expect("valid PollEntered");
            loop {
                match action {
                    WaveAction::PollPass => match active.poll_pass(cx) {
                        WavePass::AllDone(total) => {
                            let (next, act) = wave_transition(phase, WaveEvent::PassAllDone)
                                .expect("valid PassAllDone");
                            debug_assert_eq!(
                                (next, act),
                                (WavePhase::Done, WaveAction::ReturnReady)
                            );
                            return Poll::Ready(total);
                        }
                        WavePass::Progressed => {
                            (phase, action) = wave_transition(phase, WaveEvent::PassProgressed)
                                .expect("valid PassProgressed");
                        }
                        WavePass::PendingAfterEmptyWave => {
                            (phase, action) = wave_transition(phase, WaveEvent::PassEmptyOnly)
                                .expect("valid PassEmptyOnly");
                        }
                        WavePass::PendingQuiet => {
                            (phase, action) = wave_transition(phase, WaveEvent::PassQuiet)
                                .expect("valid PassQuiet");
                        }
                    },
                    WaveAction::CheckPending => {
                        let event = if self.inner.has_pending.load(Ordering::Acquire) {
                            WaveEvent::PendingKeys
                        } else {
                            WaveEvent::NoPendingKeys
                        };
                        (phase, action) =
                            wave_transition(phase, event).expect("valid CheckPending transition");
                    }
                    WaveAction::SpawnChained => {
                        active.push_nested(self.dispatch_once_boxed());
                        action = WaveAction::PollPass;
                    }
                    WaveAction::YieldAndWake => {
                        waves = active;
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    WaveAction::ReturnPending => {
                        waves = active;
                        return Poll::Pending;
                    }
                    WaveAction::ReturnReady => {
                        unreachable!("ReturnReady handled directly on WavePass::AllDone")
                    }
                }
            }
        })
        .await
    }

    fn dispatch_once_boxed(&self) -> DispatchFuture<'_> {
        Box::pin(self.dispatch_once())
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    async fn dispatch_once(&self) -> usize {
        if !self.inner.has_pending.load(Ordering::Acquire) {
            return 0;
        }
        let (keys, batch_id, batch_epoch, batch, may_have_dups, pending_index) = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some((
                keys,
                PendingBatch {
                    id: batch_id,
                    epoch: batch_epoch,
                    batch,
                },
                may_have_dups,
            )) = state.pending.drain(&self.inner.has_pending)
            else {
                return 0;
            };
            let pending_index = match &mut state.index {
                KeyIndex::UncachedDedup(map) if !map.is_empty() => {
                    let hasher = *map.hasher();
                    Some(std::mem::replace(map, HashMap::with_hasher(hasher)))
                }
                KeyIndex::UncachedDedup(_) | KeyIndex::Cached(_) | KeyIndex::Uncached => None,
            };
            (
                keys,
                batch_id,
                batch_epoch,
                batch,
                may_have_dups,
                pending_index,
            )
        };

        let dispatched = keys.len();
        let active_observer = self.inner.active_observer();
        let mut guard = DispatchGuard {
            inner: &self.inner,
            keys: &keys,
            batch_id,
            batch: &batch,
            phase: batch_transition(BatchPhase::Queued, BatchEvent::Dispatch).0,
        };

        // Single source of truth: read chunk size directly from `Batch`'s
        // `ChunkLayout`, which was also used to compute `chunk_idx` at park time.
        match batch.chunk_size() {
            Some(chunk_size) if keys.len() > chunk_size => {
                // Box the chunked dispatch future so the non-chunked `dispatch()`
                // state machine stays compact.
                Box::pin(dispatch_chunked(
                    &self.inner,
                    &keys,
                    batch_id,
                    batch_epoch,
                    &batch,
                    pending_index.as_ref(),
                    chunk_size,
                    may_have_dups,
                ))
                .await;
                guard.phase = batch_transition(guard.phase, BatchEvent::Settle).0;
            }
            Some(_) | None => {
                let started = active_observer.map(|obs| {
                    fire_batch_start(obs, 0, 1, keys.len());
                    (obs, Instant::now())
                });
                let result = self.inner.batch_loader.load_batch_output(&keys).await;
                let counts = resolve_single_batch(
                    &self.inner,
                    &keys,
                    batch_id,
                    batch_epoch,
                    &batch,
                    pending_index.as_ref(),
                    result,
                    may_have_dups,
                    started.is_some(),
                );
                // Settle before invoking `on_batch_end` so a panicking observer
                // never triggers `DispatchGuard::drop` to abort a published batch.
                guard.phase = batch_transition(guard.phase, BatchEvent::Settle).0;
                if let Some((obs, started_at)) = started {
                    fire_batch_end(obs, 0, 1, keys.len(), started_at.elapsed(), counts);
                }
            }
        }

        dispatched
    }
}

impl<L> DataLoader<L>
where
    L: BatchLoader + 'static,
{
    /// Create a new `DataLoader` with an explicit [`LoaderConfig`] and an
    /// attached [`LoaderObserver`].
    pub fn with_config_and_observer(
        batch_loader: L,
        config: LoaderConfig,
        observer: impl LoaderObserver,
    ) -> Self {
        let state = LoaderState::new(&config);
        let observer = OnceLock::from(Box::new(ActiveObserver {
            observer: SharedObserver::new(observer.into_shared()),
            loader_name: Cow::Borrowed(type_name::<L>()),
            loader_type_id: TypeId::of::<L>(),
        }));
        Self {
            inner: Arc::new(LoaderInner {
                batch_loader,
                config,
                custom_name: None,
                observer,
                has_pending: AtomicBool::new(false),
                state: Mutex::new(state),
            }),
        }
    }

    /// Attach a [`LoaderObserver`], replacing any previously attached observer.
    ///
    /// Intended to be called before cloning the handle; on a shared handle this
    /// only succeeds if no observer has been attached yet.
    pub fn with_observer(mut self, observer: impl LoaderObserver) -> Self {
        let shared = observer.into_shared();
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            let active = Box::new(ActiveObserver {
                observer: SharedObserver::new(shared),
                loader_name: inner.effective_name(),
                loader_type_id: TypeId::of::<L>(),
            });
            match inner.observer.get_mut() {
                Some(existing) => *existing = active,
                None => {
                    let _ = inner.observer.set(active);
                }
            }
        } else if self.inner.observer.get().is_none() {
            let _ = self.inner.observer.set(Box::new(ActiveObserver {
                observer: SharedObserver::new(shared),
                loader_name: self.inner.effective_name(),
                loader_type_id: TypeId::of::<L>(),
            }));
        }
        self
    }

    /// Attach an additional [`LoaderObserver`] without replacing an existing
    /// observer, deduplicating if both point to the exact same allocation via
    /// [`Arc::ptr_eq`].
    ///
    /// Intended to be called before cloning the handle; on a shared handle this
    /// only succeeds if no observer has been attached yet.
    pub fn add_observer(mut self, observer: impl LoaderObserver) -> Self {
        self.attach_observer_in_place(observer.into_shared(), None);
        self
    }

    pub(crate) fn attach_observer_in_place(
        &mut self,
        shared: Arc<dyn LoaderObserver>,
        fallback_name: Option<&str>,
    ) {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            if let Some(name) = fallback_name
                && inner.custom_name.is_none()
            {
                let name: Cow<'static, str> = Cow::Owned(name.to_owned());
                if let Some(active) = inner.observer.get_mut() {
                    active.loader_name.clone_from(&name);
                }
                inner.custom_name = Some(name);
            }
            if let Some(active) = inner.observer.get_mut() {
                if !active.observer.ptr_eq(&shared) {
                    let combined = combine_observers(active.observer.clone_arc(), shared);
                    active.observer = SharedObserver::new(combined);
                }
            } else {
                let _ = inner.observer.set(Box::new(ActiveObserver {
                    observer: SharedObserver::new(shared),
                    loader_name: inner.effective_name(),
                    loader_type_id: TypeId::of::<L>(),
                }));
            }
        } else if self.inner.observer.get().is_none() {
            let loader_name = self.inner.custom_name.clone().unwrap_or_else(|| {
                fallback_name.map_or_else(
                    || Cow::Borrowed(type_name::<L>()),
                    |name| Cow::Owned(name.to_owned()),
                )
            });
            let _ = self.inner.observer.set(Box::new(ActiveObserver {
                observer: SharedObserver::new(shared),
                loader_name,
                loader_type_id: TypeId::of::<L>(),
            }));
        }
    }
}

impl<L> DataLoader<Positional<L>>
where
    L: PositionalBatchLoader,
{
    /// Create a new `DataLoader` from a [`PositionalBatchLoader`] using
    /// `batch_loader.default_config()` (which defaults to [`LoaderConfig::new()`]).
    ///
    /// Unlike [`DataLoader::new`], batches are settled directly from the
    /// positional `Vec<Option<Value>>` returned by
    /// [`PositionalBatchLoader::load_batch_positional`] without allocating an
    /// intermediate `HashMap` or re-hashing keys.
    pub fn from_positional(batch_loader: L) -> Self {
        let config = batch_loader.default_config();
        Self::from_positional_with_config(batch_loader, config)
    }

    /// Create a new `DataLoader` from a [`PositionalBatchLoader`] with an
    /// explicit [`LoaderConfig`], overriding
    /// [`PositionalBatchLoader::default_config`].
    pub fn from_positional_with_config(batch_loader: L, config: LoaderConfig) -> Self {
        Self::with_config(Positional(batch_loader), config)
    }
}

impl<L> DataLoader<TryLoader<L>>
where
    L: TryBatchLoader,
{
    /// Create a new `DataLoader` from a [`TryBatchLoader`] using
    /// `batch_loader.default_config()` (which defaults to [`LoaderConfig::new()`]).
    ///
    /// Per-key `Err(e)` entries settle only their corresponding futures and
    /// respect [`LoaderConfig::cache_errors`] independently without failing
    /// sibling keys in the same batch.
    pub fn from_try(batch_loader: L) -> Self {
        let config = batch_loader.default_config();
        Self::from_try_with_config(batch_loader, config)
    }

    /// Create a new `DataLoader` from a [`TryBatchLoader`] with an explicit
    /// [`LoaderConfig`], overriding [`TryBatchLoader::default_config`].
    pub fn from_try_with_config(batch_loader: L, config: LoaderConfig) -> Self {
        Self::with_config(TryLoader(batch_loader), config)
    }
}

impl<L> DataLoader<TryPositional<L>>
where
    L: TryPositionalBatchLoader,
{
    /// Create a new `DataLoader` from a [`TryPositionalBatchLoader`] using
    /// `batch_loader.default_config()` (which defaults to [`LoaderConfig::new()`]).
    ///
    /// Per-key `Some(Err(e))` entries settle only their corresponding futures
    /// and respect [`LoaderConfig::cache_errors`] independently without
    /// allocating an intermediate `HashMap` or re-hashing keys.
    pub fn from_try_positional(batch_loader: L) -> Self {
        let config = batch_loader.default_config();
        Self::from_try_positional_with_config(batch_loader, config)
    }

    /// Create a new `DataLoader` from a [`TryPositionalBatchLoader`] with an
    /// explicit [`LoaderConfig`], overriding
    /// [`TryPositionalBatchLoader::default_config`].
    pub fn from_try_positional_with_config(batch_loader: L, config: LoaderConfig) -> Self {
        Self::with_config(TryPositional(batch_loader), config)
    }
}

impl<L> WaveSource for DataLoader<L>
where
    L: BatchLoader,
{
    fn has_pending(&self) -> bool {
        DataLoader::has_pending(self)
    }

    fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
        self.has_pending()
            .then(|| ActiveDispatches::single(self.dispatch_once_boxed()))
    }

    fn spawn_pending_into<'a>(&'a self, active: &mut ActiveDispatches<'a>) -> bool {
        if self.has_pending() {
            active.push(self.dispatch_once_boxed(), 1);
            true
        } else {
            false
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
        reserve_initial_uncached_dedup(pending_index);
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
                grow_uncached_dedup_4x(pending_index, pending_keys, len);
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

#[cold]
#[inline(never)]
fn reserve_initial_cached<K: Eq + Hash>(cache: &mut FastHashMap<K, CacheEntry>) {
    // 32 buckets (cap 28) is 544 bytes with 8-byte CacheEntry — avoids an immediate
    // 16 -> 32 rehash for batches larger than 14 keys. `PendingQueue::push_cached`
    // opens `keys` with capacity 32 so neither structure grows before key #29.
    cache.reserve(28);
}

#[cold]
#[inline(never)]
fn grow_cached_4x<K: Eq + Hash>(
    cache: &mut FastHashMap<K, CacheEntry>,
    pending_keys: &mut Vec<K>,
    len: usize,
) {
    if len <= 1_792 {
        // Jump 4x across medium batch sizes (32 -> 128 -> 512 -> 2048 -> 8192)
        // to cut rehashing work by ~65% without over-allocating small batches.
        cache.reserve(len * 3);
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

#[cold]
#[inline(never)]
fn reserve_initial_uncached_dedup<K: Eq + Hash>(pending_index: &mut FastHashMap<K, u32>) {
    pending_index.reserve(28);
}

#[cold]
#[inline(never)]
fn grow_uncached_dedup_4x<K: Eq + Hash>(
    pending_index: &mut FastHashMap<K, u32>,
    pending_keys: &mut Vec<K>,
    len: usize,
) {
    if len <= 1_792 {
        pending_index.reserve(len * 3);
        let pending_len = pending_keys.len();
        if (28..=112).contains(&pending_len) {
            let target = if pending_len < 112 { 128 } else { 512 };
            if pending_keys.capacity() < target {
                pending_keys.reserve(target - pending_len);
            }
        }
    }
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

#[inline]
#[allow(clippy::too_many_arguments)]
fn load_many_cached_cold<K, V, E, I>(
    cache: &mut FastHashMap<K, CacheEntry>,
    pending: &mut PendingQueue<K, V, E>,
    batches: &mut BatchTable<V, E>,
    cache_mutation_epoch: u64,
    chunk_layout: ChunkLayout,
    has_pending: &AtomicBool,
    mut iter: I,
    lower: usize,
) -> LoadManyState<K, V, E>
where
    K: Eq + Hash + Clone,
    I: Iterator<Item = K>,
{
    let Some(first_key) = iter.next() else {
        return LoadManyState::Ready(Ok(HashMap::new()));
    };
    let start_slot = next_slot_idx(pending.len());
    let mut keys_vec = Vec::with_capacity(lower.min(64));
    let init_cap = lower.min(28);
    if init_cap > 0 {
        cache.reserve(init_cap);
        pending.reserve_if_open(init_cap);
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
            let (batch_id, batch_ref, _) = pending.push_cached(
                key_for_pending,
                batches,
                cache_mutation_epoch,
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
    } = pending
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
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn load_many_cached_warm<K, V, E, I>(
    cache: &mut FastHashMap<K, CacheEntry>,
    primed: &FastHashMap<K, Option<V>>,
    pending: &mut PendingQueue<K, V, E>,
    batches: &mut BatchTable<V, E>,
    cache_mutation_epoch: u64,
    chunk_layout: ChunkLayout,
    has_pending: &AtomicBool,
    mut iter: I,
    lower: usize,
) -> LoadManyState<K, V, E>
where
    K: Eq + Hash + Clone,
    V: Clone,
    E: Clone,
    I: Iterator<Item = K>,
{
    let call_start_slot = next_slot_idx(pending.len());
    let mut results = HashMap::new();
    let mut pending_acc = LoadManyAcc::Empty;
    let mut results_reserved = false;
    let mut had_miss = false;
    let mut seen = 0usize;
    let has_primed = !primed.is_empty();

    // Phase 1: before the first cache miss, look up by reference so cache-hit
    // batches never clone `K` or reserve `cache`/`pending`.
    if has_primed && cache.is_empty() {
        // Fast path when only primed entries exist (no batches yet): single inline
        // lookup in `primed` with no batch-table branching. Breaks into Phase 2 on
        // the first miss.
        for key in iter.by_ref() {
            seen += 1;
            if let Some(opt) = primed.get(&key) {
                if let Some(val) = opt {
                    if !results_reserved && lower > 0 {
                        results.reserve(lower);
                        results_reserved = true;
                    }
                    results.insert(key, val.clone());
                }
                continue;
            }
            let remaining = lower.saturating_sub(seen - 1);
            let cap_hint = if remaining > 1 {
                pending.reserve_if_open(remaining);
                cache.reserve(remaining);
                remaining
            } else {
                0
            };
            match cache.entry(key) {
                Entry::Vacant(vac) => {
                    let slot_idx = next_slot_idx(pending.len());
                    // Clone both copies BEFORE opening/mutating `pending` so a
                    // panicking `K::clone()` cannot leave `pending` and `cache`
                    // out of sync.
                    let key_for_pending = vac.key().clone();
                    let key_for_acc = vac.key().clone();
                    let (batch_id, batch_ref, _) = pending.push_cached(
                        key_for_pending,
                        batches,
                        cache_mutation_epoch,
                        chunk_layout,
                        has_pending,
                        cap_hint,
                    );
                    vac.insert(CacheEntry::batch(batch_id, slot_idx));
                    pending_acc.push_batch_slot(
                        key_for_acc,
                        batch_ref,
                        slot_idx,
                        remaining,
                        results.is_empty(),
                    );
                    had_miss = true;
                    break;
                }
                Entry::Occupied(_) => unreachable!("cache started empty"),
            }
        }
    } else {
        let mut reserved_miss = false;
        for key in iter.by_ref() {
            seen += 1;
            if has_primed && let Some(opt) = primed.get(&key) {
                if let Some(val) = opt {
                    if !results_reserved && lower > 0 {
                        results.reserve(lower);
                        results_reserved = true;
                    }
                    results.insert(key, val.clone());
                }
                continue;
            }
            if let Some(&entry) = cache.get(&key) {
                if let Some(pb) = pending.open_batch()
                    && pb.id == entry.batch_id
                {
                    pending_acc.push_batch_slot(
                        key,
                        &pb.batch,
                        entry.slot_idx,
                        lower,
                        results.is_empty(),
                    );
                } else {
                    let batch = batches.get(entry.batch_id);
                    if let Some(res) = batch.try_read_fast(entry.slot_idx) {
                        match res {
                            Ok(Some(val)) => {
                                if !results_reserved && lower > 0 {
                                    results.reserve(lower);
                                    results_reserved = true;
                                }
                                results.insert(key, val);
                            }
                            Ok(None) => {}
                            Err(err) => {
                                return LoadManyState::Ready(Err(err));
                            }
                        }
                    } else {
                        pending_acc.push_batch_slot(
                            key,
                            batch,
                            entry.slot_idx,
                            lower,
                            results.is_empty(),
                        );
                    }
                }
                continue;
            }

            let remaining = lower.saturating_sub(seen - 1);
            let cap_hint = if !reserved_miss && remaining > 1 {
                reserved_miss = true;
                pending.reserve_if_open(remaining);
                cache.reserve(remaining);
                remaining
            } else {
                0
            };
            match cache.entry(key) {
                Entry::Vacant(vac) => {
                    let slot_idx = next_slot_idx(pending.len());
                    // Clone both copies BEFORE opening/mutating `pending` so a
                    // panicking `K::clone()` cannot leave `pending` and `cache`
                    // out of sync.
                    let key_for_pending = vac.key().clone();
                    let key_for_acc = vac.key().clone();
                    let (batch_id, batch_ref, _) = pending.push_cached(
                        key_for_pending,
                        batches,
                        cache_mutation_epoch,
                        chunk_layout,
                        has_pending,
                        cap_hint,
                    );
                    vac.insert(CacheEntry::batch(batch_id, slot_idx));
                    pending_acc.push_batch_slot(
                        key_for_acc,
                        batch_ref,
                        slot_idx,
                        remaining,
                        results.is_empty(),
                    );
                    had_miss = true;
                    break;
                }
                Entry::Occupied(occ) => {
                    // Only reachable if `K`'s `Hash`/`Eq` is inconsistent across calls.
                    let entry = *occ.get();
                    if let Some(pb) = pending.open_batch()
                        && pb.id == entry.batch_id
                    {
                        pending_acc.push_batch_slot(
                            occ.key().clone(),
                            &pb.batch,
                            entry.slot_idx,
                            remaining,
                            results.is_empty(),
                        );
                    } else {
                        let batch = batches.get(entry.batch_id);
                        if let Some(res) = batch.try_read_fast(entry.slot_idx) {
                            match res {
                                Ok(Some(val)) => {
                                    if !results_reserved && lower > 0 {
                                        results.reserve(lower);
                                        results_reserved = true;
                                    }
                                    results.insert(occ.key().clone(), val);
                                }
                                Ok(None) => {}
                                Err(err) => {
                                    return LoadManyState::Ready(Err(err));
                                }
                            }
                        } else {
                            pending_acc.push_batch_slot(
                                occ.key().clone(),
                                batch,
                                entry.slot_idx,
                                remaining,
                                results.is_empty(),
                            );
                        }
                    }
                }
            }
        }
    }

    // Phase 2: once a miss has opened `pending` and reserved `cache`, probe
    // `cache` once per key via `cache.entry(key)` and append misses directly to
    // `pending_keys`, skipping duplicate keys already queued in this call.
    if had_miss {
        let PendingQueue::Open {
            batch: open_batch,
            keys: pending_keys,
            ..
        } = pending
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
        for key in iter {
            if has_primed && let Some(opt) = primed.get(&key) {
                if let Some(val) = opt {
                    if !results_reserved && lower > 0 {
                        results.reserve(lower);
                        results_reserved = true;
                    }
                    results.insert(key, val.clone());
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
                    pending_acc.push_batch_slot(
                        key_for_acc,
                        &open_batch.batch,
                        slot_idx,
                        lower,
                        results.is_empty(),
                    );
                }
                Entry::Occupied(occ) => {
                    let entry = *occ.get();
                    if entry.batch_id == open_batch_id {
                        if entry.slot_idx >= call_start_slot {
                            // Already queued and recorded in `pending_acc` earlier in this call.
                            continue;
                        }
                        pending_acc.push_batch_slot(
                            occ.key().clone(),
                            &open_batch.batch,
                            entry.slot_idx,
                            lower,
                            results.is_empty(),
                        );
                    } else {
                        let batch = batches.get(entry.batch_id);
                        if let Some(res) = batch.try_read_fast(entry.slot_idx) {
                            match res {
                                Ok(Some(val)) => {
                                    if !results_reserved && lower > 0 {
                                        results.reserve(lower);
                                        results_reserved = true;
                                    }
                                    results.insert(occ.key().clone(), val);
                                }
                                Ok(None) => {}
                                Err(err) => {
                                    return LoadManyState::Ready(Err(err));
                                }
                            }
                        } else {
                            pending_acc.push_batch_slot(
                                occ.key().clone(),
                                batch,
                                entry.slot_idx,
                                lower,
                                results.is_empty(),
                            );
                        }
                    }
                }
            }
        }
    }

    pending_acc.into_state(results)
}

#[inline]
fn load_many_uncached_dedup_cold<K, V, E, I>(
    pending_index: &mut FastHashMap<K, u32>,
    pending: &mut PendingQueue<K, V, E>,
    chunk_layout: ChunkLayout,
    has_pending: &AtomicBool,
    mut iter: I,
    lower: usize,
) -> LoadManyState<K, V, E>
where
    K: Eq + Hash + Clone,
    I: Iterator<Item = K>,
{
    let start_slot = next_slot_idx(pending.len());
    let mut keys_vec = Vec::with_capacity(lower.min(64));
    let mut batch: Option<Arc<Batch<V, E>>> = None;
    let mut seen = 0usize;
    let mut unique = 0usize;
    for key in iter.by_ref() {
        seen += 1;
        if let Entry::Vacant(vac) = pending_index.entry(key) {
            unique += 1;
            let slot_idx = next_slot_idx(pending.len());
            // Clone BEFORE opening/pushing so a panicking `K::clone()`
            // leaves the queue unchanged.
            let key_for_keys_vec = vac.key().clone();
            let key_for_pending = vac.key().clone();
            let batch_ref =
                pending.push_uncached(key_for_pending, false, lower, chunk_layout, has_pending);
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
    } = pending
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
fn load_many_uncached_dedup<K, V, E, I>(
    pending_index: &mut FastHashMap<K, u32>,
    pending: &mut PendingQueue<K, V, E>,
    chunk_layout: ChunkLayout,
    has_pending: &AtomicBool,
    iter: I,
    lower: usize,
) -> LoadManyState<K, V, E>
where
    K: Eq + Hash + Clone,
    I: Iterator<Item = K>,
{
    if lower > 0 {
        pending.reserve_if_open(lower);
        pending_index.reserve(lower);
    }
    if pending_index.is_empty() {
        return load_many_uncached_dedup_cold(
            pending_index,
            pending,
            chunk_layout,
            has_pending,
            iter,
            lower,
        );
    }

    let PendingQueue::Open {
        batch: open_pending_batch,
        keys: pending_keys,
        ..
    } = pending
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
fn load_many_uncached_no_dedup<K, V, E, I>(
    pending: &mut PendingQueue<K, V, E>,
    chunk_layout: ChunkLayout,
    has_pending: &AtomicBool,
    mut iter: I,
    lower: usize,
) -> LoadManyState<K, V, E>
where
    K: Eq + Hash + Clone,
    I: Iterator<Item = K>,
{
    let Some(first) = iter.next() else {
        return LoadManyState::Ready(Ok(HashMap::new()));
    };
    let start_slot = next_slot_idx(pending.len());
    let mut keys_vec = Vec::with_capacity(lower);
    let first_for_pending = first.clone();
    let (batch_ref, pending_keys) = pending.push_uncached_and_get_keys(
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

    #[allow(clippy::too_many_lines)]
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
                    let count = *len as usize;
                    let base = *start_slot;
                    let mut entries = Vec::with_capacity((count + 1).max(hint));
                    for offset in 0..*len {
                        entries.push(OrderedEntry::Pending(LoadFuture::pending(
                            Arc::clone(&old_batch),
                            base + offset,
                        )));
                    }
                    entries.push(OrderedEntry::Pending(LoadFuture::pending(
                        Arc::clone(batch),
                        slot_idx,
                    )));
                    *self = Self::Multi { entries };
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
                    let mut multi = Vec::with_capacity(old_slots.len() + 1);
                    for idx in old_slots {
                        multi.push(OrderedEntry::Pending(LoadFuture::pending(
                            Arc::clone(&old_batch),
                            idx,
                        )));
                    }
                    multi.push(OrderedEntry::Pending(LoadFuture::pending(
                        Arc::clone(batch),
                        slot_idx,
                    )));
                    *self = Self::Multi { entries: multi };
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

#[inline]
#[allow(clippy::too_many_arguments)]
fn load_many_ordered_cached_cold<K, V, E, I>(
    cache: &mut FastHashMap<K, CacheEntry>,
    pending: &mut PendingQueue<K, V, E>,
    batches: &mut BatchTable<V, E>,
    cache_mutation_epoch: u64,
    chunk_layout: ChunkLayout,
    has_pending: &AtomicBool,
    mut iter: I,
    lower: usize,
) -> LoadManyOrderedState<V, E>
where
    K: Eq + Hash + Clone,
    I: Iterator<Item = K>,
{
    enum ColdSlots {
        Contiguous(u32),
        Slots(Vec<u32>),
    }

    let Some(first_key) = iter.next() else {
        return LoadManyOrderedState::Ready(Ok(Vec::new()));
    };
    let start_slot = next_slot_idx(pending.len());
    // Reserve directly for small/medium batches (<= 112 keys) to eliminate
    // throwaway rehashes/reallocs; for larger inputs reserve 28 and expand
    // adaptively once uniqueness is observed.
    let init = if lower <= 112 { lower } else { 28 };
    if init > 0 {
        cache.reserve(init);
        pending.reserve_if_open(init);
    }
    let mut seen = 1usize;
    let mut unique = 1usize;
    // `cache` started empty, so the very first key is guaranteed vacant.
    let key_for_pending = first_key.clone();
    let (first_batch_id, batch) = match cache.entry(first_key) {
        Entry::Vacant(vac) => {
            let (batch_id, batch_ref, _) = pending.push_cached(
                key_for_pending,
                batches,
                cache_mutation_epoch,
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
    } = pending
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
#[allow(clippy::too_many_arguments)]
fn load_many_ordered_cached_warm<K, V, E, I>(
    cache: &mut FastHashMap<K, CacheEntry>,
    primed: &FastHashMap<K, Option<V>>,
    pending: &mut PendingQueue<K, V, E>,
    batches: &mut BatchTable<V, E>,
    cache_mutation_epoch: u64,
    chunk_layout: ChunkLayout,
    has_pending: &AtomicBool,
    iter: I,
    lower: usize,
) -> LoadManyOrderedState<V, E>
where
    K: Eq + Hash + Clone,
    V: Clone,
    E: Clone,
    I: Iterator<Item = K>,
{
    let mut acc = OrderedAcc::Ready(Vec::new());
    let mut reserved_miss = false;
    let mut seen = 0usize;
    let has_primed = !primed.is_empty();
    for key in iter {
        seen += 1;
        if has_primed && let Some(val) = primed.get(&key) {
            acc.push_ready(val.clone(), lower);
            continue;
        }
        match cache.entry(key) {
            Entry::Occupied(occ) => {
                let entry = *occ.get();
                if let Some(pb) = pending.open_batch()
                    && pb.id == entry.batch_id
                {
                    acc.push_pending(&pb.batch, entry.slot_idx, lower);
                } else {
                    let batch = batches.get(entry.batch_id);
                    if let Some(res) = batch.try_read_fast(entry.slot_idx) {
                        match res {
                            Ok(val) => acc.push_ready(val, lower),
                            Err(err) => return LoadManyOrderedState::Ready(Err(err)),
                        }
                    } else {
                        acc.push_pending(batch, entry.slot_idx, lower);
                    }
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
                    pending.reserve_if_open(remaining);
                    cache.reserve(remaining);
                    match cache.entry(key) {
                        Entry::Vacant(vac) => (vac, remaining),
                        Entry::Occupied(occ) => {
                            let entry = *occ.get();
                            if let Some(pb) = pending.open_batch()
                                && pb.id == entry.batch_id
                            {
                                acc.push_pending(&pb.batch, entry.slot_idx, lower);
                            } else {
                                let batch = batches.get(entry.batch_id);
                                if let Some(res) = batch.try_read_fast(entry.slot_idx) {
                                    match res {
                                        Ok(val) => acc.push_ready(val, lower),
                                        Err(err) => {
                                            return LoadManyOrderedState::Ready(Err(err));
                                        }
                                    }
                                } else {
                                    acc.push_pending(batch, entry.slot_idx, lower);
                                }
                            }
                            continue;
                        }
                    }
                } else {
                    (vac, 0)
                };
                let slot_idx = next_slot_idx(pending.len());
                // Clone BEFORE opening/mutating `pending` so a panicking `K::clone()`
                // leaves the queue unchanged before `PendingTx` rolls back prior keys.
                let key_for_pending = vac.key().clone();
                let (batch_id, batch_ref, _) = pending.push_cached(
                    key_for_pending,
                    batches,
                    cache_mutation_epoch,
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
fn load_many_ordered_uncached_dedup<K, V, E, I>(
    pending_index: &mut FastHashMap<K, u32>,
    pending: &mut PendingQueue<K, V, E>,
    chunk_layout: ChunkLayout,
    has_pending: &AtomicBool,
    iter: I,
    lower: usize,
) -> LoadManyOrderedState<V, E>
where
    K: Eq + Hash + Clone,
    I: Iterator<Item = K>,
{
    if lower > 0 {
        pending.reserve_if_open(lower);
        pending_index.reserve(lower);
    }
    let mut acc = OrderedAcc::Ready(Vec::new());
    for key in iter {
        let (batch_ref, slot_idx) = match pending_index.entry(key) {
            Entry::Occupied(occ) => {
                let idx = *occ.get();
                let pb = pending
                    .open_batch()
                    .expect("pending batch must be open when pending_index is occupied");
                (&pb.batch, idx)
            }
            Entry::Vacant(vac) => {
                let idx = next_slot_idx(pending.len());
                let key_for_pending = vac.key().clone();
                let batch_ref =
                    pending.push_uncached(key_for_pending, false, lower, chunk_layout, has_pending);
                vac.insert(idx);
                (batch_ref, idx)
            }
        };
        acc.push_pending(batch_ref, slot_idx, lower);
    }
    acc.into_state()
}

#[inline]
fn load_many_ordered_uncached_no_dedup<K, V, E, I>(
    pending: &mut PendingQueue<K, V, E>,
    chunk_layout: ChunkLayout,
    has_pending: &AtomicBool,
    mut iter: I,
    lower: usize,
) -> LoadManyOrderedState<V, E>
where
    K: Eq + Hash + Clone,
    I: Iterator<Item = K>,
{
    let Some(first) = iter.next() else {
        return LoadManyOrderedState::Ready(Ok(Vec::new()));
    };
    let start_slot = next_slot_idx(pending.len());
    let (batch_ref, pending_keys) =
        pending.push_uncached_and_get_keys(first, true, lower, chunk_layout, has_pending);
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

fn extract_values<K, V>(keys: &[K], map: &mut HashMap<K, V>, may_have_dups: bool) -> Vec<Option<V>>
where
    K: Eq + Hash,
    V: Clone,
{
    let mut resolved_values = Vec::with_capacity(keys.len());
    if may_have_dups {
        for key in keys {
            resolved_values.push(map.get(key).cloned());
        }
    } else {
        for key in keys {
            resolved_values.push(map.remove(key));
        }
    }
    resolved_values
}

#[inline]
fn alloc_none_vec<V>(len: usize) -> Vec<Option<V>> {
    let mut resolved = Vec::with_capacity(len);
    resolved.resize_with(len, || None);
    resolved
}

/// Scatter `map` entries into `resolved` by looking up each key's slot in
/// `cache`, returning the drained iterator so the caller can drop `map`'s table
/// allocation outside `LoaderInner::state`'s lock.
///
/// Kept as a dedicated helper so `cache: &FastHashMap` and `resolved: &mut [_]`
/// carry distinct `noalias` parameters rather than sharing `UnsafeCell` provenance
/// from `MutexGuard`, allowing LLVM to hoist `cache`'s table pointer, mask, and
/// hasher state out of the inner loop.
#[inline(never)]
fn scatter_cache_entries<K, V>(
    cache: &FastHashMap<K, CacheEntry>,
    batch_id: u32,
    start_idx: usize,
    map: HashMap<K, V>,
    resolved: &mut [Option<V>],
) -> std::collections::hash_map::IntoIter<K, V>
where
    K: Eq + Hash,
{
    let mut iter = map.into_iter();
    if start_idx == 0 {
        for (key, value) in &mut iter {
            if let Some(&entry) = cache.get(&key)
                && entry.batch_id == batch_id
                && let Some(dst) = resolved.get_mut(entry.slot_idx as usize)
                && dst.is_none()
            {
                *dst = Some(value);
            }
        }
    } else {
        for (key, value) in &mut iter {
            if let Some(&entry) = cache.get(&key)
                && entry.batch_id == batch_id
                && let Some(rel) = (entry.slot_idx as usize).checked_sub(start_idx)
                && let Some(dst) = resolved.get_mut(rel)
                && dst.is_none()
            {
                *dst = Some(value);
            }
        }
    }
    iter
}

#[allow(clippy::too_many_arguments)]
fn extract_batch_values<L>(
    inner: &LoaderInner<L>,
    keys: &[L::Key],
    batch_id: u32,
    batch_epoch: u64,
    start_idx: usize,
    pending_index: Option<&FastHashMap<L::Key, u32>>,
    mut map: HashMap<L::Key, L::Value>,
    may_have_dups: bool,
) -> Vec<Option<L::Value>>
where
    L: BatchLoader,
{
    if map.is_empty() {
        return alloc_none_vec(keys.len());
    }

    if keys.len() == 1 {
        if map.len() == 1 {
            let (k, v) = map.into_iter().next().expect("map.len() == 1");
            return vec![(k == keys[0]).then_some(v)];
        }
        return vec![map.remove(&keys[0])];
    }

    if !may_have_dups {
        if keys.len() <= 8 {
            let mut resolved = alloc_none_vec(keys.len());
            for (key, value) in map {
                if let Some(pos) = keys.iter().position(|k| *k == key) {
                    let dst = &mut resolved[pos];
                    if dst.is_none() {
                        *dst = Some(value);
                    }
                }
            }
            return resolved;
        }
        if inner.config.caching {
            let mut resolved = alloc_none_vec(keys.len());
            let mut map = Some(map);
            let mut consumed_iter = None;
            let epoch_matches = {
                let state = inner
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if state.cache_mutation_epoch == batch_epoch
                    && let Some(cache) = state.index.cache()
                {
                    consumed_iter = Some(scatter_cache_entries(
                        cache,
                        batch_id,
                        start_idx,
                        map.take().expect("map present"),
                        &mut resolved,
                    ));
                    true
                } else {
                    false
                }
            };
            drop(consumed_iter);
            if epoch_matches {
                return resolved;
            }
            let mut map = map.expect("map untouched on epoch mismatch");
            for (dst, key) in resolved.iter_mut().zip(keys) {
                *dst = map.remove(key);
            }
            return resolved;
        } else if let Some(pending_index) = pending_index {
            let mut resolved = alloc_none_vec(keys.len());
            if start_idx == 0 {
                for (key, value) in map {
                    if let Some(&slot_idx) = pending_index.get(&key)
                        && let Some(dst) = resolved.get_mut(slot_idx as usize)
                        && dst.is_none()
                    {
                        *dst = Some(value);
                    }
                }
            } else {
                for (key, value) in map {
                    if let Some(&slot_idx) = pending_index.get(&key)
                        && let Some(rel) = (slot_idx as usize).checked_sub(start_idx)
                        && let Some(dst) = resolved.get_mut(rel)
                        && dst.is_none()
                    {
                        *dst = Some(value);
                    }
                }
            }
            return resolved;
        }
    }

    extract_values(keys, &mut map, may_have_dups)
}

#[inline]
fn normalize_positional_values<V>(
    mut values: Vec<Option<V>>,
    expected_len: usize,
) -> Vec<Option<V>> {
    match values.len().cmp(&expected_len) {
        std::cmp::Ordering::Equal => values,
        std::cmp::Ordering::Less => {
            values.resize_with(expected_len, || None);
            values
        }
        std::cmp::Ordering::Greater => {
            values.truncate(expected_len);
            values
        }
    }
}

enum ExtractedTry<V, E> {
    AllOk(Vec<Option<V>>),
    Partial(Vec<Result<Option<V>, E>>),
}

#[deny(clippy::wildcard_enum_match_arm)]
fn output_has_per_key_error<K, V, E>(output: &BatchOutput<K, V, E>, chunk_len: usize) -> bool {
    match output {
        BatchOutput::Map(_) | BatchOutput::Positional(_) => false,
        BatchOutput::TryMap(map) => map.values().any(Result::is_err),
        BatchOutput::TryPositional(values) => values
            .iter()
            .take(chunk_len)
            .any(|opt| matches!(opt, Some(Err(_)))),
    }
}

fn extract_try_batch_values<K, V, E>(
    keys: &[K],
    mut map: HashMap<K, Result<V, E>>,
    may_have_dups: bool,
) -> ExtractedTry<V, E>
where
    K: Eq + Hash,
    V: Clone,
    E: Clone,
{
    if map.is_empty() {
        return ExtractedTry::AllOk(alloc_none_vec(keys.len()));
    }

    if !map.values().any(Result::is_err) {
        if !may_have_dups && keys.len() <= 8 {
            let mut resolved = alloc_none_vec(keys.len());
            for (key, res) in map {
                if let Ok(value) = res
                    && let Some(pos) = keys.iter().position(|k| *k == key)
                {
                    let dst = &mut resolved[pos];
                    if dst.is_none() {
                        *dst = Some(value);
                    }
                }
            }
            return ExtractedTry::AllOk(resolved);
        }
        let mut resolved = Vec::with_capacity(keys.len());
        if may_have_dups {
            for key in keys {
                resolved.push(map.get(key).and_then(|res| res.as_ref().ok().cloned()));
            }
        } else {
            for key in keys {
                resolved.push(map.remove(key).and_then(Result::ok));
            }
        }
        return ExtractedTry::AllOk(resolved);
    }

    let mut results = Vec::with_capacity(keys.len());
    let mut any_slot_err = false;
    if may_have_dups {
        for key in keys {
            let slot = match map.get(key) {
                None => Ok(None),
                Some(Ok(v)) => Ok(Some(v.clone())),
                Some(Err(e)) => {
                    any_slot_err = true;
                    Err(e.clone())
                }
            };
            results.push(slot);
        }
    } else {
        for key in keys {
            let slot = match map.remove(key) {
                None => Ok(None),
                Some(Ok(v)) => Ok(Some(v)),
                Some(Err(e)) => {
                    any_slot_err = true;
                    Err(e)
                }
            };
            results.push(slot);
        }
    }

    if any_slot_err {
        ExtractedTry::Partial(results)
    } else {
        let resolved = results
            .into_iter()
            .map(|res| match res {
                Ok(val) => val,
                Err(_) => unreachable!("any_slot_err was false"),
            })
            .collect();
        ExtractedTry::AllOk(resolved)
    }
}

fn extract_try_positional_values<V, E>(
    mut values: Vec<Option<Result<V, E>>>,
    expected_len: usize,
) -> ExtractedTry<V, E> {
    if values.len() > expected_len {
        values.truncate(expected_len);
    }
    let has_err = values.iter().any(|opt| matches!(opt, Some(Err(_))));
    if !has_err {
        let mut resolved = Vec::with_capacity(expected_len);
        for opt in values {
            match opt {
                None => resolved.push(None),
                Some(Ok(v)) => resolved.push(Some(v)),
                Some(Err(_)) => unreachable!("has_err was false"),
            }
        }
        if resolved.len() < expected_len {
            resolved.resize_with(expected_len, || None);
        }
        return ExtractedTry::AllOk(resolved);
    }

    let mut results = Vec::with_capacity(expected_len);
    for opt in values {
        match opt {
            None => results.push(Ok(None)),
            Some(Ok(v)) => results.push(Ok(Some(v))),
            Some(Err(e)) => results.push(Err(e)),
        }
    }
    if results.len() < expected_len {
        results.resize_with(expected_len, || Ok(None));
    }
    ExtractedTry::Partial(results)
}

type LoaderOutput<L> =
    BatchOutput<<L as BatchLoader>::Key, <L as BatchLoader>::Value, <L as BatchLoader>::Error>;
type LoaderResult<L> = Result<LoaderOutput<L>, <L as BatchLoader>::Error>;

#[allow(clippy::too_many_arguments)]
#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_single_batch<L>(
    inner: &LoaderInner<L>,
    keys: &[L::Key],
    batch_id: u32,
    batch_epoch: u64,
    batch: &Arc<Batch<L::Value, L::Error>>,
    pending_index: Option<&FastHashMap<L::Key, u32>>,
    result: LoaderResult<L>,
    may_have_dups: bool,
    observe: bool,
) -> BatchCounts
where
    L: BatchLoader,
{
    match result {
        Ok(BatchOutput::Map(map)) => {
            let resolved_values = extract_batch_values(
                inner,
                keys,
                batch_id,
                batch_epoch,
                0,
                pending_index,
                map,
                may_have_dups,
            );
            let counts = if observe {
                BatchCounts::from_resolved(&resolved_values)
            } else {
                BatchCounts::default()
            };
            batch.resolve_all_ok(resolved_values);
            counts
        }
        Ok(BatchOutput::Positional(values)) => {
            let resolved_values = normalize_positional_values(values, keys.len());
            let counts = if observe {
                BatchCounts::from_resolved(&resolved_values)
            } else {
                BatchCounts::default()
            };
            batch.resolve_all_ok(resolved_values);
            counts
        }
        Ok(BatchOutput::TryMap(map)) => match extract_try_batch_values(keys, map, may_have_dups) {
            ExtractedTry::AllOk(resolved_values) => {
                let counts = if observe {
                    BatchCounts::from_resolved(&resolved_values)
                } else {
                    BatchCounts::default()
                };
                batch.resolve_all_ok(resolved_values);
                counts
            }
            ExtractedTry::Partial(results) => {
                if inner.config.caching && !inner.config.cache_errors {
                    remove_failed_cache_entries(inner, keys, &results, batch_id, 0);
                }
                let counts = if observe {
                    BatchCounts::from_partial(&results)
                } else {
                    BatchCounts::default()
                };
                batch.resolve_all_partial(results);
                counts
            }
        },
        Ok(BatchOutput::TryPositional(values)) => {
            match extract_try_positional_values(values, keys.len()) {
                ExtractedTry::AllOk(resolved_values) => {
                    let counts = if observe {
                        BatchCounts::from_resolved(&resolved_values)
                    } else {
                        BatchCounts::default()
                    };
                    batch.resolve_all_ok(resolved_values);
                    counts
                }
                ExtractedTry::Partial(results) => {
                    if inner.config.caching && !inner.config.cache_errors {
                        remove_failed_cache_entries(inner, keys, &results, batch_id, 0);
                    }
                    let counts = if observe {
                        BatchCounts::from_partial(&results)
                    } else {
                        BatchCounts::default()
                    };
                    batch.resolve_all_partial(results);
                    counts
                }
            }
        }
        Err(err) => {
            if inner.config.caching && !inner.config.cache_errors {
                remove_pending_cache_entries(inner, keys, batch_id, 0);
            }
            let counts = if observe {
                BatchCounts::batch_failed(keys.len())
            } else {
                BatchCounts::default()
            };
            batch.resolve_all_err(err);
            counts
        }
    }
}

const CHUNK_GROUP_SIZE: usize = 4;

/// Explicit observer state threaded into chunk-group polling so unobserved
/// dispatches perform zero clock reads and zero counter computation.
enum GroupObserver<'a, 'b> {
    Off,
    On {
        active: &'a ActiveObserver,
        timings: &'b mut [ChunkTiming],
    },
}

/// Owned observer state for a single chunk group of size `N`, pairing the
/// observer handle and its per-chunk timings inside one explicit enum.
enum GroupObserverOwned<'a, const N: usize> {
    Off,
    On {
        active: &'a ActiveObserver,
        timings: [ChunkTiming; N],
    },
}

impl<'a, const N: usize> GroupObserverOwned<'a, N> {
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn as_mut(&mut self) -> GroupObserver<'a, '_> {
        match self {
            Self::Off => GroupObserver::Off,
            Self::On { active, timings } => GroupObserver::On {
                active,
                timings: timings.as_mut_slice(),
            },
        }
    }
}

/// Explicit storage state for an in-flight chunked dispatch, matching
/// [`ChunkDispatchPhase`] (`Unified` vs `Chunked`).
///
/// Ownership of the `Unified` prefix buffer moves into each `run_chunk_group`
/// call while in `Unified` mode and is returned intact on `GroupOutcome::AllOk`.
/// On the first `Err` or `Pending` chunk, [`transition_to_chunked`] atomically
/// initializes `Batch::chunked` once and flushes `unified` (`0..group_start_chunk`)
/// plus the current group's `outputs[..offset]` before publishing any chunk of the
/// current group.
enum ChunkDispatchStorage<V> {
    Unified { unified: Option<Vec<Option<V>>> },
    Chunked,
}

impl<V> ChunkDispatchStorage<V> {
    #[inline]
    const fn phase(&self) -> ChunkDispatchPhase {
        match self {
            Self::Unified { .. } => ChunkDispatchPhase::Unified,
            Self::Chunked => ChunkDispatchPhase::Chunked,
        }
    }
}

enum GroupOutcome<V> {
    /// Every chunk in the group returned `Poll::Ready(Ok(_))` with no per-key
    /// errors on its first poll while the batch was still in
    /// [`ChunkDispatchPhase::Unified`]; its values have been scattered into the
    /// flat prefix buffer.
    AllOk(Vec<Option<V>>),
    /// Every chunk in the group was published directly to per-chunk storage
    /// ([`ChunkDispatchPhase::Chunked`]).
    ChunkedDone,
}

#[cold]
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn transition_to_chunked<L>(
    storage: &mut ChunkDispatchStorage<L::Value>,
    inner: &LoaderInner<L>,
    keys: &[L::Key],
    batch_id: u32,
    batch_epoch: u64,
    batch: &Arc<Batch<L::Value, L::Error>>,
    pending_index: Option<&FastHashMap<L::Key, u32>>,
    group_start_chunk: usize,
    chunk_size: usize,
    num_chunks: usize,
    may_have_dups: bool,
    outputs: &mut [Option<LoaderOutput<L>>],
    observer: &GroupObserver<'_, '_>,
) where
    L: BatchLoader,
{
    let prev = std::mem::replace(storage, ChunkDispatchStorage::Chunked);
    debug_assert_eq!(batch.chunk_size(), Some(chunk_size));
    batch.init_chunks(num_chunks);
    if let ChunkDispatchStorage::Unified {
        unified: Some(resolved),
    } = prev
    {
        flush_unified_prefix(batch, resolved, chunk_size, group_start_chunk);
    }
    flush_group_outputs(
        inner,
        keys,
        batch_id,
        batch_epoch,
        batch,
        pending_index,
        group_start_chunk,
        chunk_size,
        num_chunks,
        may_have_dups,
        outputs,
        observer,
    );
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
#[deny(clippy::wildcard_enum_match_arm)]
fn poll_group_slots<L, F>(
    inner: &LoaderInner<L>,
    keys: &[L::Key],
    batch_id: u32,
    batch_epoch: u64,
    batch: &Arc<Batch<L::Value, L::Error>>,
    pending_index: Option<&FastHashMap<L::Key, u32>>,
    group_start_chunk: usize,
    chunk_size: usize,
    num_chunks: usize,
    may_have_dups: bool,
    storage: &mut ChunkDispatchStorage<L::Value>,
    slots: &mut [Option<Pin<&mut F>>],
    observer: &mut GroupObserver<'_, '_>,
    cx: &mut std::task::Context<'_>,
) -> Poll<GroupOutcome<L::Value>>
where
    L: BatchLoader,
    F: Future<Output = LoaderResult<L>>,
{
    let count = slots.len();
    let mut outputs: [Option<LoaderOutput<L>>; CHUNK_GROUP_SIZE] =
        [const { None }; CHUNK_GROUP_SIZE];
    let mut remaining = 0usize;

    for (offset, slot) in slots.iter_mut().enumerate() {
        let Some(fut) = slot.as_mut() else {
            continue;
        };
        let chunk_idx = group_start_chunk + offset;
        let start = chunk_idx * chunk_size;
        let end = (start + chunk_size).min(keys.len());
        match fut.as_mut().poll(cx) {
            Poll::Ready(result) => {
                *slot = None;
                if let GroupObserver::On { timings, .. } = observer {
                    timings[offset].finish();
                }
                let event = match &result {
                    Ok(out) if !output_has_per_key_error(out, end - start) => {
                        ChunkDispatchEvent::ChunkOk
                    }
                    Ok(_) | Err(_) => ChunkDispatchEvent::ChunkErr,
                };
                let (_, effect) = chunk_dispatch_transition(storage.phase(), event);
                match effect {
                    ChunkDispatchEffect::BufferUnified => {
                        outputs[offset] = result.ok();
                    }
                    ChunkDispatchEffect::InitFlushAndPublishChunk
                    | ChunkDispatchEffect::PublishChunk => {
                        if effect == ChunkDispatchEffect::InitFlushAndPublishChunk {
                            transition_to_chunked(
                                storage,
                                inner,
                                keys,
                                batch_id,
                                batch_epoch,
                                batch,
                                pending_index,
                                group_start_chunk,
                                chunk_size,
                                num_chunks,
                                may_have_dups,
                                &mut outputs[..offset],
                                observer,
                            );
                        }
                        let observe = matches!(observer, GroupObserver::On { .. });
                        let counts = resolve_chunk(
                            inner,
                            &keys[start..end],
                            batch_id,
                            batch_epoch,
                            batch,
                            pending_index,
                            chunk_idx,
                            start,
                            result,
                            may_have_dups,
                            observe,
                        );
                        if let GroupObserver::On { active, timings } = observer {
                            fire_batch_end(
                                active,
                                chunk_idx,
                                num_chunks,
                                end - start,
                                timings[offset].elapsed(),
                                counts,
                            );
                        }
                    }
                    ChunkDispatchEffect::InitAndFlush
                    | ChunkDispatchEffect::PublishAllUnified
                    | ChunkDispatchEffect::Nothing => {
                        unreachable!("ChunkOk/ChunkErr only buffers, transitions, or publishes")
                    }
                }
            }
            Poll::Pending => {
                let (_, effect) =
                    chunk_dispatch_transition(storage.phase(), ChunkDispatchEvent::ChunkPending);
                match effect {
                    ChunkDispatchEffect::InitAndFlush => {
                        transition_to_chunked(
                            storage,
                            inner,
                            keys,
                            batch_id,
                            batch_epoch,
                            batch,
                            pending_index,
                            group_start_chunk,
                            chunk_size,
                            num_chunks,
                            may_have_dups,
                            &mut outputs[..offset],
                            observer,
                        );
                    }
                    ChunkDispatchEffect::Nothing => {}
                    ChunkDispatchEffect::BufferUnified
                    | ChunkDispatchEffect::PublishChunk
                    | ChunkDispatchEffect::InitFlushAndPublishChunk
                    | ChunkDispatchEffect::PublishAllUnified => {
                        unreachable!("ChunkPending only transitions or does nothing")
                    }
                }
                remaining += 1;
            }
        }
    }

    if remaining > 0 {
        Poll::Pending
    } else {
        match storage {
            ChunkDispatchStorage::Unified { unified } => {
                let mut resolved = unified.take().unwrap_or_else(|| alloc_none_vec(keys.len()));
                scatter_chunk_group_into(
                    inner,
                    keys,
                    batch_id,
                    batch_epoch,
                    group_start_chunk,
                    chunk_size,
                    pending_index,
                    &mut outputs[..count],
                    may_have_dups,
                    &mut resolved,
                );
                if let GroupObserver::On { active, timings } = observer {
                    for (offset, timing) in timings.iter().enumerate().take(count) {
                        let chunk_idx = group_start_chunk + offset;
                        let start = chunk_idx * chunk_size;
                        let end = (start + chunk_size).min(keys.len());
                        let counts = BatchCounts::from_resolved(&resolved[start..end]);
                        fire_batch_end(
                            active,
                            chunk_idx,
                            num_chunks,
                            end - start,
                            timing.elapsed(),
                            counts,
                        );
                    }
                }
                Poll::Ready(GroupOutcome::AllOk(resolved))
            }
            ChunkDispatchStorage::Chunked => Poll::Ready(GroupOutcome::ChunkedDone),
        }
    }
}

#[cold]
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn flush_group_outputs<L>(
    inner: &LoaderInner<L>,
    keys: &[L::Key],
    batch_id: u32,
    batch_epoch: u64,
    batch: &Arc<Batch<L::Value, L::Error>>,
    pending_index: Option<&FastHashMap<L::Key, u32>>,
    group_start_chunk: usize,
    chunk_size: usize,
    num_chunks: usize,
    may_have_dups: bool,
    outputs: &mut [Option<LoaderOutput<L>>],
    observer: &GroupObserver<'_, '_>,
) where
    L: BatchLoader,
{
    let observe = matches!(observer, GroupObserver::On { .. });
    for (offset, output_slot) in outputs.iter_mut().enumerate() {
        if let Some(output) = output_slot.take() {
            let chunk_idx = group_start_chunk + offset;
            let start = chunk_idx * chunk_size;
            let end = (start + chunk_size).min(keys.len());
            let counts = resolve_chunk(
                inner,
                &keys[start..end],
                batch_id,
                batch_epoch,
                batch,
                pending_index,
                chunk_idx,
                start,
                Ok(output),
                may_have_dups,
                observe,
            );
            if let GroupObserver::On { active, timings } = observer {
                fire_batch_end(
                    active,
                    chunk_idx,
                    num_chunks,
                    end - start,
                    timings[offset].elapsed(),
                    counts,
                );
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_chunk_group<L>(
    inner: &LoaderInner<L>,
    keys: &[L::Key],
    batch_id: u32,
    batch_epoch: u64,
    batch: &Arc<Batch<L::Value, L::Error>>,
    pending_index: Option<&FastHashMap<L::Key, u32>>,
    group_start_chunk: usize,
    count: usize,
    chunk_size: usize,
    num_chunks: usize,
    may_have_dups: bool,
    mut storage: ChunkDispatchStorage<L::Value>,
) -> GroupOutcome<L::Value>
where
    L: BatchLoader,
{
    let chunk_slice = |offset: usize| -> &[L::Key] {
        let start = (group_start_chunk + offset) * chunk_size;
        let end = (start + chunk_size).min(keys.len());
        &keys[start..end]
    };

    let active_observer = inner.active_observer();

    macro_rules! run_n {
        ($($var:ident : $idx:expr),+ $(,)?) => {{
            let mut group_observer = match active_observer {
                None => GroupObserverOwned::Off,
                Some(active) => GroupObserverOwned::On {
                    active,
                    timings: [$({
                        let slice = chunk_slice($idx);
                        fire_batch_start(active, group_start_chunk + $idx, num_chunks, slice.len());
                        ChunkTiming::start()
                    },)+],
                },
            };
            $(let $var = std::pin::pin!(inner.batch_loader.load_batch_output(chunk_slice($idx)));)+
            let mut slots = [$(Some($var),)+];
            std::future::poll_fn(|cx| {
                let mut obs = group_observer.as_mut();
                poll_group_slots(
                    inner,
                    keys,
                    batch_id,
                    batch_epoch,
                    batch,
                    pending_index,
                    group_start_chunk,
                    chunk_size,
                    num_chunks,
                    may_have_dups,
                    &mut storage,
                    &mut slots,
                    &mut obs,
                    cx,
                )
            })
            .await
        }};
    }

    match count {
        1 => run_n!(f0: 0),
        2 => run_n!(f0: 0, f1: 1),
        3 => run_n!(f0: 0, f1: 1, f2: 2),
        4 => run_n!(f0: 0, f1: 1, f2: 2, f3: 3),
        _ => unreachable!("chunk group count must be in 1..=CHUNK_GROUP_SIZE"),
    }
}

/// Explicit poll driver state for multi-group chunked dispatch
/// (`num_chunks > CHUNK_GROUP_SIZE`).
///
/// Moves out to [`Done`](Self::Done) via [`std::mem::replace`] BEFORE polling
/// any group future so a caught panic immediately drops all remaining group
/// futures during unwind and leaves the driver terminal, and traps on any
/// re-poll after completion.
///
/// Model-checked in `spec/ChunkedDispatch.tla`.
enum MultiGroupState<F> {
    Init,
    Polling(Vec<Pin<Box<F>>>),
    Done,
}

impl<F, T> MultiGroupState<F>
where
    F: Future<Output = T>,
{
    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll_with<I>(&mut self, cx: &mut Context<'_>, init: I) -> Poll<()>
    where
        I: FnOnce(&mut Context<'_>) -> Vec<Pin<Box<F>>>,
    {
        match std::mem::replace(self, Self::Done) {
            Self::Init => {
                let pending_groups = init(cx);
                if pending_groups.is_empty() {
                    Poll::Ready(())
                } else {
                    *self = Self::Polling(pending_groups);
                    Poll::Pending
                }
            }
            Self::Polling(mut pending_groups) => {
                let mut i = 0;
                while i < pending_groups.len() {
                    if pending_groups[i].as_mut().poll(cx).is_ready() {
                        drop(pending_groups.swap_remove(i));
                    } else {
                        i += 1;
                    }
                }
                if pending_groups.is_empty() {
                    let (_, effect) = chunk_dispatch_transition(
                        ChunkDispatchPhase::Chunked,
                        ChunkDispatchEvent::AllGroupsDone,
                    );
                    debug_assert_eq!(effect, ChunkDispatchEffect::Nothing);
                    Poll::Ready(())
                } else {
                    *self = Self::Polling(pending_groups);
                    Poll::Pending
                }
            }
            Self::Done => panic!("MultiGroupState polled after completion"),
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
#[deny(clippy::wildcard_enum_match_arm)]
async fn dispatch_chunked<L>(
    inner: &LoaderInner<L>,
    keys: &[L::Key],
    batch_id: u32,
    batch_epoch: u64,
    batch: &Arc<Batch<L::Value, L::Error>>,
    pending_index: Option<&FastHashMap<L::Key, u32>>,
    chunk_size: usize,
    may_have_dups: bool,
) where
    L: BatchLoader,
{
    let num_chunks = keys.len().div_ceil(chunk_size);

    // Fast path for 2..=CHUNK_GROUP_SIZE chunks: pin all chunk futures directly
    // inside this single `dispatch_chunked` frame with zero per-chunk Box allocs.
    if num_chunks <= CHUNK_GROUP_SIZE {
        if let GroupOutcome::AllOk(resolved) = run_chunk_group(
            inner,
            keys,
            batch_id,
            batch_epoch,
            batch,
            pending_index,
            0,
            num_chunks,
            chunk_size,
            num_chunks,
            may_have_dups,
            ChunkDispatchStorage::Unified { unified: None },
        )
        .await
        {
            let (_, effect) = chunk_dispatch_transition(
                ChunkDispatchPhase::Unified,
                ChunkDispatchEvent::AllGroupsDone,
            );
            debug_assert_eq!(effect, ChunkDispatchEffect::PublishAllUnified);
            batch.resolve_all_ok(resolved);
        }
        return;
    }

    let num_groups = num_chunks.div_ceil(CHUNK_GROUP_SIZE);
    let mut state = MultiGroupState::Init;

    std::future::poll_fn(|cx| {
        state.poll_with(cx, |cx| {
            let mut storage = ChunkDispatchStorage::Unified { unified: None };
            let mut pending_groups = Vec::new();

            for group_idx in 0..num_groups {
                let group_start_chunk = group_idx * CHUNK_GROUP_SIZE;
                let count = CHUNK_GROUP_SIZE.min(num_chunks - group_start_chunk);
                let group_storage = std::mem::replace(&mut storage, ChunkDispatchStorage::Chunked);
                let mut grp = Box::pin(run_chunk_group(
                    inner,
                    keys,
                    batch_id,
                    batch_epoch,
                    batch,
                    pending_index,
                    group_start_chunk,
                    count,
                    chunk_size,
                    num_chunks,
                    may_have_dups,
                    group_storage,
                ));
                match grp.as_mut().poll(cx) {
                    Poll::Ready(GroupOutcome::AllOk(resolved)) => {
                        drop(grp);
                        storage = ChunkDispatchStorage::Unified {
                            unified: Some(resolved),
                        };
                    }
                    Poll::Ready(GroupOutcome::ChunkedDone) => {
                        drop(grp);
                    }
                    Poll::Pending => {
                        if pending_groups.is_empty() {
                            pending_groups.reserve(num_groups - group_idx);
                        }
                        pending_groups.push(grp);
                    }
                }
            }

            if !pending_groups.is_empty() {
                debug_assert_eq!(storage.phase(), ChunkDispatchPhase::Chunked);
                return pending_groups;
            }

            let (_, effect) =
                chunk_dispatch_transition(storage.phase(), ChunkDispatchEvent::AllGroupsDone);
            match effect {
                ChunkDispatchEffect::PublishAllUnified => {
                    let ChunkDispatchStorage::Unified { unified } = storage else {
                        unreachable!("PublishAllUnified only occurs in Unified phase");
                    };
                    let resolved = unified.unwrap_or_else(|| alloc_none_vec(keys.len()));
                    batch.resolve_all_ok(resolved);
                }
                ChunkDispatchEffect::Nothing => {}
                ChunkDispatchEffect::BufferUnified
                | ChunkDispatchEffect::PublishChunk
                | ChunkDispatchEffect::InitFlushAndPublishChunk
                | ChunkDispatchEffect::InitAndFlush => {
                    unreachable!("AllGroupsDone only publishes unified or does nothing")
                }
            }
            pending_groups
        })
    })
    .await;
}

/// Flush already-extracted prefix chunks `0..completed_chunks` from `unified` into
/// per-chunk `OnceLock` slots when a later chunk yields `Poll::Pending` or `Err`.
#[cold]
#[inline(never)]
fn flush_unified_prefix<V, E>(
    batch: &Arc<Batch<V, E>>,
    mut unified: Vec<Option<V>>,
    chunk_size: usize,
    completed_chunks: usize,
) {
    let prefix_len = (completed_chunks * chunk_size).min(unified.len());
    unified.truncate(prefix_len);
    let mut iter = unified.into_iter();
    for chunk_idx in 0..completed_chunks {
        let start = chunk_idx * chunk_size;
        let len = chunk_size.min(prefix_len.saturating_sub(start));
        let chunk_vals: Vec<Option<V>> = iter.by_ref().take(len).collect();
        batch.resolve_chunk_ok(chunk_idx, chunk_vals);
    }
}

#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn scatter_cache_chunk_group<K, V, E>(
    cache: &FastHashMap<K, CacheEntry>,
    batch_id: u32,
    group_start_chunk: usize,
    chunk_size: usize,
    keys_len: usize,
    outputs: &mut [Option<BatchOutput<K, V, E>>],
    resolved: &mut [Option<V>],
    consumed: &mut [Option<std::collections::hash_map::IntoIter<K, V>>; CHUNK_GROUP_SIZE],
) where
    K: Eq + Hash,
{
    for (offset, output_slot) in outputs.iter_mut().enumerate() {
        let Some(BatchOutput::Map(map)) = output_slot.take() else {
            continue;
        };
        if map.is_empty() {
            continue;
        }
        let start_idx = (group_start_chunk + offset) * chunk_size;
        let end_idx = (start_idx + chunk_size).min(keys_len);
        let mut iter = map.into_iter();
        for (key, value) in &mut iter {
            if let Some(&entry) = cache.get(&key)
                && entry.batch_id == batch_id
            {
                let idx = entry.slot_idx as usize;
                if idx >= start_idx
                    && idx < end_idx
                    && let Some(dst) = resolved.get_mut(idx)
                    && dst.is_none()
                {
                    *dst = Some(value);
                }
            }
        }
        consumed[offset] = Some(iter);
    }
}

#[cold]
#[inline(never)]
fn scatter_try_ok_map_into<K, V, E>(
    chunk_keys: &[K],
    mut map: HashMap<K, Result<V, E>>,
    may_have_dups: bool,
    dst_slice: &mut [Option<V>],
) where
    K: Eq + Hash,
    V: Clone,
{
    if map.is_empty() {
        return;
    }
    if may_have_dups {
        for (dst, key) in dst_slice.iter_mut().zip(chunk_keys) {
            *dst = map.get(key).and_then(|res| res.as_ref().ok().cloned());
        }
    } else {
        for (dst, key) in dst_slice.iter_mut().zip(chunk_keys) {
            *dst = map.remove(key).and_then(Result::ok);
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
#[deny(clippy::wildcard_enum_match_arm)]
fn scatter_chunk_group_into<L>(
    inner: &LoaderInner<L>,
    keys: &[L::Key],
    batch_id: u32,
    batch_epoch: u64,
    group_start_chunk: usize,
    chunk_size: usize,
    pending_index: Option<&FastHashMap<L::Key, u32>>,
    outputs: &mut [Option<LoaderOutput<L>>],
    may_have_dups: bool,
    resolved: &mut [Option<L::Value>],
) where
    L: BatchLoader,
{
    // Resolve positional and all-Ok try outputs directly without acquiring
    // `inner.state`, preserving the zero-overhead fast path for `Map`.
    let mut has_map = false;
    for (offset, output_slot) in outputs.iter_mut().enumerate() {
        let start_idx = (group_start_chunk + offset) * chunk_size;
        let end_idx = (start_idx + chunk_size).min(keys.len());
        match output_slot {
            Some(BatchOutput::Positional(_)) => {
                let Some(BatchOutput::Positional(values)) = output_slot.take() else {
                    unreachable!("matched Positional above");
                };
                for (dst, val) in resolved[start_idx..end_idx].iter_mut().zip(values) {
                    *dst = val;
                }
            }
            Some(BatchOutput::TryPositional(_)) => {
                let Some(BatchOutput::TryPositional(values)) = output_slot.take() else {
                    unreachable!("matched TryPositional above");
                };
                for (dst, val) in resolved[start_idx..end_idx].iter_mut().zip(values) {
                    *dst = val.and_then(Result::ok);
                }
            }
            Some(BatchOutput::TryMap(_)) => {
                let Some(BatchOutput::TryMap(map)) = output_slot.take() else {
                    unreachable!("matched TryMap above");
                };
                scatter_try_ok_map_into(
                    &keys[start_idx..end_idx],
                    map,
                    may_have_dups,
                    &mut resolved[start_idx..end_idx],
                );
            }
            Some(BatchOutput::Map(_)) => {
                has_map = true;
            }
            None => {}
        }
    }
    if !has_map {
        return;
    }

    if !may_have_dups {
        if inner.config.caching {
            let mut consumed: [Option<std::collections::hash_map::IntoIter<L::Key, L::Value>>;
                CHUNK_GROUP_SIZE] = [const { None }; CHUNK_GROUP_SIZE];
            let epoch_matches = {
                let state = inner
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if state.cache_mutation_epoch == batch_epoch
                    && let Some(cache) = state.index.cache()
                {
                    scatter_cache_chunk_group(
                        cache,
                        batch_id,
                        group_start_chunk,
                        chunk_size,
                        keys.len(),
                        outputs,
                        resolved,
                        &mut consumed,
                    );
                    true
                } else {
                    false
                }
            };
            drop(consumed);
            if epoch_matches {
                return;
            }
        } else if let Some(pending_index) = pending_index {
            for (offset, output_slot) in outputs.iter_mut().enumerate() {
                let Some(BatchOutput::Map(map)) = output_slot.take() else {
                    continue;
                };
                if map.is_empty() {
                    continue;
                }
                let start_idx = (group_start_chunk + offset) * chunk_size;
                let end_idx = (start_idx + chunk_size).min(keys.len());
                for (key, value) in map {
                    if let Some(&slot_idx) = pending_index.get(&key) {
                        let idx = slot_idx as usize;
                        if idx >= start_idx
                            && idx < end_idx
                            && let Some(dst) = resolved.get_mut(idx)
                            && dst.is_none()
                        {
                            *dst = Some(value);
                        }
                    }
                }
            }
            return;
        }
    }

    for (offset, output_slot) in outputs.iter_mut().enumerate() {
        let Some(BatchOutput::Map(mut map)) = output_slot.take() else {
            continue;
        };
        if map.is_empty() {
            continue;
        }
        let start_idx = (group_start_chunk + offset) * chunk_size;
        let end_idx = (start_idx + chunk_size).min(keys.len());
        for (dst, key) in resolved[start_idx..end_idx]
            .iter_mut()
            .zip(&keys[start_idx..end_idx])
        {
            *dst = if may_have_dups {
                map.get(key).cloned()
            } else {
                map.remove(key)
            };
        }
    }
}

#[allow(clippy::too_many_arguments)]
#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_chunk<L>(
    inner: &LoaderInner<L>,
    chunk_keys: &[L::Key],
    batch_id: u32,
    batch_epoch: u64,
    batch: &Arc<Batch<L::Value, L::Error>>,
    pending_index: Option<&FastHashMap<L::Key, u32>>,
    chunk_idx: usize,
    start: usize,
    result: LoaderResult<L>,
    may_have_dups: bool,
    observe: bool,
) -> BatchCounts
where
    L: BatchLoader,
{
    match result {
        Ok(BatchOutput::Map(map)) => {
            let resolved_values = extract_batch_values(
                inner,
                chunk_keys,
                batch_id,
                batch_epoch,
                start,
                pending_index,
                map,
                may_have_dups,
            );
            let counts = if observe {
                BatchCounts::from_resolved(&resolved_values)
            } else {
                BatchCounts::default()
            };
            batch.resolve_chunk_ok(chunk_idx, resolved_values);
            counts
        }
        Ok(BatchOutput::Positional(values)) => {
            let resolved_values = normalize_positional_values(values, chunk_keys.len());
            let counts = if observe {
                BatchCounts::from_resolved(&resolved_values)
            } else {
                BatchCounts::default()
            };
            batch.resolve_chunk_ok(chunk_idx, resolved_values);
            counts
        }
        Ok(BatchOutput::TryMap(map)) => {
            match extract_try_batch_values(chunk_keys, map, may_have_dups) {
                ExtractedTry::AllOk(resolved_values) => {
                    let counts = if observe {
                        BatchCounts::from_resolved(&resolved_values)
                    } else {
                        BatchCounts::default()
                    };
                    batch.resolve_chunk_ok(chunk_idx, resolved_values);
                    counts
                }
                ExtractedTry::Partial(results) => {
                    if inner.config.caching && !inner.config.cache_errors {
                        remove_failed_cache_entries(inner, chunk_keys, &results, batch_id, start);
                    }
                    let counts = if observe {
                        BatchCounts::from_partial(&results)
                    } else {
                        BatchCounts::default()
                    };
                    batch.resolve_chunk_partial(chunk_idx, results);
                    counts
                }
            }
        }
        Ok(BatchOutput::TryPositional(values)) => {
            match extract_try_positional_values(values, chunk_keys.len()) {
                ExtractedTry::AllOk(resolved_values) => {
                    let counts = if observe {
                        BatchCounts::from_resolved(&resolved_values)
                    } else {
                        BatchCounts::default()
                    };
                    batch.resolve_chunk_ok(chunk_idx, resolved_values);
                    counts
                }
                ExtractedTry::Partial(results) => {
                    if inner.config.caching && !inner.config.cache_errors {
                        remove_failed_cache_entries(inner, chunk_keys, &results, batch_id, start);
                    }
                    let counts = if observe {
                        BatchCounts::from_partial(&results)
                    } else {
                        BatchCounts::default()
                    };
                    batch.resolve_chunk_partial(chunk_idx, results);
                    counts
                }
            }
        }
        Err(err) => {
            if inner.config.caching && !inner.config.cache_errors {
                remove_pending_cache_entries(inner, chunk_keys, batch_id, start);
            }
            let counts = if observe {
                BatchCounts::batch_failed(chunk_keys.len())
            } else {
                BatchCounts::default()
            };
            batch.resolve_chunk_err(chunk_idx, err);
            counts
        }
    }
}

fn remove_failed_cache_entries<L>(
    inner: &LoaderInner<L>,
    keys: &[L::Key],
    results: &[Result<Option<L::Value>, L::Error>],
    batch_id: u32,
    start_idx: usize,
) where
    L: BatchLoader,
{
    let mut state = inner
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(cache) = state.index.cache_mut() else {
        return;
    };
    for (offset, (key, res)) in keys.iter().zip(results).enumerate() {
        if res.is_err() {
            let slot_idx = u32::try_from(start_idx + offset).expect("batch exceeds u32::MAX");
            let is_same_pending = matches!(
                cache.get(key),
                Some(&entry) if entry.batch_id == batch_id && entry.slot_idx == slot_idx
            );
            if is_same_pending {
                cache.remove(key);
            }
        }
    }
}

fn remove_pending_cache_entries<L>(
    inner: &LoaderInner<L>,
    keys: &[L::Key],
    batch_id: u32,
    start_idx: usize,
) where
    L: BatchLoader,
{
    let mut state = inner
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(cache) = state.index.cache_mut() else {
        return;
    };
    for (offset, key) in keys.iter().enumerate() {
        let slot_idx = u32::try_from(start_idx + offset).expect("batch exceeds u32::MAX");
        let is_same_pending = matches!(
            cache.get(key),
            Some(&entry) if entry.batch_id == batch_id && entry.slot_idx == slot_idx
        );
        if is_same_pending {
            cache.remove(key);
        }
    }
}

/// Ensures that if `dispatch()` is cancelled (dropped mid-flight) or its
/// [`BatchLoader::load_batch`] panics, any unresolved slots are aborted and stale
/// `Pending` cache entries are cleaned up rather than hanging waiters forever.
struct DispatchGuard<'a, L>
where
    L: BatchLoader,
{
    inner: &'a LoaderInner<L>,
    keys: &'a [L::Key],
    batch_id: u32,
    batch: &'a Arc<Batch<L::Value, L::Error>>,
    /// `InFlight` until `dispatch()` returns; see [`batch_transition`].
    phase: BatchPhase,
}

impl<L> Drop for DispatchGuard<'_, L>
where
    L: BatchLoader,
{
    fn drop(&mut self) {
        let (_, effect) = batch_transition(self.phase, BatchEvent::Cancel);
        if effect == BatchEffect::Nothing {
            return;
        }
        if self.inner.config.caching {
            remove_pending_cache_entries(self.inner, self.keys, self.batch_id, 0);
        }
        self.batch.abort_unresolved();
    }
}

/// Active wave storage for [`DataLoader::dispatch`].
///
/// Mirrors `ChainedStorage` in `artemis-core`: keeps the common unchained path
/// on the stack-pinned `primary` future with zero `Vec` allocation, spills to
/// `Chained` only when a re-entrant wave is spawned (`!nested.is_empty()`), and
/// enters `Done` atomically on completion or unwind.
enum LoaderWaves<'a, F: Future<Output = usize>> {
    Primary {
        primary: Pin<&'a mut F>,
        total: usize,
    },
    Chained {
        primary: Option<Pin<&'a mut F>>,
        nested: Vec<DispatchFuture<'a>>,
        total: usize,
    },
    Done,
}

impl<'a, F: Future<Output = usize>> LoaderWaves<'a, F> {
    fn push_nested(&mut self, fut: DispatchFuture<'a>) {
        match std::mem::replace(self, Self::Done) {
            Self::Primary { primary, total } => {
                *self = Self::Chained {
                    primary: Some(primary),
                    nested: vec![fut],
                    total,
                };
            }
            Self::Chained {
                primary,
                mut nested,
                total,
            } => {
                nested.push(fut);
                *self = Self::Chained {
                    primary,
                    nested,
                    total,
                };
            }
            Self::Done => unreachable!("push_nested only valid while active"),
        }
    }

    fn poll_pass(&mut self, cx: &mut Context<'_>) -> WavePass {
        match self {
            Self::Primary { primary, total } => match primary.as_mut().poll(cx) {
                Poll::Ready(n) => {
                    let sum = total.saturating_add(n);
                    *self = Self::Done;
                    WavePass::AllDone(sum)
                }
                Poll::Pending => WavePass::PendingQuiet,
            },
            Self::Chained {
                primary,
                nested,
                total,
            } => {
                let mut any_pending = false;
                let mut any_progressed = false;
                let mut saw_empty_wave = false;

                if let Some(fut) = primary.as_mut() {
                    match fut.as_mut().poll(cx) {
                        Poll::Ready(n) => {
                            *total = total.saturating_add(n);
                            *primary = None;
                            if n > 0 {
                                any_progressed = true;
                            } else {
                                saw_empty_wave = true;
                            }
                        }
                        Poll::Pending => any_pending = true,
                    }
                }

                let mut i = 0;
                while i < nested.len() {
                    match nested[i].as_mut().poll(cx) {
                        Poll::Ready(n) => {
                            *total = total.saturating_add(n);
                            drop(nested.swap_remove(i));
                            if n > 0 {
                                any_progressed = true;
                            } else {
                                saw_empty_wave = true;
                            }
                        }
                        Poll::Pending => {
                            any_pending = true;
                            i += 1;
                        }
                    }
                }

                if !any_pending {
                    let sum = *total;
                    *self = Self::Done;
                    return WavePass::AllDone(sum);
                }

                if nested.is_empty() {
                    let Some(prim) = primary.take() else {
                        unreachable!("any_pending implies primary is Some when nested is empty");
                    };
                    let sum = *total;
                    *self = Self::Primary {
                        primary: prim,
                        total: sum,
                    };
                }

                if any_progressed {
                    WavePass::Progressed
                } else if saw_empty_wave {
                    WavePass::PendingAfterEmptyWave
                } else {
                    WavePass::PendingQuiet
                }
            }
            Self::Done => unreachable!("poll_pass only valid while active"),
        }
    }
}

/// Boxed, `Send` future returned by [`Dispatchable::dispatch_boxed`].
pub type DispatchFuture<'a> = Pin<Box<dyn Future<Output = usize> + Send + 'a>>;

/// Object-safe dispatch interface implemented by every [`DataLoader`] and
/// [`LoaderRegistry`](crate::LoaderRegistry).
///
/// Used by [`LoaderRegistry`](crate::LoaderRegistry) and external request
/// scopes (such as `artemis-server`) to drive batching without knowing concrete
/// key or value types.
pub trait Dispatchable: Send + Sync {
    /// Returns `true` if any queued keys are waiting to be dispatched.
    fn has_pending(&self) -> bool;

    /// Returns the number of keys currently queued for dispatch.
    fn pending_len(&self) -> usize;

    /// Dispatch all currently queued keys, returning the number of keys dispatched.
    ///
    /// For a [`DataLoader`] this runs a **single wave**: keys queued while the
    /// wave is in flight (chained loads on other loaders, or re-entrant loads on
    /// this one awaited inside [`BatchLoader::load_batch`]) are left pending for
    /// the caller to dispatch concurrently, as
    /// [`LoaderRegistry::dispatch_all`](crate::LoaderRegistry::dispatch_all) and
    /// `artemis-core`'s executor driver do. A caller that only awaits this
    /// future while such a load is outstanding will never see it resolve; use
    /// [`DataLoader::dispatch`] to drive re-entrant waves of a standalone loader.
    /// For a [`LoaderRegistry`](crate::LoaderRegistry) this is
    /// [`LoaderRegistry::dispatch_all`](crate::LoaderRegistry::dispatch_all),
    /// which drives chained waves itself.
    fn dispatch_boxed(&self) -> DispatchFuture<'_>;
}

impl<L> Dispatchable for DataLoader<L>
where
    L: BatchLoader + 'static,
{
    fn has_pending(&self) -> bool {
        DataLoader::has_pending(self)
    }

    fn pending_len(&self) -> usize {
        DataLoader::pending_len(self)
    }

    fn dispatch_boxed(&self) -> DispatchFuture<'_> {
        // Box a single-wave dispatch so registry/executor drivers finish polling
        // all sibling loaders in the current wave before launching Wave 2.
        Box::pin(self.dispatch_once())
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;

    use super::*;

    /// Runs `f`, which must panic, and returns its panic message.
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

    struct TestGroupFut {
        polls_left: usize,
        panic_on_poll: bool,
        _token: Arc<()>,
    }

    impl Future for TestGroupFut {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
            assert!(!self.panic_on_poll, "boom in TestGroupFut");
            if self.polls_left == 0 {
                Poll::Ready(())
            } else {
                self.polls_left -= 1;
                Poll::Pending
            }
        }
    }

    fn expect_mg_polled_after_completion(state: &mut MultiGroupState<TestGroupFut>) {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let msg = panic_message(|| {
            let _ = state.poll_with(&mut cx, |_| unreachable!("init must not run in Done"));
        });
        assert!(
            msg.contains("MultiGroupState polled after completion"),
            "unexpected panic message: {msg}"
        );
    }

    #[test]
    fn multi_group_state_init_all_ready_completes_and_repoll_traps() {
        let mut state: MultiGroupState<TestGroupFut> = MultiGroupState::Init;
        let mut cx = Context::from_waker(std::task::Waker::noop());

        assert_eq!(state.poll_with(&mut cx, |_| Vec::new()), Poll::Ready(()));
        assert!(matches!(state, MultiGroupState::Done));
        expect_mg_polled_after_completion(&mut state);
    }

    #[test]
    fn multi_group_state_init_panic_leaves_done_drops_groups_and_repoll_traps() {
        let mut state: MultiGroupState<TestGroupFut> = MultiGroupState::Init;
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let token = Arc::new(());

        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = state.poll_with(&mut cx, |_| {
                let _held = std::pin::pin!(TestGroupFut {
                    polls_left: 1,
                    panic_on_poll: false,
                    _token: Arc::clone(&token),
                });
                panic!("boom during MultiGroupState::Init");
            });
        }));
        assert!(panicked.is_err());
        assert_eq!(
            Arc::strong_count(&token),
            1,
            "pending group created during Init must be dropped on unwind"
        );
        assert!(matches!(state, MultiGroupState::Done));
        expect_mg_polled_after_completion(&mut state);
    }

    #[test]
    fn multi_group_state_polling_progress_completes_and_repoll_traps() {
        let mut state: MultiGroupState<TestGroupFut> = MultiGroupState::Init;
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let t0 = Arc::new(());
        let t1 = Arc::new(());

        assert_eq!(
            state.poll_with(&mut cx, |_| vec![
                Box::pin(TestGroupFut {
                    polls_left: 0,
                    panic_on_poll: false,
                    _token: Arc::clone(&t0),
                }),
                Box::pin(TestGroupFut {
                    polls_left: 1,
                    panic_on_poll: false,
                    _token: Arc::clone(&t1),
                }),
            ]),
            Poll::Pending
        );
        assert_eq!(Arc::strong_count(&t0), 2);
        assert_eq!(Arc::strong_count(&t1), 2);

        // Poll 2: group 0 finishes and drops immediately; group 1 stays pending.
        assert_eq!(
            state.poll_with(&mut cx, |_| unreachable!("init must not re-run")),
            Poll::Pending
        );
        assert_eq!(Arc::strong_count(&t0), 1);
        assert_eq!(Arc::strong_count(&t1), 2);

        // Poll 3: group 1 finishes -> Ready(()) and transitions to Done.
        assert_eq!(
            state.poll_with(&mut cx, |_| unreachable!("init must not re-run")),
            Poll::Ready(())
        );
        assert_eq!(Arc::strong_count(&t1), 1);
        assert!(matches!(state, MultiGroupState::Done));
        expect_mg_polled_after_completion(&mut state);
    }

    #[test]
    fn multi_group_state_polling_panic_moves_out_drops_remaining_siblings_and_repoll_traps() {
        let mut state: MultiGroupState<TestGroupFut> = MultiGroupState::Init;
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let t_panicker = Arc::new(());
        let t_sibling_before = Arc::new(());
        let t_sibling_after = Arc::new(());

        assert_eq!(
            state.poll_with(&mut cx, |_| vec![
                Box::pin(TestGroupFut {
                    polls_left: 5,
                    panic_on_poll: false,
                    _token: Arc::clone(&t_sibling_before),
                }),
                Box::pin(TestGroupFut {
                    polls_left: 5,
                    panic_on_poll: true,
                    _token: Arc::clone(&t_panicker),
                }),
                Box::pin(TestGroupFut {
                    polls_left: 5,
                    panic_on_poll: false,
                    _token: Arc::clone(&t_sibling_after),
                }),
            ]),
            Poll::Pending
        );
        assert_eq!(Arc::strong_count(&t_sibling_before), 2);
        assert_eq!(Arc::strong_count(&t_panicker), 2);
        assert_eq!(Arc::strong_count(&t_sibling_after), 2);

        // Caught panic while polling group 1 must immediately drop ALL group futures
        // (before and after the panicker) without dropping `state`, and leave `state` in `Done`.
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = state.poll_with(&mut cx, |_| unreachable!("init must not re-run"));
        }));
        assert!(panicked.is_err());
        assert_eq!(
            Arc::strong_count(&t_sibling_before),
            1,
            "sibling before panicker must be dropped immediately during unwind"
        );
        assert_eq!(
            Arc::strong_count(&t_panicker),
            1,
            "panicking group must be dropped immediately during unwind"
        );
        assert_eq!(
            Arc::strong_count(&t_sibling_after),
            1,
            "sibling after panicker must be dropped immediately during unwind"
        );
        assert!(matches!(state, MultiGroupState::Done));
        expect_mg_polled_after_completion(&mut state);
    }
}
