//! Core [`BatchLoader`], [`LoaderConfig`], [`DataLoader`], [`DispatchFuture`], and [`Dispatchable`] types.

mod config;
mod dispatch;
mod enqueue;
mod state;
mod traits;

use std::any::{TypeId, type_name};
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Instant;

use crate::join::{ActiveDispatches, WaveSource, poll_wave_loop, run_with_dispatch};
use crate::lifecycle::{BatchEvent, BatchPhase, Eviction, batch_transition};
use crate::observer::{ActiveObserver, HandleMeta, LoaderObserver, ObserverSet};
use crate::slot::{
    LoadFuture, LoadManyFuture, LoadManyOrderedFuture, LoadManyOrderedState, LoadManyState,
};

use self::dispatch::{
    BatchDispatchCtx, DispatchGuard, LoaderWaves, PublishTarget, dispatch_chunked, resolve_batch,
};
use self::state::{KeyIndex, LoaderInner, LoaderState, PendingBatch, PendingTx};

pub use self::config::LoaderConfig;
pub use self::traits::{
    BatchLoader, BatchOutput, DispatchFuture, Dispatchable, Positional, PositionalBatchLoader,
    TryBatchLoader, TryLoader, TryPositional, TryPositionalBatchLoader,
};

/// Per-request batching and caching loader wrapping a [`BatchLoader`].
///
/// Cloning a `DataLoader` is cheap (an `Arc` increment) and shares the same
/// pending queue and cache.
///
/// Dropping the last handle while keys are still queued aborts them: nothing
/// can dispatch them any more, so their futures are woken and panic when
/// polled, exactly as if their `dispatch()` had been cancelled.
///
/// The [`loader_name`](Self::loader_name) and any attached [`LoaderObserver`]s
/// belong to the handle: clones inherit them, but changing them on one handle
/// leaves the others alone.
pub struct DataLoader<L: BatchLoader> {
    inner: Arc<LoaderInner<L>>,
    /// `None` until this handle is named or observed, so unobserved dispatches
    /// and clones only pay for a null check.
    meta: Option<Arc<HandleMeta>>,
}

impl<L: BatchLoader> Clone for DataLoader<L> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            meta: self.meta.clone(),
        }
    }
}

impl<L> std::fmt::Debug for DataLoader<L>
where
    L: BatchLoader,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.inner.lock_state();
        let cache_len = state.index.cache().map_or(0, HashMap::len) + state.primed.len();
        f.debug_struct("DataLoader")
            .field("config", &self.inner.config)
            .field("cache_len", &cache_len)
            .field("pending_len", &state.pending.len())
            .field("observed", &self.active_observer().is_some())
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
                has_pending: AtomicBool::new(false),
                state: Mutex::new(state),
            }),
            meta: None,
        }
    }

    /// Return this handle's display name for observer events: the name set via
    /// [`Self::with_name`], else `std::any::type_name::<L>()`.
    ///
    /// A registry or server registration name is applied as the fallback only
    /// when an observer is attached (to this handle, the registry or the
    /// server), since nothing else reads it.
    pub fn loader_name(&self) -> &str {
        self.meta
            .as_deref()
            .and_then(|meta| meta.name.as_deref())
            .unwrap_or_else(|| type_name::<L>())
    }

    /// Override the loader name this handle reports to [`LoaderObserver`] events.
    pub fn with_name(mut self, name: impl Into<Cow<'static, str>>) -> Self {
        self.meta_mut().name = Some(name.into());
        self
    }

    /// Set a fallback loader name reported to [`LoaderObserver`] events only if
    /// no explicit name has already been configured via [`Self::with_name`].
    pub fn with_default_name(mut self, name: impl Into<Cow<'static, str>>) -> Self {
        self.meta_mut().name.get_or_insert_with(|| name.into());
        self
    }

    /// Apply the name this handle is registered under as its fallback name.
    ///
    /// Does nothing (and allocates nothing) unless an observer is attached and
    /// the handle is still unnamed.
    #[doc(hidden)]
    pub fn set_registered_name(&mut self, name: &str) {
        let needs_name = self
            .meta
            .as_deref()
            .is_some_and(|meta| meta.observers.is_some() && meta.name.is_none());
        if needs_name {
            self.meta_mut().name = Some(Cow::Owned(name.to_owned()));
        }
    }

    /// This handle's metadata, unshared from its clones first.
    fn meta_mut(&mut self) -> &mut HandleMeta {
        Arc::make_mut(self.meta.get_or_insert_default())
    }

    #[inline]
    fn active_observer(&self) -> Option<ActiveObserver<'_>> {
        let set = self.meta.as_deref()?.observers.as_ref()?;
        Some(ActiveObserver::new(set, self.loader_name()))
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
        let mut state = self.inner.lock_state();
        state.enqueue_locked(
            self.inner.config.chunk_layout(),
            &self.inner.has_pending,
            key,
        )
    }

    /// Enqueue multiple keys under a single lock acquisition, returning a future
    /// that resolves to a `HashMap<L::Key, L::Value>` of found entries.
    pub fn load_many<I>(&self, keys: I) -> LoadManyFuture<L::Key, L::Value, L::Error>
    where
        I: IntoIterator<Item = L::Key>,
    {
        let iter = keys.into_iter();
        let (lower, _) = iter.size_hint();

        let mut state_guard = self.inner.lock_state();
        let tx = PendingTx::begin(&mut state_guard, &self.inner.has_pending);
        let many_state = tx.state.load_many(
            self.inner.config.chunk_layout(),
            tx.has_pending,
            iter,
            lower,
        );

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

        let mut state_guard = self.inner.lock_state();
        let tx = PendingTx::begin(&mut state_guard, &self.inner.has_pending);
        let ordered_state = tx.state.load_many_ordered(
            self.inner.config.chunk_layout(),
            tx.has_pending,
            iter,
            lower,
        );

        if !matches!(ordered_state, LoadManyOrderedState::Ready(Err(_))) {
            tx.commit();
        }

        LoadManyOrderedFuture::new(ordered_state)
    }

    fn prime_if_absent(&self, key: L::Key, value: Option<L::Value>) -> bool {
        if !self.inner.config.caching {
            return false;
        }
        let mut state = self.inner.lock_state();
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
                vac.insert(value);
                true
            }
        }
    }

    /// Prime the cache with `Ok(Some(value))` for `key` if `key` is not already
    /// present in the cache.
    ///
    /// Returns `true` if the entry was inserted, or `false` if caching is disabled
    /// or `key` already exists in the cache.
    pub fn prime(&self, key: L::Key, value: L::Value) -> bool {
        self.prime_if_absent(key, Some(value))
    }

    /// Prime the cache with `Ok(None)` (known-absent key) if `key` is not already
    /// present in the cache.
    ///
    /// Returns `true` if the entry was inserted.
    pub fn prime_none(&self, key: L::Key) -> bool {
        self.prime_if_absent(key, None)
    }

    /// Prime the cache with `Ok(Some(value))` for `key`, overwriting any existing
    /// cached entry. No-op when caching is disabled.
    pub fn prime_overwrite(&self, key: L::Key, value: L::Value) {
        if !self.inner.config.caching {
            return;
        }
        let old_primed = {
            let mut state = self.inner.lock_state();
            let evicted = state
                .index
                .cache_mut()
                .and_then(|c| (!c.is_empty()).then(|| c.remove(&key)).flatten());
            // Account for any evicted batch entry BEFORE inserting into `primed`
            // so a panic inside `primed.insert` cannot leave `cache_mutation_epoch`
            // or `pending.may_have_dups` stale.
            if evicted.is_some() {
                state.entry_evicted(evicted, false, Eviction::Overwrite);
            }
            let old_primed = state.primed.insert(key, Some(value));
            if evicted.is_none() {
                state.entry_evicted(None, old_primed.is_some(), Eviction::Overwrite);
            }
            old_primed
        };
        drop(old_primed);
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
        let mut state = self.inner.lock_state();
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
        let removed_primed = {
            let mut state = self.inner.lock_state();
            if !state.primed.is_empty()
                && let Some(val) = state.primed.remove(key)
            {
                state.entry_evicted(None, true, Eviction::Clear);
                Some(val)
            } else {
                let evicted = state.index.cache_mut().and_then(|c| c.remove(key));
                state.entry_evicted(evicted, false, Eviction::Clear);
                None
            }
        };
        drop(removed_primed);
    }

    /// Remove all entries from the cache.
    pub fn clear_all(&self) {
        let (old_cache, old_primed) = {
            let mut state_guard = self.inner.lock_state();
            let state = &mut *state_guard;
            state.pending.mark_may_have_dups();
            let had_cache = state.index.cache().is_some_and(|c| !c.is_empty());
            let had_primed = !state.primed.is_empty();
            let (old_cache, old_primed) = if had_cache || had_primed {
                state.cache_mutation_epoch = state.cache_mutation_epoch.wrapping_add(1);
                let old_cache = if had_cache {
                    state.index.cache_mut().map(|c| {
                        let hasher = *c.hasher();
                        std::mem::replace(c, HashMap::with_hasher(hasher))
                    })
                } else {
                    None
                };
                let old_primed = if had_primed {
                    let hasher = *state.primed.hasher();
                    Some(std::mem::replace(
                        &mut state.primed,
                        HashMap::with_hasher(hasher),
                    ))
                } else {
                    None
                };
                (old_cache, old_primed)
            } else {
                (None, None)
            };
            let pending = if self.inner.config.caching {
                state.pending.open_batch_mut()
            } else {
                None
            };
            state
                .batches
                .clear_keeping(pending, state.cache_mutation_epoch);
            (old_cache, old_primed)
        };
        // Drop evicted user keys/values outside the lock so a panicking `Drop`
        // cannot poison `LoaderInner::state` or skip `batches.clear_keeping`.
        drop(old_cache);
        drop(old_primed);
    }

    /// Number of entries currently stored in the cache.
    pub fn cache_len(&self) -> usize {
        let state = self.inner.lock_state();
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
        let state = self.inner.lock_state();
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
            match poll_wave_loop(
                &mut active,
                || self.inner.has_pending.load(Ordering::Acquire),
                |w| {
                    w.push_nested(self.dispatch_once_boxed());
                    true
                },
                cx,
            ) {
                Poll::Ready(total) => Poll::Ready(total),
                Poll::Pending => {
                    waves = active;
                    Poll::Pending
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
            let mut state = self.inner.lock_state();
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
        let observer = self.active_observer();
        let mut guard = DispatchGuard {
            inner: &self.inner,
            keys: &keys,
            batch_id,
            batch: &batch,
            phase: batch_transition(BatchPhase::Queued, BatchEvent::Dispatch).0,
        };
        let batch_ctx = BatchDispatchCtx {
            inner: &self.inner,
            keys: &keys,
            batch_id,
            batch_epoch,
            batch: &batch,
            pending_index: pending_index.as_ref(),
            may_have_dups,
        };

        // Single source of truth: read chunk size directly from `Batch`'s
        // `ChunkLayout`, which was also used to compute `chunk_idx` at park time.
        match batch.chunk_size() {
            Some(chunk_size) if keys.len() > chunk_size => {
                // Box the chunked dispatch future so the non-chunked `dispatch()`
                // state machine stays compact.
                Box::pin(dispatch_chunked(&batch_ctx, chunk_size, observer)).await;
                guard.phase = batch_transition(guard.phase, BatchEvent::Settle).0;
            }
            Some(_) | None => {
                let started = observer.map(|active| {
                    active.batch_start(0, 1, keys.len());
                    (active, Instant::now())
                });
                let result = self.inner.batch_loader.load_batch_output(&keys).await;
                let timed = started.map(|(active, at)| (active, at.elapsed()));
                let counts =
                    resolve_batch(&batch_ctx, PublishTarget::Whole, result, timed.is_some());
                // Settle before invoking `on_batch_end` so a panicking observer
                // never triggers `DispatchGuard::drop` to abort a published batch.
                guard.phase = batch_transition(guard.phase, BatchEvent::Settle).0;
                if let Some((active, elapsed)) = timed {
                    active.batch_end(0, 1, keys.len(), elapsed, counts);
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
        Self::with_config(batch_loader, config).with_observer(observer)
    }

    /// Attach a [`LoaderObserver`] to this handle, replacing any observers
    /// attached to it before.
    ///
    /// The observer sees every batch dispatched through this handle and handles
    /// cloned from it afterwards; see [`LoaderObserver`].
    pub fn with_observer(mut self, observer: impl LoaderObserver) -> Self {
        self.meta_mut().observers =
            Some(ObserverSet::new(TypeId::of::<L>(), observer.into_shared()));
        self
    }

    /// Attach an additional [`LoaderObserver`] to this handle, after any already
    /// attached. A no-op if the same allocation ([`Arc::ptr_eq`]) is already
    /// attached.
    pub fn add_observer(mut self, observer: impl LoaderObserver) -> Self {
        self.attach_observer_in_place(observer.into_shared());
        self
    }

    pub(crate) fn attach_observer_in_place(&mut self, observer: Arc<dyn LoaderObserver>) {
        let meta = self.meta_mut();
        match &mut meta.observers {
            Some(set) => set.insert(observer),
            None => meta.observers = Some(ObserverSet::new(TypeId::of::<L>(), observer)),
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
