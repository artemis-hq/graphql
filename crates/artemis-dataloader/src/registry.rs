//! Standalone request-scoped [`LoaderRegistry`] for managing heterogeneous [`DataLoader`]s.

use std::any::{Any, TypeId};
use std::borrow::Cow;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use crate::hash::FastHashMap;
use crate::join::{ActiveDispatches, WavePass, WaveSource, run_with_dispatch};
use crate::lifecycle::{WaveAction, WaveEvent, WavePhase, wave_transition};
use crate::loader::{BatchLoader, DataLoader, DispatchFuture, Dispatchable};
use crate::observer::LoaderObserver;

/// Registries with at most this many loaders scan `loaders` linearly instead of
/// allocating hash maps for `by_type` / `by_name`.
const SMALL_REGISTRY_LIMIT: usize = 8;

trait RegisteredLoader: Dispatchable + Any + Send + Sync {
    fn clear_all(&self);
    fn attach_observer(&mut self, observer: Arc<dyn LoaderObserver>, fallback_name: Option<&str>);
}

impl<L> RegisteredLoader for DataLoader<L>
where
    L: BatchLoader + 'static,
{
    fn clear_all(&self) {
        DataLoader::clear_all(self);
    }

    fn attach_observer(&mut self, observer: Arc<dyn LoaderObserver>, fallback_name: Option<&str>) {
        self.attach_observer_in_place(observer);
        if let Some(name) = fallback_name {
            self.set_registered_name(name);
        }
    }
}

enum SmallKey {
    Type(TypeId),
    Named(Cow<'static, str>),
}

struct SmallEntry {
    key: SmallKey,
    loader: Box<dyn RegisteredLoader>,
}

struct IndexedRegistry {
    loaders: Vec<Box<dyn RegisteredLoader>>,
    by_type: FastHashMap<TypeId, usize>,
    by_name: FastHashMap<Cow<'static, str>, usize>,
}

enum RegistryStorage {
    /// Up to [`SMALL_REGISTRY_LIMIT`] loaders: linear scan, zero hash map overhead.
    Small(Vec<SmallEntry>),
    /// More than [`SMALL_REGISTRY_LIMIT`] loaders: O(1) lookup via hash indices.
    Indexed(Box<IndexedRegistry>),
}

impl Default for RegistryStorage {
    fn default() -> Self {
        Self::Small(Vec::new())
    }
}

/// A standalone request-scoped registry of heterogeneous [`DataLoader`] instances.
///
/// Loaders are registered once when constructing the request context (either by
/// their concrete [`BatchLoader`] type `L` or by a string name) and then looked
/// up lock-free via `&self` during execution. Calling [`LoaderRegistry::dispatch_all`]
/// dispatches every loader with pending keys concurrently.
#[derive(Default)]
pub struct LoaderRegistry {
    storage: RegistryStorage,
    /// Attached to every loader, in order; free of duplicate allocations.
    observers: Vec<Arc<dyn LoaderObserver>>,
}

impl std::fmt::Debug for LoaderRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoaderRegistry")
            .field("len", &self.len())
            .field("pending_len", &self.pending_len())
            .field("observed", &!self.observers.is_empty())
            .finish_non_exhaustive()
    }
}

impl LoaderRegistry {
    /// Create an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    #[cold]
    #[inline(never)]
    fn promote_to_indexed(&mut self) {
        let RegistryStorage::Small(entries) =
            std::mem::replace(&mut self.storage, RegistryStorage::Small(Vec::new()))
        else {
            unreachable!("promote_to_indexed only called from Small");
        };
        let mut loaders = Vec::with_capacity(entries.len());
        let mut by_type = FastHashMap::default();
        let mut by_name = FastHashMap::default();
        for (idx, entry) in entries.into_iter().enumerate() {
            match entry.key {
                SmallKey::Type(type_id) => {
                    by_type.insert(type_id, idx);
                }
                SmallKey::Named(name) => {
                    by_name.insert(name, idx);
                }
            }
            loaders.push(entry.loader);
        }
        self.storage = RegistryStorage::Indexed(Box::new(IndexedRegistry {
            loaders,
            by_type,
            by_name,
        }));
    }

    #[inline]
    fn for_each_loader(&self, mut f: impl FnMut(&dyn RegisteredLoader)) {
        match &self.storage {
            RegistryStorage::Small(entries) => {
                for entry in entries {
                    f(entry.loader.as_ref());
                }
            }
            RegistryStorage::Indexed(indexed) => {
                for loader in &indexed.loaders {
                    f(loader.as_ref());
                }
            }
        }
    }

    /// Attach a [`LoaderObserver`] to every loader currently in this registry
    /// and to any loader registered afterwards.
    ///
    /// It sees the batches this registry dispatches. Other handles to the same
    /// loaders are not affected, so nothing outlives the registry.
    ///
    /// Named loaders report their registered name unless overridden earlier via
    /// [`DataLoader::with_name`]. Calling this multiple times composes observers
    /// in registration order, deduplicating identical [`Arc`] handles.
    pub fn with_observer(mut self, observer: impl LoaderObserver) -> Self {
        let shared = observer.into_shared();
        if self.observers.iter().any(|o| Arc::ptr_eq(o, &shared)) {
            return self;
        }
        match &mut self.storage {
            RegistryStorage::Small(entries) => {
                for entry in entries {
                    let fallback_name = match &entry.key {
                        SmallKey::Type(_) => None,
                        SmallKey::Named(name) => Some(name.as_ref()),
                    };
                    entry
                        .loader
                        .attach_observer(Arc::clone(&shared), fallback_name);
                }
            }
            RegistryStorage::Indexed(indexed) => {
                for &idx in indexed.by_type.values() {
                    indexed.loaders[idx].attach_observer(Arc::clone(&shared), None);
                }
                for (name, &idx) in &indexed.by_name {
                    indexed.loaders[idx].attach_observer(Arc::clone(&shared), Some(name.as_ref()));
                }
            }
        }
        self.observers.push(shared);
        self
    }

    /// Register a [`DataLoader`] keyed by its concrete [`BatchLoader`] type `L`.
    ///
    /// If a loader for the same [`BatchLoader`] type `L` was previously registered
    /// by type, it is replaced.
    /// If the replaced loader was its last handle, keys still queued on it are
    /// aborted (see [`DataLoader`]).
    pub fn register<L>(&mut self, mut loader: DataLoader<L>) -> &mut Self
    where
        L: BatchLoader + 'static,
    {
        for obs in &self.observers {
            loader.attach_observer_in_place(Arc::clone(obs));
        }
        let type_id = TypeId::of::<DataLoader<L>>();
        let should_promote = match &mut self.storage {
            RegistryStorage::Small(entries) => {
                if let Some(entry) = entries
                    .iter_mut()
                    .find(|entry| matches!(entry.key, SmallKey::Type(id) if id == type_id))
                {
                    entry.loader = Box::new(loader);
                    false
                } else {
                    entries.push(SmallEntry {
                        key: SmallKey::Type(type_id),
                        loader: Box::new(loader),
                    });
                    entries.len() > SMALL_REGISTRY_LIMIT
                }
            }
            RegistryStorage::Indexed(indexed) => {
                if let Some(&idx) = indexed.by_type.get(&type_id) {
                    indexed.loaders[idx] = Box::new(loader);
                } else {
                    let idx = indexed.loaders.len();
                    indexed.by_type.insert(type_id, idx);
                    indexed.loaders.push(Box::new(loader));
                }
                false
            }
        };
        if should_promote {
            self.promote_to_indexed();
        }
        self
    }

    /// Builder-style variant of [`LoaderRegistry::register`].
    pub fn loader<L>(mut self, loader: DataLoader<L>) -> Self
    where
        L: BatchLoader + 'static,
    {
        self.register(loader);
        self
    }

    /// Register a [`DataLoader`] under a string name (useful when registering
    /// multiple loaders sharing the same [`BatchLoader`] type `L`).
    ///
    /// Accepts static `&'static str` slices without heap allocation as well as
    /// owned `String`s via `Into<Cow<'static, str>>`.
    ///
    /// If a loader with the same name was previously registered, it is replaced.
    /// If the replaced loader was its last handle, keys still queued on it are
    /// aborted (see [`DataLoader`]).
    pub fn register_named<L>(
        &mut self,
        name: impl Into<Cow<'static, str>>,
        mut loader: DataLoader<L>,
    ) -> &mut Self
    where
        L: BatchLoader + 'static,
    {
        let name = name.into();
        for obs in &self.observers {
            loader.attach_observer_in_place(Arc::clone(obs));
        }
        loader.set_registered_name(name.as_ref());
        let should_promote = match &mut self.storage {
            RegistryStorage::Small(entries) => {
                if let Some(entry) = entries
                    .iter_mut()
                    .find(|entry| matches!(&entry.key, SmallKey::Named(n) if *n == name))
                {
                    entry.loader = Box::new(loader);
                    false
                } else {
                    entries.push(SmallEntry {
                        key: SmallKey::Named(name),
                        loader: Box::new(loader),
                    });
                    entries.len() > SMALL_REGISTRY_LIMIT
                }
            }
            RegistryStorage::Indexed(indexed) => {
                if let Some(&idx) = indexed.by_name.get(name.as_ref()) {
                    indexed.loaders[idx] = Box::new(loader);
                } else {
                    let idx = indexed.loaders.len();
                    indexed.by_name.insert(name, idx);
                    indexed.loaders.push(Box::new(loader));
                }
                false
            }
        };
        if should_promote {
            self.promote_to_indexed();
        }
        self
    }

    /// Builder-style variant of [`LoaderRegistry::register_named`].
    pub fn loader_named<L>(
        mut self,
        name: impl Into<Cow<'static, str>>,
        loader: DataLoader<L>,
    ) -> Self
    where
        L: BatchLoader + 'static,
    {
        self.register_named(name, loader);
        self
    }

    /// Look up a loader registered by [`BatchLoader`] type `L`.
    #[inline]
    pub fn get<L>(&self) -> Option<&DataLoader<L>>
    where
        L: BatchLoader + 'static,
    {
        let type_id = TypeId::of::<DataLoader<L>>();
        let loader: &dyn RegisteredLoader = match &self.storage {
            RegistryStorage::Small(entries) => entries
                .iter()
                .find(|entry| matches!(entry.key, SmallKey::Type(id) if id == type_id))?
                .loader
                .as_ref(),
            RegistryStorage::Indexed(indexed) => {
                let &idx = indexed.by_type.get(&type_id)?;
                indexed.loaders[idx].as_ref()
            }
        };
        (loader as &dyn Any).downcast_ref::<DataLoader<L>>()
    }

    /// Look up a loader registered by name, downcasting to `DataLoader<L>`.
    ///
    /// Returns `None` if no loader is registered under `name` or if the
    /// [`BatchLoader`] type does not match.
    #[inline]
    pub fn get_named<L>(&self, name: &str) -> Option<&DataLoader<L>>
    where
        L: BatchLoader + 'static,
    {
        let loader: &dyn RegisteredLoader = match &self.storage {
            RegistryStorage::Small(entries) => entries
                .iter()
                .find(|entry| matches!(&entry.key, SmallKey::Named(n) if n == name))?
                .loader
                .as_ref(),
            RegistryStorage::Indexed(indexed) => {
                let &idx = indexed.by_name.get(name)?;
                indexed.loaders[idx].as_ref()
            }
        };
        (loader as &dyn Any).downcast_ref::<DataLoader<L>>()
    }

    /// Number of registered loaders.
    pub fn len(&self) -> usize {
        match &self.storage {
            RegistryStorage::Small(entries) => entries.len(),
            RegistryStorage::Indexed(indexed) => indexed.loaders.len(),
        }
    }

    /// Returns `true` if no loaders are registered.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns `true` if any registered loader has keys queued for dispatch.
    pub fn has_pending(&self) -> bool {
        match &self.storage {
            RegistryStorage::Small(entries) => {
                entries.iter().any(|entry| entry.loader.has_pending())
            }
            RegistryStorage::Indexed(indexed) => {
                indexed.loaders.iter().any(|loader| loader.has_pending())
            }
        }
    }

    /// Total number of queued keys across all registered loaders.
    pub fn pending_len(&self) -> usize {
        let mut total = 0usize;
        self.for_each_loader(|loader| total += loader.pending_len());
        total
    }

    /// Clear caches on all registered loaders without removing any loaders from
    /// the registry.
    pub fn clear_caches(&self) {
        self.for_each_loader(RegisteredLoader::clear_all);
    }

    fn spawn_pending_into<'a>(&'a self, active: &mut ActiveDispatches<'a>) -> bool {
        let spill_cap = self.len();
        let mut spawned = false;
        match &self.storage {
            RegistryStorage::Small(entries) => {
                for entry in entries {
                    if entry.loader.has_pending() {
                        active.push(entry.loader.dispatch_boxed(), spill_cap);
                        spawned = true;
                    }
                }
            }
            RegistryStorage::Indexed(indexed) => {
                for loader in &indexed.loaders {
                    if loader.has_pending() {
                        active.push(loader.dispatch_boxed(), spill_cap);
                        spawned = true;
                    }
                }
            }
        }
        spawned
    }

    fn collect_pending<'a>(&'a self) -> Option<ActiveDispatches<'a>> {
        let spill_cap = self.len();
        let mut active: Option<ActiveDispatches<'a>> = None;
        let mut push = |loader: &'a dyn RegisteredLoader| {
            if loader.has_pending() {
                let fut = loader.dispatch_boxed();
                match &mut active {
                    Some(existing) => existing.push(fut, spill_cap),
                    None => active = Some(ActiveDispatches::single(fut)),
                }
            }
        };
        match &self.storage {
            RegistryStorage::Small(entries) => {
                for entry in entries {
                    push(entry.loader.as_ref());
                }
            }
            RegistryStorage::Indexed(indexed) => {
                for loader in &indexed.loaders {
                    push(loader.as_ref());
                }
            }
        }
        active
    }

    /// Dispatch a single wave across all registered loaders that currently have
    /// pending keys, automatically driving any chained or re-entrant loads
    /// awaited inside an active [`BatchLoader::load_batch`] future.
    ///
    /// Pending loaders are dispatched concurrently. If an active `load_batch`
    /// future yields while waiting on another registered loader (or on an
    /// uncached re-entrant load against itself), `dispatch_all` spawns and
    /// polls the downstream loader wave concurrently until all active waves
    /// settle, coalescing keys queued across sibling loaders or chunks.
    ///
    /// Returns the total number of queued keys dispatched across the initial
    /// wave and any awaited chained waves (`0` if nothing was pending).
    ///
    /// Non-awaited ("fire-and-forget") loads queued before a `load_batch`
    /// returns remain pending for a subsequent `dispatch_all` call or
    /// [`LoaderRegistry::dispatch_until_empty`].
    pub async fn dispatch_all(&self) -> usize {
        let Some(active) = self.collect_pending() else {
            return 0;
        };
        DispatchAllFuture {
            registry: self,
            active,
        }
        .await
    }

    /// Repeatedly call [`LoaderRegistry::dispatch_all`] until no registered loader
    /// has any remaining pending keys.
    ///
    /// Useful when a batch loader triggers non-awaited secondary loads against
    /// another registered loader; awaited chained loads also complete inside
    /// [`LoaderRegistry::dispatch_all`] itself. Returns the total number of
    /// keys dispatched across all waves.
    pub async fn dispatch_until_empty(&self) -> usize {
        let mut total = 0;
        loop {
            let dispatched = self.dispatch_all().await;
            if dispatched == 0 {
                break;
            }
            total += dispatched;
        }
        total
    }

    /// Poll `fut` to completion, automatically driving [`Self::dispatch_all`]
    /// waves whenever `fut` yields `Pending` while any registered loader has
    /// queued keys.
    ///
    /// `fut` is always polled first so synchronous sibling loads across one or
    /// more registered loaders coalesce into the same wave before dispatching.
    /// Active waves and `fut` are driven concurrently so multi-wave chains,
    /// cross-loader chains, and heterogeneous loaders complete cleanly.
    ///
    /// Useful for standalone tests, CLI tools, and non-GraphQL callers that
    /// want executor-style wave coalescing without `artemis-core`.
    pub async fn run_with_dispatch<F: Future>(&self, fut: F) -> F::Output {
        run_with_dispatch(self, fut).await
    }
}

impl WaveSource for LoaderRegistry {
    fn has_pending(&self) -> bool {
        LoaderRegistry::has_pending(self)
    }

    fn collect_pending(&self) -> Option<ActiveDispatches<'_>> {
        LoaderRegistry::collect_pending(self)
    }

    fn spawn_pending_into<'a>(&'a self, active: &mut ActiveDispatches<'a>) -> bool {
        LoaderRegistry::spawn_pending_into(self, active)
    }
}

struct DispatchAllFuture<'a> {
    registry: &'a LoaderRegistry,
    active: ActiveDispatches<'a>,
}

impl Future for DispatchAllFuture<'_> {
    type Output = usize;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let (mut phase, mut action) =
            wave_transition(WavePhase::Polling, WaveEvent::PollEntered).expect("valid PollEntered");
        loop {
            match action {
                WaveAction::PollPass => match this.active.poll_pass(cx) {
                    WavePass::AllDone(total) => {
                        let (next, act) = wave_transition(phase, WaveEvent::PassAllDone)
                            .expect("valid PassAllDone");
                        debug_assert_eq!((next, act), (WavePhase::Done, WaveAction::ReturnReady));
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
                        (phase, action) =
                            wave_transition(phase, WaveEvent::PassQuiet).expect("valid PassQuiet");
                    }
                },
                WaveAction::CheckPending => {
                    let event = if this.registry.has_pending() {
                        WaveEvent::PendingKeys
                    } else {
                        WaveEvent::NoPendingKeys
                    };
                    (phase, action) =
                        wave_transition(phase, event).expect("valid CheckPending transition");
                }
                WaveAction::SpawnChained => {
                    if this.registry.spawn_pending_into(&mut this.active) {
                        action = WaveAction::PollPass;
                    } else {
                        // Another task drained the pending keys between CheckPending and spawn.
                        return Poll::Pending;
                    }
                }
                WaveAction::YieldAndWake => {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                WaveAction::ReturnPending => return Poll::Pending,
                WaveAction::ReturnReady => {
                    unreachable!("ReturnReady handled directly on WavePass::AllDone")
                }
            }
        }
    }
}

impl Dispatchable for LoaderRegistry {
    fn has_pending(&self) -> bool {
        LoaderRegistry::has_pending(self)
    }

    fn pending_len(&self) -> usize {
        LoaderRegistry::pending_len(self)
    }

    fn dispatch_boxed(&self) -> DispatchFuture<'_> {
        Box::pin(self.dispatch_all())
    }
}
