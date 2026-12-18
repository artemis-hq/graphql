//! Standalone request-scoped [`LoaderRegistry`] for managing heterogeneous [`DataLoader`]s.

use std::any::{Any, TypeId};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::hash::FastHashMap;
use crate::join::{ActiveDispatches, INLINE_JOIN_CAP};
use crate::loader::{BatchLoader, DataLoader, DispatchFuture, Dispatchable};

/// Registries with at most this many loaders scan `loaders` linearly instead of
/// allocating hash maps for `by_type` / `by_name`.
const SMALL_REGISTRY_LIMIT: usize = 8;

trait RegisteredLoader: Dispatchable + Any + Send + Sync {
    fn clear_all(&self);
}

impl<L> RegisteredLoader for DataLoader<L>
where
    L: BatchLoader + 'static,
{
    fn clear_all(&self) {
        DataLoader::clear_all(self);
    }
}

enum RegistryKey {
    Type(TypeId),
    Named(String),
    /// Key was moved into `by_type` / `by_name` once the registry crossed
    /// `SMALL_REGISTRY_LIMIT`.
    Indexed,
}

struct RegistryEntry {
    key: RegistryKey,
    loader: Box<dyn RegisteredLoader>,
}

/// A standalone request-scoped registry of heterogeneous [`DataLoader`] instances.
///
/// Loaders are registered once when constructing the request context (either by
/// their concrete [`BatchLoader`] type `L` or by a string name) and then looked
/// up lock-free via `&self` during execution. Calling [`LoaderRegistry::dispatch_all`]
/// dispatches every loader with pending keys concurrently.
#[derive(Default)]
pub struct LoaderRegistry {
    loaders: Vec<RegistryEntry>,
    by_type: FastHashMap<TypeId, usize>,
    by_name: FastHashMap<String, usize>,
    /// `true` once `loaders.len()` has exceeded [`SMALL_REGISTRY_LIMIT`] and
    /// `by_type` / `by_name` are populated and kept in sync.
    indexed: bool,
}

impl std::fmt::Debug for LoaderRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoaderRegistry")
            .field("len", &self.loaders.len())
            .field("pending_len", &self.pending_len())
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
    fn build_indices(&mut self) {
        self.indexed = true;
        for (idx, entry) in self.loaders.iter_mut().enumerate() {
            match std::mem::replace(&mut entry.key, RegistryKey::Indexed) {
                RegistryKey::Type(type_id) => {
                    self.by_type.insert(type_id, idx);
                }
                RegistryKey::Named(name) => {
                    self.by_name.insert(name, idx);
                }
                RegistryKey::Indexed => {}
            }
        }
    }

    /// Register a [`DataLoader`] keyed by its concrete [`BatchLoader`] type `L`.
    ///
    /// If a loader for the same [`BatchLoader`] type `L` was previously registered
    /// by type, it is replaced.
    /// If the replaced loader was its last handle, keys still queued on it are
    /// aborted (see [`DataLoader`]).
    pub fn register<L>(&mut self, loader: DataLoader<L>) -> &mut Self
    where
        L: BatchLoader + 'static,
    {
        let type_id = TypeId::of::<DataLoader<L>>();
        let existing = if self.indexed {
            self.by_type.get(&type_id).copied()
        } else {
            self.loaders
                .iter()
                .position(|entry| matches!(entry.key, RegistryKey::Type(id) if id == type_id))
        };
        if let Some(idx) = existing {
            self.loaders[idx].loader = Box::new(loader);
        } else {
            let idx = self.loaders.len();
            if self.indexed {
                self.by_type.insert(type_id, idx);
                self.loaders.push(RegistryEntry {
                    key: RegistryKey::Indexed,
                    loader: Box::new(loader),
                });
            } else {
                self.loaders.push(RegistryEntry {
                    key: RegistryKey::Type(type_id),
                    loader: Box::new(loader),
                });
                if self.loaders.len() > SMALL_REGISTRY_LIMIT {
                    self.build_indices();
                }
            }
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
    /// If a loader with the same name was previously registered, it is replaced.
    /// If the replaced loader was its last handle, keys still queued on it are
    /// aborted (see [`DataLoader`]).
    pub fn register_named<L>(&mut self, name: impl Into<String>, loader: DataLoader<L>) -> &mut Self
    where
        L: BatchLoader + 'static,
    {
        let name = name.into();
        let existing = if self.indexed {
            self.by_name.get(&name).copied()
        } else {
            self.loaders
                .iter()
                .position(|entry| matches!(&entry.key, RegistryKey::Named(n) if n == &name))
        };
        if let Some(idx) = existing {
            self.loaders[idx].loader = Box::new(loader);
        } else {
            let idx = self.loaders.len();
            if self.indexed {
                self.by_name.insert(name, idx);
                self.loaders.push(RegistryEntry {
                    key: RegistryKey::Indexed,
                    loader: Box::new(loader),
                });
            } else {
                self.loaders.push(RegistryEntry {
                    key: RegistryKey::Named(name),
                    loader: Box::new(loader),
                });
                if self.loaders.len() > SMALL_REGISTRY_LIMIT {
                    self.build_indices();
                }
            }
        }
        self
    }

    /// Builder-style variant of [`LoaderRegistry::register_named`].
    pub fn loader_named<L>(mut self, name: impl Into<String>, loader: DataLoader<L>) -> Self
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
        let loader = if self.indexed {
            let &idx = self.by_type.get(&type_id)?;
            &self.loaders[idx].loader
        } else {
            &self
                .loaders
                .iter()
                .find(|entry| matches!(entry.key, RegistryKey::Type(id) if id == type_id))?
                .loader
        };
        (loader.as_ref() as &dyn Any).downcast_ref::<DataLoader<L>>()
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
        let loader = if self.indexed {
            let &idx = self.by_name.get(name)?;
            &self.loaders[idx].loader
        } else {
            &self
                .loaders
                .iter()
                .find(|entry| matches!(&entry.key, RegistryKey::Named(n) if n == name))?
                .loader
        };
        (loader.as_ref() as &dyn Any).downcast_ref::<DataLoader<L>>()
    }

    /// Number of registered loaders.
    pub fn len(&self) -> usize {
        self.loaders.len()
    }

    /// Returns `true` if no loaders are registered.
    pub fn is_empty(&self) -> bool {
        self.loaders.is_empty()
    }

    /// Returns `true` if any registered loader has keys queued for dispatch.
    pub fn has_pending(&self) -> bool {
        self.loaders.iter().any(|entry| entry.loader.has_pending())
    }

    /// Total number of queued keys across all registered loaders.
    pub fn pending_len(&self) -> usize {
        self.loaders
            .iter()
            .map(|entry| entry.loader.pending_len())
            .sum()
    }

    /// Clear caches on all registered loaders without removing any loaders from
    /// the registry.
    pub fn clear_caches(&self) {
        for entry in &self.loaders {
            entry.loader.clear_all();
        }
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
        let mut inline: [Option<DispatchFuture<'_>>; INLINE_JOIN_CAP] =
            [const { None }; INLINE_JOIN_CAP];
        let mut inline_count = 0usize;
        let mut spilled: Option<Vec<DispatchFuture<'_>>> = None;

        for entry in &self.loaders {
            if entry.loader.has_pending() {
                let fut = entry.loader.dispatch_boxed();
                if let Some(vec) = &mut spilled {
                    vec.push(fut);
                } else if inline_count < INLINE_JOIN_CAP {
                    inline[inline_count] = Some(fut);
                    inline_count += 1;
                } else {
                    let mut vec = Vec::with_capacity(self.loaders.len());
                    for slot in &mut inline {
                        if let Some(existing) = slot.take() {
                            vec.push(existing);
                        }
                    }
                    vec.push(fut);
                    spilled = Some(vec);
                }
            }
        }

        if let Some(futs) = spilled {
            DispatchAllFuture {
                registry: self,
                active: ActiveDispatches::spilled(futs),
            }
            .await
        } else if inline_count > 0 {
            DispatchAllFuture {
                registry: self,
                active: ActiveDispatches::inline(inline),
            }
            .await
        } else {
            0
        }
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
}

struct DispatchAllFuture<'a> {
    registry: &'a LoaderRegistry,
    active: ActiveDispatches<'a>,
}

impl Future for DispatchAllFuture<'_> {
    type Output = usize;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut saw_empty_wave = false;
        loop {
            let outcome = this.active.poll_pass(cx);
            if !outcome.any_pending {
                return Poll::Ready(this.active.finish());
            }
            if outcome.saw_empty_wave {
                saw_empty_wave = true;
            }
            if outcome.any_progressed {
                continue;
            }

            if !saw_empty_wave {
                let mut spawned_chained = false;
                for entry in &this.registry.loaders {
                    if entry.loader.has_pending() {
                        this.active
                            .push(entry.loader.dispatch_boxed(), this.registry.loaders.len());
                        spawned_chained = true;
                    }
                }
                if spawned_chained {
                    continue;
                }
            } else if this.registry.has_pending() {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }

            return Poll::Pending;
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
