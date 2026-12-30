use std::any::{Any, TypeId, type_name};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::{BatchDispatcher, BoxFuture, RequestData};
use artemis_dataloader::{
    BatchEndEvent, BatchLoader, BatchStartEvent, DataLoader, LoaderObserver, LoaderRegistry,
};

use super::app_data::{AppData, lookup, lookup_arc};
use crate::error::{Error, ErrorPolicy};
use crate::join::JoinAllSum;
use crate::loaders::{LoaderFactory, LoaderKey, ScopedLoader};
use crate::scope::{
    LookupSource, RequestScope, ScopeMatch, ServerId, decide_lookup, with_active_scope,
};
use crate::sdl::FnvBuildHasher;

/// Small-table linear scan threshold for loader index lookup on [`Shared`].
const LOADER_HASH_THRESHOLD: usize = 8;

/// Per-request instantiated loaders: stores a single loader inline without an
/// outer `Box<[Box<dyn ScopedLoader>]>` slice allocation.
pub(crate) enum ScopedLoaders {
    Single(Box<dyn ScopedLoader>),
    Many(Box<[Box<dyn ScopedLoader>]>),
}

impl ScopedLoaders {
    #[inline]
    pub(crate) fn get_typed<L: BatchLoader + 'static>(&self, idx: usize) -> Option<DataLoader<L>> {
        let loader: &dyn ScopedLoader = match self {
            Self::Single(l) => {
                if idx != 0 {
                    return None;
                }
                l.as_ref()
            }
            Self::Many(ls) => ls.get(idx)?.as_ref(),
        };
        (loader as &dyn Any)
            .downcast_ref::<DataLoader<L>>()
            .cloned()
    }
}

/// Factory creating an optional per-request [`LoaderObserver`] from request and
/// application data.
pub(crate) type LoaderObserverFactory =
    Box<dyn Fn(LoaderContext<'_>) -> Option<Arc<dyn LoaderObserver>> + Send + Sync>;

struct ServerCompositeObserver(Box<[Arc<dyn LoaderObserver>]>);

impl LoaderObserver for ServerCompositeObserver {
    fn on_batch_start(&self, event: &BatchStartEvent<'_>) {
        for observer in &self.0 {
            observer.on_batch_start(event);
        }
    }

    fn on_batch_end(&self, event: &BatchEndEvent<'_>) {
        for observer in &self.0 {
            observer.on_batch_end(event);
        }
    }

    fn fan_out(&self) -> &[Arc<dyn LoaderObserver>] {
        &self.0
    }
}

/// Combine observers into one, in order, dropping repeats of the same
/// allocation ([`Arc::ptr_eq`]).
fn compose_observers(
    observers: impl IntoIterator<Item = Arc<dyn LoaderObserver>>,
) -> Option<Arc<dyn LoaderObserver>> {
    let mut unique: Vec<Arc<dyn LoaderObserver>> = Vec::new();
    for observer in observers {
        if !unique.iter().any(|seen| Arc::ptr_eq(seen, &observer)) {
            unique.push(observer);
        }
    }
    if unique.len() > 1 {
        Some(Arc::new(ServerCompositeObserver(unique.into_boxed_slice())))
    } else {
        unique.pop()
    }
}

/// Explicit configuration for server-wide and per-request [`LoaderObserver`]s.
pub(crate) enum LoaderObserverConfig {
    /// No observer configured (zero overhead on request creation and dispatch).
    None,
    /// One or more global observers shared across every request.
    Global(Arc<dyn LoaderObserver>),
    /// Per-request observer factories evaluated once when a request scope
    /// initializes, composed after the global observers (if any).
    PerRequest {
        globals: Box<[Arc<dyn LoaderObserver>]>,
        factories: Box<[LoaderObserverFactory]>,
    },
}

impl LoaderObserverConfig {
    pub(crate) fn from_parts(
        globals: Vec<Arc<dyn LoaderObserver>>,
        factories: Vec<LoaderObserverFactory>,
    ) -> Self {
        if factories.is_empty() {
            compose_observers(globals).map_or(Self::None, Self::Global)
        } else {
            Self::PerRequest {
                globals: globals.into_boxed_slice(),
                factories: factories.into_boxed_slice(),
            }
        }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn resolve(
        &self,
        data: &RequestData,
        app: &AppData,
    ) -> Option<Arc<dyn LoaderObserver>> {
        match self {
            Self::None => None,
            Self::Global(observer) => Some(Arc::clone(observer)),
            Self::PerRequest { globals, factories } => {
                let ctx = LoaderContext::new(data, app, None);
                compose_observers(
                    globals
                        .iter()
                        .cloned()
                        .chain(factories.iter().filter_map(|factory| factory(ctx))),
                )
            }
        }
    }
}

/// Request- and application-level context passed to per-request dataloader
/// factories registered with [`crate::ServerBuilder::loader_factory_with_context`]
/// or [`crate::ServerBuilder::loader_factory_named_with_context`].
#[derive(Clone, Copy)]
pub struct LoaderContext<'a> {
    request: &'a RequestData,
    app: &'a AppData,
    observer: Option<&'a Arc<dyn LoaderObserver>>,
}

impl<'a> LoaderContext<'a> {
    #[inline]
    pub(crate) const fn new(
        request: &'a RequestData,
        app: &'a AppData,
        observer: Option<&'a Arc<dyn LoaderObserver>>,
    ) -> Self {
        Self {
            request,
            app,
            observer,
        }
    }

    /// Look up a context value by type (request data shadows application data).
    #[inline]
    pub fn data<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        lookup::<T>(self.request, self.app)
    }

    /// Look up a cloned `Arc<T>` from request or application data (request data
    /// shadows application data).
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        lookup_arc::<T>(self.request, self.app)
    }

    /// Access the raw per-request [`RequestData`] map.
    #[inline]
    pub const fn request_data(&self) -> &'a RequestData {
        self.request
    }

    /// Return the resolved [`LoaderObserver`] for this request scope, if any.
    ///
    /// Loaders returned from [`crate::ServerBuilder`] factories receive this
    /// observer automatically; manually attaching the same [`Arc`] handle is
    /// safely deduplicated via `Arc::ptr_eq`.
    ///
    /// Always `None` inside a
    /// [`loader_observer_factory`](crate::ServerBuilder::loader_observer_factory)
    /// closure, which runs before the scope's observer is resolved.
    #[inline]
    pub fn loader_observer(&self) -> Option<Arc<dyn LoaderObserver>> {
        self.observer.cloned()
    }
}

/// Lookup table for typed dataloaders registered on [`Shared`].
enum TypedLoaderIndex {
    Empty,
    Single(TypeId, usize),
    Small(Box<[(TypeId, usize)]>),
    Map(HashMap<TypeId, usize, FnvBuildHasher>),
}

impl TypedLoaderIndex {
    fn from_entries(entries: Vec<(TypeId, usize)>) -> Self {
        match entries.as_slice() {
            [] => Self::Empty,
            [(id, idx)] => Self::Single(*id, *idx),
            _ if entries.len() > LOADER_HASH_THRESHOLD => {
                let mut map = HashMap::with_capacity_and_hasher(entries.len(), FnvBuildHasher);
                for (id, idx) in entries {
                    map.insert(id, idx);
                }
                Self::Map(map)
            }
            _ => Self::Small(entries.into_boxed_slice()),
        }
    }

    #[inline]
    fn get(&self, id: TypeId) -> Option<usize> {
        match self {
            Self::Empty => None,
            Self::Single(only_id, idx) => (*only_id == id).then_some(*idx),
            Self::Small(entries) => entries
                .iter()
                .find_map(|&(entry_id, idx)| (entry_id == id).then_some(idx)),
            Self::Map(map) => map.get(&id).copied(),
        }
    }
}

/// Lookup table for named dataloaders registered on [`Shared`].
enum NamedLoaderIndex {
    Empty,
    Small(Box<[(String, usize)]>),
    Map(HashMap<String, usize, FnvBuildHasher>),
}

impl NamedLoaderIndex {
    fn from_entries(entries: Vec<(String, usize)>) -> Self {
        if entries.is_empty() {
            Self::Empty
        } else if entries.len() > LOADER_HASH_THRESHOLD {
            let mut map = HashMap::with_capacity_and_hasher(entries.len(), FnvBuildHasher);
            for (name, idx) in entries {
                map.insert(name, idx);
            }
            Self::Map(map)
        } else {
            Self::Small(entries.into_boxed_slice())
        }
    }

    #[inline]
    fn get(&self, name: &str) -> Option<usize> {
        match self {
            Self::Empty => None,
            Self::Small(entries) => entries
                .iter()
                .find_map(|(entry_name, idx)| (entry_name == name).then_some(*idx)),
            Self::Map(map) => map.get(name).copied(),
        }
    }
}

/// State shared by all requests of a server.
pub(crate) struct Shared {
    pub(crate) server_id: ServerId,
    pub(crate) app: AppData,
    pub(crate) policy: ErrorPolicy,
    pub(crate) loaders: Box<[LoaderFactory]>,
    pub(crate) loader_observer: LoaderObserverConfig,
    typed_loaders: TypedLoaderIndex,
    named_loaders: NamedLoaderIndex,
}

impl Shared {
    pub(crate) fn new(
        app: AppData,
        policy: ErrorPolicy,
        loaders: Vec<LoaderFactory>,
        loader_observer: LoaderObserverConfig,
    ) -> Self {
        let mut typed = Vec::new();
        let mut named = Vec::new();
        for (idx, factory) in loaders.iter().enumerate() {
            match &factory.key {
                LoaderKey::Type(id, _) => typed.push((*id, idx)),
                LoaderKey::Named(name) => named.push((name.clone(), idx)),
            }
        }
        Self {
            server_id: ServerId::next(),
            app,
            policy,
            loaders: loaders.into_boxed_slice(),
            loader_observer,
            typed_loaders: TypedLoaderIndex::from_entries(typed),
            named_loaders: NamedLoaderIndex::from_entries(named),
        }
    }

    #[inline]
    fn typed_loader_idx<L>(&self) -> Option<usize>
    where
        L: BatchLoader + 'static,
    {
        self.typed_loaders.get(TypeId::of::<DataLoader<L>>())
    }

    #[inline]
    fn named_loader_idx(&self, name: &str) -> Option<usize> {
        self.named_loaders.get(name)
    }

    /// Fresh per-request loader instances in registration order.
    pub(crate) fn new_scoped_loaders(&self, data: &RequestData) -> ScopedLoaders {
        let observer = self.loader_observer.resolve(data, &self.app);
        let ctx = LoaderContext::new(data, &self.app, observer.as_ref());
        if let [only] = &*self.loaders {
            return ScopedLoaders::Single(only.create(ctx, observer.as_ref()));
        }
        let mut out = Vec::with_capacity(self.loaders.len());
        for factory in &self.loaders {
            out.push(factory.create(ctx, observer.as_ref()));
        }
        ScopedLoaders::Many(out.into_boxed_slice())
    }
}

pub(crate) const INST_STRIPES: usize = 16;

static NEXT_INST_STRIPE: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_INST_STRIPE: usize =
        NEXT_INST_STRIPE.fetch_add(1, Ordering::Relaxed) & (INST_STRIPES - 1);
}

/// Per-thread stripe index for [`crate::server::ServerInner::inst_stripes`].
#[inline]
pub(crate) fn thread_inst_stripe() -> usize {
    THREAD_INST_STRIPE.try_with(|&i| i).unwrap_or(0)
}

impl BatchDispatcher for RequestScope {
    #[inline]
    fn has_pending(&self) -> bool {
        match self.loaders.get() {
            None => false,
            Some(ScopedLoaders::Single(l)) => l.has_pending(),
            Some(ScopedLoaders::Many(loaders)) => loaders.iter().any(|l| l.has_pending()),
        }
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        let loaders = match self.loaders.get() {
            None => return Box::pin(std::future::ready(0)),
            Some(ScopedLoaders::Single(loader)) => {
                return if loader.has_pending() {
                    loader.dispatch_boxed()
                } else {
                    Box::pin(std::future::ready(0))
                };
            }
            Some(ScopedLoaders::Many(loaders)) => loaders,
        };
        let mut first: Option<&dyn ScopedLoader> = None;
        let mut futs: Option<Vec<Option<BoxFuture<'_, usize>>>> = None;
        for loader in loaders {
            if loader.has_pending() {
                if let Some(vec) = &mut futs {
                    vec.push(Some(loader.dispatch_boxed()));
                } else if let Some(prev) = first.take() {
                    let mut vec = Vec::with_capacity(loaders.len());
                    vec.push(Some(prev.dispatch_boxed()));
                    vec.push(Some(loader.dispatch_boxed()));
                    futs = Some(vec);
                } else {
                    first = Some(loader.as_ref());
                }
            }
        }
        if let Some(futs) = futs {
            Box::pin(JoinAllSum::sum(futs))
        } else if let Some(loader) = first {
            // Single pending loader (the common case per GraphQL level): return
            // its dispatch future directly without an extra outer `Box::pin`.
            loader.dispatch_boxed()
        } else {
            Box::pin(std::future::ready(0))
        }
    }

    #[inline]
    fn is_active(&self) -> bool {
        self.loaders.get().is_some()
    }
}

#[cold]
#[inline(never)]
fn missing_loader<L>() -> Error {
    Error::internal_message(format!(
        "no dataloader `{}` is registered (register it with ServerBuilder::loader)",
        type_name::<L>()
    ))
}

#[cold]
#[inline(never)]
fn missing_named_loader<L>(name: &str) -> Error {
    Error::internal_message(format!(
        "no dataloader named \"{name}\" of type `{}` is registered",
        type_name::<L>()
    ))
}

enum ActiveLookup<T> {
    None,
    Ready(Option<T>),
    NeedsInit(Arc<RequestScope>),
}

#[inline]
fn loader_from_scope<L>(
    s: &RequestScope,
    idx: usize,
    shared: &Shared,
    data: &RequestData,
) -> Option<DataLoader<L>>
where
    L: BatchLoader + 'static,
{
    s.loaders(shared, data).get_typed(idx)
}

#[inline]
fn loader_at<L>(data: &RequestData, shared: &Shared, idx: usize) -> Option<DataLoader<L>>
where
    L: BatchLoader + 'static,
{
    // Subscriptions, incremental streams, and TLS-teardown fallback store
    // their scope in `RequestData` (checked first so a subscription event
    // polled inside `Server::execute` always sees its own event scope).
    // Both `RequestData` and `ACTIVE_SCOPE` require a matching `server_id`
    // (`decide_lookup` in `src/scope.rs`), preventing cross-server bleed or
    // uninitialized-scope poisoning.
    let data_scope = data.get::<RequestScope>();
    let data_match = data_scope.map_or(ScopeMatch::Absent, |s| s.match_server(shared.server_id));
    if decide_lookup(data_match, ScopeMatch::Absent) == LookupSource::RequestData {
        return loader_from_scope(data_scope?, idx, shared, data);
    }
    let lookup = with_active_scope(shared.server_id, |active_match, active| {
        if decide_lookup(data_match, active_match) != LookupSource::ActiveTls {
            return ActiveLookup::None;
        }
        let Some(s) = active else {
            return ActiveLookup::None;
        };
        if let Some(loaders) = s.loaders_if_init() {
            // Hot path: loaders already initialized — borrow directly without
            // cloning `Arc<RequestScope>` or holding a RefCell borrow across
            // any user factory closure.
            ActiveLookup::Ready(loaders.get_typed(idx))
        } else {
            ActiveLookup::NeedsInit(Arc::clone(s))
        }
    })
    .unwrap_or(ActiveLookup::None);
    match lookup {
        ActiveLookup::None => None,
        ActiveLookup::Ready(loader) => loader,
        ActiveLookup::NeedsInit(s) => loader_from_scope(&s, idx, shared, data),
    }
}

#[inline]
fn loader_from_registry<L>(data: &RequestData) -> Option<DataLoader<L>>
where
    L: BatchLoader + 'static,
{
    data.get::<LoaderRegistry>()?.get::<L>().cloned()
}

#[inline]
fn named_loader_from_registry<L>(data: &RequestData, name: &str) -> Option<DataLoader<L>>
where
    L: BatchLoader + 'static,
{
    data.get::<LoaderRegistry>()?.get_named::<L>(name).cloned()
}

#[inline]
pub(super) fn loader_of<L>(data: &RequestData, shared: &Shared) -> Result<DataLoader<L>, Error>
where
    L: BatchLoader + 'static,
{
    if let Some(idx) = shared.typed_loader_idx::<L>()
        && let Some(loader) = loader_at(data, shared, idx)
    {
        return Ok(loader);
    }
    loader_from_registry::<L>(data).ok_or_else(missing_loader::<L>)
}

#[inline]
pub(super) fn named_loader_of<L>(
    data: &RequestData,
    shared: &Shared,
    name: &str,
) -> Result<DataLoader<L>, Error>
where
    L: BatchLoader + 'static,
{
    if let Some(idx) = shared.named_loader_idx(name)
        && let Some(loader) = loader_at(data, shared, idx)
    {
        return Ok(loader);
    }
    named_loader_from_registry::<L>(data, name).ok_or_else(|| missing_named_loader::<L>(name))
}
