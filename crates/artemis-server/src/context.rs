//! Request context and dependency injection.
//!
//! Two kinds of injected values exist:
//!
//! - **application data**, registered once with
//!   [`crate::ServerBuilder::app_data`] and shared by every request
//!   (database pools, clients, configuration);
//! - **request data**, attached to each [`crate::Request`] with
//!   [`crate::Request::data`] by whoever receives the request (the HTTP
//!   transport, a test) — the authenticated user, request headers, a
//!   tenant id.
//!
//! Both are looked up by Rust type from a resolver's [`Ctx`] (or an entity
//! resolver's [`EntityCtx`]); request data shadows application data of the
//! same type. Dataloaders registered on the builder are created fresh for
//! every request and reached with [`Ctx::loader`].
//!
//! Nothing here knows about HTTP: a transport turns its request into a
//! [`crate::Request`] and puts whatever it extracted into request data.

use std::any::{Any, TypeId, type_name};
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use artemis_core::{
    BatchDispatcher, BoxFuture, CacheHint, Cancellation, FieldDef, LocalContext, ObjectType,
    OrderedMap, OwnedResolveContext, PathSegment, RequestData, ResolveContext,
    ResponseHeadersHandle, Schema, SelectionSetLookahead, Value,
};
use artemis_dataloader::{
    BatchEndEvent, BatchLoader, BatchStartEvent, DataLoader, LoaderObserver, LoaderRegistry,
    TryBatchLoader, TryLoader,
};
use artemis_federation::EntityContext;
use artemis_parser as ast;

use crate::error::{Error, ErrorPolicy};
use crate::join::{JoinAction, JoinEvent, JoinPhase, join_transition};
use crate::loaders::{LoaderFactory, LoaderKey, ScopedLoader};
use crate::scope::{
    LookupSource, RequestScope, ScopeMatch, ServerId, decide_lookup, with_active_scope,
};
use crate::sdl::FnvBuildHasher;
use crate::value::{FromValue, FromValueRef};

/// Small-table linear scan threshold for loader index lookup on [`Shared`].
const LOADER_HASH_THRESHOLD: usize = 8;

/// Small-table linear scan threshold for `AppData::Many` lookup (matching
/// `artemis_core::map::INDEX_THRESHOLD`).
const APP_DATA_INDEX_THRESHOLD: usize = 12;

enum FoundAppEntry<'a> {
    Direct(&'a Arc<dyn Any + Send + Sync>),
    WrappedArc(&'a Arc<dyn Any + Send + Sync>),
}

/// Immutable application-level DI storage on [`Shared`].
///
/// The common cases (zero or one `app_data` value) avoid `OrderedMap`'s heap
/// `Vec` allocation at startup and avoid a pointer chase + redundant `TypeId`
/// comparison on every [`Ctx::data`] call. `Many` is `Arc`-wrapped so cloning
/// the application data into a [`ContextData`] is a single refcount bump with
/// no heap allocation, whatever the number of entries.
#[derive(Default, Clone)]
pub(crate) enum AppData {
    #[default]
    Empty,
    One(TypeId, Arc<dyn Any + Send + Sync>),
    Many(Arc<OrderedMap<TypeId, Arc<dyn Any + Send + Sync>>>),
}

impl AppData {
    pub(crate) fn insert_arc<T: Send + Sync + 'static>(&mut self, value: Arc<T>) {
        let id = TypeId::of::<T>();
        match self {
            Self::Empty => *self = Self::One(id, value),
            Self::One(prev_id, prev) if *prev_id == id => *prev = value,
            Self::One(_, _) => {
                let Self::One(prev_id, prev) = std::mem::replace(self, Self::Empty) else {
                    unreachable!();
                };
                let mut entries = OrderedMap::with_capacity(2);
                entries.insert(prev_id, prev);
                entries.insert(id, value);
                *self = Self::Many(Arc::new(entries));
            }
            Self::Many(entries) => {
                Arc::make_mut(entries).insert(id, value);
            }
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_, _) => 1,
            Self::Many(entries) => entries.len(),
        }
    }

    #[inline]
    fn find_entry(&self, direct_id: TypeId, arc_id: TypeId) -> Option<FoundAppEntry<'_>> {
        match self {
            Self::Empty => None,
            Self::One(id, arc) => {
                if *id == direct_id {
                    Some(FoundAppEntry::Direct(arc))
                } else if *id == arc_id {
                    Some(FoundAppEntry::WrappedArc(arc))
                } else {
                    None
                }
            }
            Self::Many(entries) => Self::find_in_many(entries, direct_id, arc_id),
        }
    }

    #[inline(never)]
    fn find_in_many(
        entries: &OrderedMap<TypeId, Arc<dyn Any + Send + Sync>>,
        direct_id: TypeId,
        arc_id: TypeId,
    ) -> Option<FoundAppEntry<'_>> {
        if entries.len() <= APP_DATA_INDEX_THRESHOLD
            && let Some(slice) = entries.try_as_slice()
        {
            let mut wrapped = None;
            for (k, v) in slice {
                if *k == direct_id {
                    return Some(FoundAppEntry::Direct(v));
                }
                if *k == arc_id {
                    wrapped = Some(v);
                }
            }
            return wrapped.map(FoundAppEntry::WrappedArc);
        }
        if let Some(entry) = entries.get(&direct_id) {
            return Some(FoundAppEntry::Direct(entry));
        }
        entries.get(&arc_id).map(FoundAppEntry::WrappedArc)
    }

    #[inline]
    pub(crate) fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        match self.find_entry(TypeId::of::<T>(), TypeId::of::<Arc<T>>())? {
            FoundAppEntry::Direct(arc) => arc.downcast_ref::<T>(),
            FoundAppEntry::WrappedArc(arc) => arc.downcast_ref::<Arc<T>>().map(Arc::as_ref),
        }
    }

    #[inline]
    pub(crate) fn get_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        match self.find_entry(TypeId::of::<T>(), TypeId::of::<Arc<T>>())? {
            FoundAppEntry::Direct(arc) => Arc::clone(arc).downcast::<T>().ok(),
            FoundAppEntry::WrappedArc(arc) => arc.downcast_ref::<Arc<T>>().map(Arc::clone),
        }
    }
}

/// Per-request instantiated loaders: stores a single loader inline without an
/// outer `Box<[Box<dyn ScopedLoader>]>` slice allocation.
pub(crate) enum ScopedLoaders {
    Single(Box<dyn ScopedLoader>),
    Many(Box<[Box<dyn ScopedLoader>]>),
}

impl ScopedLoaders {
    #[inline]
    fn get_typed<L: BatchLoader + 'static>(&self, idx: usize) -> Option<DataLoader<L>> {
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

/// State shared by all requests of a server.
pub(crate) struct Shared {
    pub(crate) server_id: ServerId,
    pub(crate) app: AppData,
    pub(crate) policy: ErrorPolicy,
    pub(crate) loaders: Box<[LoaderFactory]>,
    pub(crate) loader_observer: LoaderObserverConfig,
    /// `Some(TypeId::of::<DataLoader<L>>())` when the server registered
    /// exactly one loader and it is typed (not named), letting [`loader_of`]
    /// skip the `typed_loaders` heap slice and hash map check.
    single_typed_loader: Option<TypeId>,
    /// Precomputed `(TypeId, slot_idx)` entries for typed loaders (built once
    /// at startup so requests never allocate a `TypeId` map or hash per lookup
    /// when a server has <= 8 typed loaders).
    typed_loaders: Box<[(TypeId, usize)]>,
    typed_loader_map: Option<HashMap<TypeId, usize, FnvBuildHasher>>,
    /// Precomputed `(name, slot_idx)` entries for named loaders (built once at
    /// startup so requests never clone loader names or allocate a `by_name` map).
    named_loaders: Box<[(String, usize)]>,
    named_loader_map: Option<HashMap<String, usize, FnvBuildHasher>>,
}

impl Shared {
    pub(crate) fn new(
        app: AppData,
        policy: ErrorPolicy,
        loaders: Vec<LoaderFactory>,
        loader_observer: LoaderObserverConfig,
    ) -> Self {
        let single_typed_loader = match loaders.as_slice() {
            [only] => match only.key {
                LoaderKey::Type(id, _) => Some(id),
                LoaderKey::Named(_) => None,
            },
            _ => None,
        };
        let mut typed = Vec::new();
        let mut named = Vec::new();
        for (idx, factory) in loaders.iter().enumerate() {
            match &factory.key {
                LoaderKey::Type(id, _) => typed.push((*id, idx)),
                LoaderKey::Named(name) => named.push((name.clone(), idx)),
            }
        }
        let typed_loader_map = (typed.len() > LOADER_HASH_THRESHOLD).then(|| {
            let mut m = HashMap::with_capacity_and_hasher(typed.len(), FnvBuildHasher);
            for &(id, idx) in &typed {
                m.insert(id, idx);
            }
            m
        });
        let named_loader_map = (named.len() > LOADER_HASH_THRESHOLD).then(|| {
            let mut m = HashMap::with_capacity_and_hasher(named.len(), FnvBuildHasher);
            for (name, idx) in &named {
                m.insert(name.clone(), *idx);
            }
            m
        });
        Self {
            server_id: ServerId::next(),
            app,
            policy,
            loaders: loaders.into_boxed_slice(),
            loader_observer,
            single_typed_loader,
            typed_loaders: typed.into_boxed_slice(),
            typed_loader_map,
            named_loaders: named.into_boxed_slice(),
            named_loader_map,
        }
    }

    #[inline]
    fn typed_loader_idx<L>(&self) -> Option<usize>
    where
        L: BatchLoader + 'static,
    {
        let id = TypeId::of::<DataLoader<L>>();
        if let Some(map) = &self.typed_loader_map {
            return map.get(&id).copied();
        }
        for &(entry_id, idx) in &self.typed_loaders {
            if entry_id == id {
                return Some(idx);
            }
        }
        None
    }

    #[inline]
    fn named_loader_idx(&self, name: &str) -> Option<usize> {
        if let Some(map) = &self.named_loader_map {
            return map.get(name).copied();
        }
        for (entry_name, idx) in &self.named_loaders {
            if entry_name == name {
                return Some(*idx);
            }
        }
        None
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

static EMPTY_EXTENSIONS: OrderedMap<String, Value> = OrderedMap::new();

/// Polls multiple concurrent loader dispatch futures to completion and sums
/// their dispatched key counts.
///
/// Governed by [`join_transition`](crate::join::join_transition) and
/// model-checked by `spec/JoinAllFutures.tla`. `Running` is moved out via
/// `std::mem::replace(this, Self::Completed)` before polling so any panic
/// unwinds with `self` already `Completed` and immediately drops every sibling
/// `DispatchFuture` / `DispatchGuard`.
enum JoinAllSum<'a> {
    Running {
        futs: Vec<Option<BoxFuture<'a, usize>>>,
        total: usize,
    },
    Completed,
}

impl<'a> JoinAllSum<'a> {
    #[inline]
    const fn new(futs: Vec<Option<BoxFuture<'a, usize>>>) -> Self {
        Self::Running { futs, total: 0 }
    }

    #[inline]
    const fn phase(&self) -> JoinPhase {
        match self {
            Self::Running { .. } => JoinPhase::Running,
            Self::Completed => JoinPhase::Completed,
        }
    }
}

impl Future for JoinAllSum<'_> {
    type Output = usize;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        // Move `Running` out before polling: if any loader dispatch panics and
        // the caller catches the unwind, `this` is already `Completed` and all
        // sibling `DispatchFuture`s drop immediately during unwind.
        let mut prev = std::mem::replace(this, Self::Completed);
        let Some((phase, action)) = join_transition(prev.phase(), JoinEvent::PollEntered) else {
            unreachable!("JoinAllSum::poll invalid phase on PollEntered");
        };
        match action {
            JoinAction::Trap => panic!("JoinAllSum polled after completion"),
            JoinAction::PollSlots => {
                let Self::Running { futs, total } = &mut prev else {
                    unreachable!("PollSlots requires Running state");
                };
                let mut pending = false;
                for slot in futs.iter_mut() {
                    if let Some(fut) = slot {
                        match fut.as_mut().poll(cx) {
                            Poll::Ready(n) => {
                                *total = total.saturating_add(n);
                                *slot = None;
                            }
                            Poll::Pending => pending = true,
                        }
                    }
                }
                let event = if pending {
                    JoinEvent::PassPending
                } else {
                    JoinEvent::PassAllReady
                };
                let Some((next_phase, next_action)) = join_transition(phase, event) else {
                    unreachable!("JoinAllSum::poll invalid pass outcome");
                };
                match next_action {
                    JoinAction::RestorePending => {
                        *this = prev;
                        debug_assert_eq!(this.phase(), next_phase);
                        Poll::Pending
                    }
                    JoinAction::FinishReady => {
                        let out = *total;
                        // `this` is already `Self::Completed`; drop `prev` to free `futs`.
                        drop(prev);
                        debug_assert_eq!(this.phase(), next_phase);
                        Poll::Ready(out)
                    }
                    JoinAction::PollSlots
                    | JoinAction::UnwindCompleted
                    | JoinAction::Dispose
                    | JoinAction::Trap => unreachable!("unexpected action after PollSlots"),
                }
            }
            JoinAction::RestorePending
            | JoinAction::FinishReady
            | JoinAction::UnwindCompleted
            | JoinAction::Dispose => unreachable!("unexpected action on PollEntered"),
        }
    }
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
            Box::pin(JoinAllSum::new(futs))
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

#[inline]
fn scope(data: &RequestData) -> Option<&RequestScope> {
    data.get::<RequestScope>()
}

#[inline]
fn lookup<'a, T: Send + Sync + 'static>(data: &'a RequestData, app: &'a AppData) -> Option<&'a T> {
    data.get::<T>().or_else(|| app.get::<T>())
}

#[inline]
fn lookup_arc<T: Send + Sync + 'static>(data: &RequestData, app: &AppData) -> Option<Arc<T>> {
    data.get_arc::<T>().or_else(|| app.get_arc::<T>())
}

#[cold]
#[inline(never)]
fn missing_data<T>() -> Error {
    let name = type_name::<T>();
    let arc_prefix = type_name::<Arc<()>>()
        .strip_suffix("()>")
        .unwrap_or("alloc::sync::Arc<");
    if name.starts_with(arc_prefix) && name.ends_with('>') {
        return Error::internal_message(format!(
            "no context value of type `{name}` was provided: values registered with \
             ServerBuilder::app_data / app_data_arc or Request::data / data_arc are keyed \
             by the inner type `T`, not `Arc<T>` — call `ctx.data::<T>()` to borrow `&T` \
             or `ctx.data_arc::<T>()` to clone `Arc<T>`"
        ));
    }
    Error::internal_message(format!(
        "no context value of type `{name}` was provided (register it with \
         ServerBuilder::app_data / app_data_arc or attach it with Request::data / \
         Request::data_arc)"
    ))
}

#[cold]
#[inline(never)]
fn missing_local<T>() -> Error {
    Error::internal_message(format!(
        "no local context value of type `{}` was provided by an ancestor field or request \
         (attach it with WithLocal::new or Request::local)",
        type_name::<T>()
    ))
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

#[cold]
#[inline(never)]
fn missing_parent_field(parent_type: &str, field: &str, name: &str) -> Error {
    Error::internal_message(format!(
        "parent of {parent_type}.{field} has no field \"{name}\""
    ))
}

#[cold]
#[inline(never)]
fn wrong_parent_type<T>(parent_type: &str, field: &str, actual: &Value) -> Error {
    let got = match actual {
        Value::Typed(obj) => format!("typed object `{}`", obj.type_name()),
        Value::Object(_) => "raw GraphQL object `Value::Object`".to_owned(),
        Value::Null => "null".to_owned(),
        _ => "non-object value".to_owned(),
    };
    Error::internal_message(format!(
        "parent of {parent_type}.{field} is not `{}` (got {got})",
        type_name::<T>()
    ))
}

#[cold]
#[inline(never)]
fn missing_parent_field_inner(inner: &CtxInner<'_>, name: &str) -> Error {
    missing_parent_field(&inner.parent_type().name, &inner.field_def().name, name)
}

#[cold]
#[inline(never)]
fn wrong_parent_type_inner<T>(inner: &CtxInner<'_>) -> Error {
    wrong_parent_type::<T>(
        &inner.parent_type().name,
        &inner.field_def().name,
        inner.parent(),
    )
}

#[cold]
#[inline(never)]
fn bad_arg_value(name: &str, e: &Error) -> Error {
    Error::new(format!("argument \"{name}\": {e}")).with_code(crate::error::codes::BAD_USER_INPUT)
}

#[cold]
#[inline(never)]
fn missing_arg(name: &str) -> Error {
    Error::new(format!("missing argument \"{name}\""))
        .with_code(crate::error::codes::BAD_USER_INPUT)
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
    let data_scope = scope(data);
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
fn loader_of<L>(data: &RequestData, shared: &Shared) -> Result<DataLoader<L>, Error>
where
    L: BatchLoader + 'static,
{
    let idx = if let Some(only_id) = shared.single_typed_loader {
        (only_id == TypeId::of::<DataLoader<L>>()).then_some(0)
    } else {
        shared.typed_loader_idx::<L>()
    };
    if let Some(idx) = idx
        && let Some(loader) = loader_at(data, shared, idx)
    {
        return Ok(loader);
    }
    loader_from_registry::<L>(data).ok_or_else(missing_loader::<L>)
}

#[inline]
fn named_loader_of<L>(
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

enum CtxInner<'a> {
    Borrowed(&'a ResolveContext<'a>),
    Owned(&'a OwnedResolveContext<'a>),
}

impl<'a> CtxInner<'a> {
    #[inline]
    const fn parent(&self) -> &'a Value {
        match self {
            Self::Borrowed(c) => c.parent,
            Self::Owned(c) => c.parent(),
        }
    }

    #[inline]
    const fn parent_type(&self) -> &'a ObjectType {
        match self {
            Self::Borrowed(c) => c.parent_type,
            Self::Owned(c) => c.parent_type(),
        }
    }

    #[inline]
    const fn field_def(&self) -> &'a FieldDef {
        match self {
            Self::Borrowed(c) => c.field_def,
            Self::Owned(c) => c.field_def(),
        }
    }

    #[inline]
    const fn schema(&self) -> &'a Schema {
        match self {
            Self::Borrowed(c) => c.schema,
            Self::Owned(c) => c.schema(),
        }
    }

    #[inline]
    const fn arguments(&self) -> &'a OrderedMap<String, Value> {
        match self {
            Self::Borrowed(c) => c.arguments,
            Self::Owned(c) => c.arguments(),
        }
    }

    #[inline]
    fn arg(&self, name: &str) -> Option<&'a Value> {
        match self {
            Self::Borrowed(c) => c.arg_value(name),
            Self::Owned(c) => c.arg_value(name),
        }
    }

    #[inline]
    const fn data(&self) -> &'a RequestData {
        match self {
            Self::Borrowed(c) => c.data,
            Self::Owned(c) => c.data(),
        }
    }

    #[inline]
    const fn extensions(&self) -> &'a OrderedMap<String, Value> {
        match self {
            Self::Borrowed(c) => c.extensions,
            Self::Owned(c) => c.extensions(),
        }
    }

    #[inline]
    const fn local_context(&self) -> &'a LocalContext {
        match self {
            Self::Borrowed(c) => c.local_context,
            Self::Owned(c) => c.local_context(),
        }
    }

    #[inline]
    fn path(&self) -> &'a [PathSegment] {
        match self {
            Self::Borrowed(c) => c.path,
            Self::Owned(c) => c.path(),
        }
    }

    #[inline]
    fn add_error_at(&self, relative_path: &[PathSegment], error: artemis_core::FieldError) {
        match self {
            Self::Borrowed(c) => c.report_error_at(relative_path, error),
            Self::Owned(c) => c.report_error_at(relative_path, error),
        }
    }

    #[inline]
    fn set_response_header(&self, name: Cow<'static, str>, value: Cow<'static, str>) {
        match self {
            Self::Borrowed(c) => c.set_response_header(name, value),
            Self::Owned(c) => c.set_response_header(name, value),
        }
    }

    #[inline]
    fn append_response_header(&self, name: Cow<'static, str>, value: Cow<'static, str>) {
        match self {
            Self::Borrowed(c) => c.append_response_header(name, value),
            Self::Owned(c) => c.append_response_header(name, value),
        }
    }

    #[inline]
    fn response_headers_handle(&self) -> ResponseHeadersHandle {
        match self {
            Self::Borrowed(c) => c.response_headers_handle(),
            Self::Owned(c) => c.response_headers_handle(),
        }
    }

    #[inline]
    fn set_cache_hint(&self, hint: CacheHint) {
        match self {
            Self::Borrowed(c) => c.set_cache_hint(hint),
            Self::Owned(c) => c.set_cache_hint(hint),
        }
    }

    #[inline]
    fn selection_set(&self) -> SelectionSetLookahead<'a> {
        match self {
            Self::Borrowed(c) => c.selection_set(),
            Self::Owned(c) => c.selection_set(),
        }
    }
}

/// The context a resolver registered on [`crate::ServerBuilder`] receives.
///
/// It wraps `artemis-core`'s [`ResolveContext`] (reachable with
/// [`Ctx::resolve_context`]) and adds typed argument extraction, dependency
/// injection, and per-request dataloaders.
///
/// # Accessor naming
///
/// Every lookup on `Ctx` and [`EntityCtx`] follows one rule:
///
/// - **Bare name** (`arg`, `parent`, `parent_field`, `data`, `local`, `loader`):
///   typed lookup returning `Result<_, Error>`, ready for `?`.
/// - **`_ref`** (`arg_ref`, `parent_field_ref`): borrows via [`FromValueRef`]
///   without allocating, returning `Result<_, Error>`.
/// - **`_value`** (`arg_value`, `parent_field_value`, `parent_value`): raw
///   [`Value`] without typed conversion (`Option<&Value>` for a named lookup,
///   `&Value` for the whole parent).
/// - **`_arc`** (`data_arc`, `data_arc_opt`, `local_arc`, `parent_arc`): cloned
///   `Arc<T>` (for moving into an `async move` block), returning
///   `Result<Arc<T>, Error>` (or `Option<Arc<T>>` with `_opt`).
/// - **`_opt`** (`data_opt`, `data_arc_opt`, `local_opt`, `extract_opt`):
///   returns `Option` (or `Result<Option<T>, Error>` for `extract_opt`) instead
///   of failing when absent.
/// - **`_named`** (`loader_named`): looks up a loader registered under a string
///   name.
pub struct Ctx<'a> {
    inner: CtxInner<'a>,
    shared: &'a Shared,
}

impl<'a> Ctx<'a> {
    pub(crate) const fn new(inner: &'a ResolveContext<'a>, shared: &'a Shared) -> Self {
        Self {
            inner: CtxInner::Borrowed(inner),
            shared,
        }
    }

    pub(crate) const fn from_owned(inner: &'a OwnedResolveContext<'a>, shared: &'a Shared) -> Self {
        Self {
            inner: CtxInner::Owned(inner),
            shared,
        }
    }

    /// The parent object's raw [`Value`] (`Value::Null` for root fields unless
    /// [`crate::Request::root_value`] was set).
    #[inline]
    pub const fn parent_value(&self) -> &'a Value {
        self.inner.parent()
    }

    /// A field of the parent object value as a raw [`Value`].
    #[inline]
    pub fn parent_field_value(&self, name: &str) -> Option<&'a Value> {
        self.inner.parent().as_object().and_then(|o| o.get(name))
    }

    /// A field of the parent object value converted to `T`. Works on both raw
    /// `Value::Object` parents and typed [`artemis_core::TypedObject`] parents.
    #[inline]
    pub fn parent_field<T: FromValue>(&self, name: &str) -> Result<T, Error> {
        match self.inner.parent() {
            Value::Object(o) => match o.get(name) {
                Some(v) => T::from_value(v),
                None => T::absent().ok_or_else(|| missing_parent_field_inner(&self.inner, name)),
            },
            Value::Typed(obj) => match obj.field(name) {
                Some(field) => T::from_object_field(field),
                None => T::absent().ok_or_else(|| missing_parent_field_inner(&self.inner, name)),
            },
            _ => T::absent().ok_or_else(|| missing_parent_field_inner(&self.inner, name)),
        }
    }

    /// A field of the parent object value borrowed as `T` without allocating.
    /// Works on both raw `Value::Object` parents and typed
    /// [`artemis_core::TypedObject`] parents.
    #[inline]
    pub fn parent_field_ref<T: FromValueRef<'a>>(&self, name: &str) -> Result<T, Error> {
        match self.inner.parent() {
            Value::Object(o) => match o.get(name) {
                Some(v) => T::from_value_ref(v),
                None => T::absent().ok_or_else(|| missing_parent_field_inner(&self.inner, name)),
            },
            Value::Typed(obj) => match obj.field(name) {
                Some(field) => T::from_object_field(field),
                None => T::absent().ok_or_else(|| missing_parent_field_inner(&self.inner, name)),
            },
            _ => T::absent().ok_or_else(|| missing_parent_field_inner(&self.inner, name)),
        }
    }

    /// Borrow the typed parent object of concrete Rust type `T` in O(1)
    /// without allocating or deserializing.
    ///
    /// Succeeds when the parent resolver returned `T` (or `Arc<T>`) for a type
    /// implementing [`artemis_core::TypedObject`] (such as
    /// `#[derive(SimpleObject)]`), and returns an internal error otherwise.
    #[inline]
    pub fn parent<T: Send + Sync + 'static>(&self) -> Result<&'a T, Error> {
        self.inner
            .parent()
            .downcast_ref::<T>()
            .ok_or_else(|| wrong_parent_type_inner::<T>(&self.inner))
    }

    /// Clone the shared `Arc<T>` handle to the typed parent object in O(1)
    /// without cloning `T` (for moving into an `async move` block).
    #[inline]
    pub fn parent_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        self.inner
            .parent()
            .downcast_arc::<T>()
            .ok_or_else(|| wrong_parent_type_inner::<T>(&self.inner))
    }

    /// A coerced argument (defaults applied) as a raw [`Value`].
    #[inline]
    pub fn arg_value(&self, name: &str) -> Option<&'a Value> {
        self.inner.arg(name)
    }

    /// A coerced argument converted to `T`. An absent nullable argument
    /// converts to `None` for `Option<T>`.
    #[inline]
    pub fn arg<T: FromValue>(&self, name: &str) -> Result<T, Error> {
        match self.inner.arg(name) {
            Some(v) => T::from_value(v).map_err(|e| bad_arg_value(name, &e)),
            None => T::absent().ok_or_else(|| missing_arg(name)),
        }
    }

    /// A coerced argument borrowed as `T` without allocating.
    #[inline]
    pub fn arg_ref<T: FromValueRef<'a>>(&self, name: &str) -> Result<T, Error> {
        match self.inner.arg(name) {
            Some(v) => T::from_value_ref(v).map_err(|e| bad_arg_value(name, &e)),
            None => T::absent().ok_or_else(|| missing_arg(name)),
        }
    }

    /// All coerced arguments.
    #[inline]
    pub const fn args(&self) -> &'a OrderedMap<String, Value> {
        self.inner.arguments()
    }

    /// An injected value of type `T`: request data first, then application
    /// data, failing with an internal error when absent.
    ///
    /// Values registered with [`crate::ServerBuilder::app_data_arc`] or
    /// [`crate::Request::data_arc`] are keyed by the inner type `T`, not
    /// `Arc<T>`, so call [`Ctx::data_arc::<T>()`](Ctx::data_arc) (or
    /// [`Ctx::data_arc_opt::<T>()`](Ctx::data_arc_opt)) to clone `Arc<T>` —
    /// `ctx.data::<Arc<T>>()` will not find a value registered via
    /// `app_data_arc(Arc<T>)` or `Request::data_arc(Arc<T>)`. Values passed
    /// as `app_data(Arc<T>)` or `Request::data(Arc<T>)` are transparently
    /// found by `data::<T>()` / `data_opt::<T>()` / `data_arc::<T>()` /
    /// `data_arc_opt::<T>()` (direct `T` entries take precedence; prefer
    /// `app_data_arc` / `data_arc` to avoid an extra outer `Arc`).
    #[inline]
    pub fn data<T: Send + Sync + 'static>(&self) -> Result<&'a T, Error> {
        self.data_opt::<T>().ok_or_else(missing_data::<T>)
    }

    /// Like [`Ctx::data`], returning `None` when absent.
    ///
    /// Keyed by `T`, not `Arc<T>` — use [`Ctx::data_arc_opt`] to get an
    /// optional `Arc<T>`. Values passed as `app_data(Arc<T>)` or
    /// `Request::data(Arc<T>)` are transparently unwrapped.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        lookup::<T>(self.inner.data(), &self.shared.app)
    }

    /// An injected value as a shared `Arc<T>` (cloning only the `Arc`, never
    /// `T` — ideal for moving into an `async move` block), failing with an
    /// internal error when absent.
    ///
    /// Works identically whether the value was registered with
    /// [`crate::ServerBuilder::app_data`] / [`crate::Request::data`] (including
    /// when wrapped in `Arc<T>`) or [`crate::ServerBuilder::app_data_arc`] /
    /// [`crate::Request::data_arc`]. Pass the inner type `T`, not `Arc<T>`.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        self.data_arc_opt::<T>().ok_or_else(missing_data::<T>)
    }

    /// Like [`Ctx::data_arc`], returning `None` when absent instead of failing.
    #[inline]
    pub fn data_arc_opt<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        lookup_arc::<T>(self.inner.data(), &self.shared.app)
    }

    /// Extract a value implementing [`FromCtx`] synchronously from this
    /// context.
    #[inline]
    pub fn extract<T: FromCtx>(&self) -> Result<T, Error> {
        T::from_ctx(self)
    }

    /// Optionally extract a value implementing [`FromCtx`] synchronously from
    /// this context (delegating to [`FromCtx::from_ctx_opt`]).
    #[inline]
    pub fn extract_opt<T: FromCtx>(&self) -> Result<Option<T>, Error> {
        T::from_ctx_opt(self)
    }

    /// Snapshot this request's dependency-injection data (request data
    /// shadowing application data), extensions, and cancellation handle into
    /// an owned, `'static` [`ContextData`].
    ///
    /// Application data is shared by reference count; the request-scoped
    /// entry table is copied (one allocation when the request carries any
    /// data, plus a refcount bump per entry, never a clone of a value).
    #[inline]
    pub fn context_data(&self) -> ContextData {
        let extensions = self.inner.extensions();
        ContextData {
            request: self.inner.data().clone(),
            app: self.shared.app.clone(),
            extensions: (!extensions.is_empty()).then(|| Arc::new(extensions.clone())),
        }
    }

    /// A subtree-scoped local context value of type `T`, inherited from an
    /// ancestor field returning [`crate::WithLocal`] (or from
    /// [`crate::Request::local`]), failing with an internal error when absent.
    #[inline]
    pub fn local<T: Send + Sync + 'static>(&self) -> Result<&'a T, Error> {
        self.local_opt::<T>().ok_or_else(missing_local::<T>)
    }

    /// Like [`Ctx::local`], returning `None` when absent.
    #[inline]
    pub fn local_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.inner.local_context().get::<T>()
    }

    /// A subtree-scoped local context value as a shared `Arc<T>` (for moving
    /// into an async block).
    #[inline]
    pub fn local_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        self.inner
            .local_context()
            .get_arc::<T>()
            .ok_or_else(missing_local::<T>)
    }

    /// The full subtree-scoped [`LocalContext`] inherited by this field.
    #[inline]
    pub const fn local_context(&self) -> &'a LocalContext {
        self.inner.local_context()
    }

    /// This request's dataloader for `L` (a cheap handle that can move into
    /// an async block). Loads it queues are dispatched by the executor once
    /// the current level of resolvers has yielded.
    ///
    /// Lookup checks loaders registered on [`crate::ServerBuilder`] first
    /// (O(1) slot lookup on the request's `RequestScope`), and if no
    /// matching server-registered loader exists, falls back to a per-request
    /// [`LoaderRegistry`] in [`crate::Request::data`] (as attached by
    /// [`crate::Request::loader_registry`]). When the same loader type `L` is
    /// registered on both [`crate::ServerBuilder`] and
    /// [`crate::Request::loader_registry`], the server-registered loader wins.
    ///
    /// Always attach a per-request registry with
    /// [`crate::Request::loader_registry`] rather than inserting it into
    /// [`crate::Request::data`] directly: only loaders owned by the request's
    /// scope or attached via [`crate::Request::loader_registry`] /
    /// [`crate::Request::dispatcher`] are driven by the executor. A
    /// `LoaderRegistry` inserted manually into `Request::data` without a
    /// matching dispatcher is still returned by `Ctx::loader`, and any other
    /// `DataLoader` (injected as application/request data, kept from another
    /// request, or used after this request finished) is not dispatched
    /// automatically — its loads wait until something calls its `dispatch()`
    /// (see `spec/RequestScope.tla`).
    #[inline]
    pub fn loader<L>(&self) -> Result<DataLoader<L>, Error>
    where
        L: BatchLoader + 'static,
    {
        loader_of(self.inner.data(), self.shared)
    }

    /// This request's dataloader registered under `name`.
    ///
    /// Checks named loaders registered on [`crate::ServerBuilder`] first, and
    /// if no matching server-registered loader of type `L` exists under
    /// `name`, falls back to [`LoaderRegistry::get_named`] on a per-request
    /// [`LoaderRegistry`] in [`crate::Request::data`] (as attached by
    /// [`crate::Request::loader_registry`]). When both register `(name, L)`,
    /// the server-registered loader wins. See [`Ctx::loader`] for the
    /// dispatcher caveat when inserting a `LoaderRegistry` into
    /// [`crate::Request::data`] manually.
    #[inline]
    pub fn loader_named<L>(&self, name: &str) -> Result<DataLoader<L>, Error>
    where
        L: BatchLoader + 'static,
    {
        named_loader_of(self.inner.data(), self.shared, name)
    }

    /// Shorthand for `self.loader::<TryLoader<L>>()` to look up a registered
    /// [`TryBatchLoader`].
    #[inline]
    pub fn loader_try<L>(&self) -> Result<DataLoader<TryLoader<L>>, Error>
    where
        L: TryBatchLoader + 'static,
    {
        self.loader::<TryLoader<L>>()
    }

    /// Shorthand for `self.loader_named::<TryLoader<L>>(name)` to look up a
    /// named [`TryBatchLoader`].
    #[inline]
    pub fn loader_try_named<L>(&self, name: &str) -> Result<DataLoader<TryLoader<L>>, Error>
    where
        L: TryBatchLoader + 'static,
    {
        self.loader_named::<TryLoader<L>>(name)
    }

    /// The request's `extensions` map (from the GraphQL-over-HTTP body,
    /// including any mutations made by `REQUEST`-phase
    /// [`artemis_core::Instrumentation::on_request_start`] hooks via
    /// [`artemis_core::RequestContext::extensions_mut`]).
    #[inline]
    pub const fn request_extensions(&self) -> Option<&'a OrderedMap<String, Value>> {
        Some(self.inner.extensions())
    }

    /// The field being resolved.
    #[inline]
    pub const fn field(&self) -> &'a FieldDef {
        self.inner.field_def()
    }

    /// The object type the field belongs to.
    #[inline]
    pub const fn parent_type(&self) -> &'a ObjectType {
        self.inner.parent_type()
    }

    /// The executable schema.
    #[inline]
    pub const fn schema(&self) -> &'a Schema {
        self.inner.schema()
    }

    /// The response path of this field.
    #[inline]
    pub fn path(&self) -> &'a [PathSegment] {
        self.inner.path()
    }

    /// Report an additional error below this field (e.g. for one item of a
    /// list, `&[PathSegment::Index(i)]`), mapped like a returned error.
    pub fn report_error_at(&self, relative_path: &[PathSegment], error: Error) {
        self.inner
            .add_error_at(relative_path, self.shared.policy.map(error));
    }

    /// Set an outgoing HTTP response header, replacing any earlier value for
    /// the same header name.
    ///
    /// HTTP transports such as `artemis-axum` propagate these headers onto the
    /// outgoing HTTP response while preserving transport invariants
    /// (`Content-Type`, `Allow`, `Content-Length`, `Transfer-Encoding`, and
    /// persisted-operation error `Cache-Control`). Only responses sent as a
    /// single HTTP body carry them; see [`artemis_core::headers`].
    #[inline]
    pub fn set_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        self.inner.set_response_header(name.into(), value.into());
    }

    /// Append an outgoing HTTP response header value without removing earlier
    /// values for the same header name.
    #[inline]
    pub fn append_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        self.inner.append_response_header(name.into(), value.into());
    }

    /// Return a cloneable `'static` handle for setting or appending HTTP
    /// response headers from inside an `async move` resolver block.
    #[inline]
    pub fn response_headers(&self) -> ResponseHeadersHandle {
        self.inner.response_headers_handle()
    }

    /// Set a dynamic cache control hint for this field, mirroring Apollo
    /// Server's `info.cacheControl.setCacheHint({ maxAge, scope })`.
    ///
    /// Same semantics as [`ResolveContext::set_cache_hint`]: each `Some`
    /// component *replaces* this field's static (or default) component (so it
    /// may raise `maxAge`), repeated calls on one field path are
    /// last-write-wins per component, and the overridden field policy then
    /// restricts the overall response policy like any other field.
    ///
    /// A no-op when [`crate::CacheControlInstrumentation`] is not installed
    /// and on mutations, subscriptions, and incremental executions.
    #[inline]
    pub fn set_cache_hint(&self, hint: CacheHint) {
        self.inner.set_cache_hint(hint);
    }

    /// The underlying `artemis-core` context.
    #[inline]
    pub fn resolve_context(&self) -> ResolveContext<'_> {
        match &self.inner {
            CtxInner::Borrowed(c) => ResolveContext {
                schema: c.schema,
                parent: c.parent,
                parent_type: c.parent_type,
                field_def: c.field_def,
                field_node: c.field_node,
                field_nodes: c.field_nodes,
                arguments: c.arguments,
                variables: c.variables,
                extensions: c.extensions,
                path: c.path,
                data: c.data,
                local_context: c.local_context,
                operation: c.operation,
                fragments: c.fragments,
                errors: c.errors,
                response_headers: c.response_headers,
            },
            CtxInner::Owned(c) => c.as_resolve_context(),
        }
    }

    /// Cooperative cancellation and deadline handle for this request, if a
    /// timeout or deadline is active.
    #[inline]
    pub fn cancellation(&self) -> Option<&'a Cancellation> {
        self.inner.data().get::<Cancellation>()
    }

    /// Absolute deadline for this request, if a timeout is configured.
    #[inline]
    pub fn deadline(&self) -> Option<Instant> {
        self.cancellation().and_then(Cancellation::deadline)
    }

    /// Remaining time until this request's deadline (`Some(Duration::ZERO)`
    /// once cancelled or expired, `None` if no timeout is configured).
    ///
    /// Pass this to downstream SQL queries, HTTP clients, or gRPC calls so
    /// downstream services abort work on the same budget.
    #[inline]
    pub fn remaining_timeout(&self) -> Option<Duration> {
        self.cancellation().and_then(Cancellation::remaining)
    }

    /// Return `true` if this request has been cancelled or its deadline has
    /// elapsed.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.cancellation().is_some_and(Cancellation::is_cancelled)
    }

    /// Lazy lookahead view over this field's selection set.
    ///
    /// Constructing the view copies only references (zero heap allocation);
    /// AST traversal, fragment expansion, and `@skip`/`@include` evaluation
    /// run on demand when query methods are called.
    #[inline]
    pub fn selection_set(&self) -> SelectionSetLookahead<'a> {
        self.inner.selection_set()
    }
}

/// The context an entity resolver registered on [`crate::ServerBuilder`]
/// receives: `artemis-federation`'s [`EntityContext`] plus dependency
/// injection and dataloaders, as for [`Ctx`].
#[derive(Clone, Copy)]
pub struct EntityCtx<'a> {
    inner: EntityContext<'a>,
    shared: &'a Shared,
}

impl<'a> EntityCtx<'a> {
    pub(crate) const fn new(inner: EntityContext<'a>, shared: &'a Shared) -> Self {
        Self { inner, shared }
    }

    /// The entity type being resolved.
    #[inline]
    pub fn type_name(&self) -> &'a str {
        self.inner.type_name
    }

    /// An injected value of type `T` (request data, then application data),
    /// failing with an internal error when absent.
    ///
    /// Values registered with [`crate::ServerBuilder::app_data_arc`] or
    /// [`crate::Request::data_arc`] are keyed by `T`, not `Arc<T>`. Use
    /// [`EntityCtx::data_arc::<T>()`](EntityCtx::data_arc) to obtain an
    /// `Arc<T>`. Values passed as `app_data(Arc<T>)` or `Request::data(Arc<T>)`
    /// are transparently unwrapped (direct `T` entries take precedence; prefer
    /// `app_data_arc` / `data_arc` to avoid an extra outer `Arc`).
    #[inline]
    pub fn data<T: Send + Sync + 'static>(&self) -> Result<&'a T, Error> {
        self.data_opt::<T>().ok_or_else(missing_data::<T>)
    }

    /// Like [`EntityCtx::data`], returning `None` when absent.
    ///
    /// Keyed by `T`, not `Arc<T>` — use [`EntityCtx::data_arc_opt`] to get an
    /// optional `Arc<T>`. Values passed as `app_data(Arc<T>)` or
    /// `Request::data(Arc<T>)` are transparently unwrapped.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        lookup::<T>(self.inner.data, &self.shared.app)
    }

    /// An injected value as a shared `Arc<T>` (cloning only the `Arc`, never
    /// `T`), failing with an internal error when absent.
    ///
    /// Works identically for values registered with `app_data` / `Request::data`
    /// (including when wrapped in `Arc<T>`) or `app_data_arc` /
    /// `Request::data_arc`. Pass `T`, not `Arc<T>`.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        self.data_arc_opt::<T>().ok_or_else(missing_data::<T>)
    }

    /// Like [`EntityCtx::data_arc`], returning `None` when absent instead of
    /// failing.
    #[inline]
    pub fn data_arc_opt<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        lookup_arc::<T>(self.inner.data, &self.shared.app)
    }

    /// Extract a value implementing [`FromEntityCtx`] synchronously from this
    /// entity context.
    #[inline]
    pub fn extract<T: FromEntityCtx>(&self) -> Result<T, Error> {
        T::from_entity_ctx(self)
    }

    /// Optionally extract a value implementing [`FromEntityCtx`] synchronously
    /// from this entity context (delegating to
    /// [`FromEntityCtx::from_entity_ctx_opt`]).
    #[inline]
    pub fn extract_opt<T: FromEntityCtx>(&self) -> Result<Option<T>, Error> {
        T::from_entity_ctx_opt(self)
    }

    /// Snapshot this request's dependency-injection data (request data
    /// shadowing application data), extensions, and cancellation handle into
    /// an owned, `'static` [`ContextData`].
    ///
    /// Application data is shared by reference count; the request-scoped
    /// entry table is copied (one allocation when the request carries any
    /// data, plus a refcount bump per entry, never a clone of a value).
    #[inline]
    pub fn context_data(&self) -> ContextData {
        let extensions = self.inner.extensions;
        ContextData {
            request: self.inner.data.clone(),
            app: self.shared.app.clone(),
            extensions: (!extensions.is_empty()).then(|| Arc::new(extensions.clone())),
        }
    }

    /// A subtree-scoped local context value of type `T`, failing with an
    /// internal error when absent.
    #[inline]
    pub fn local<T: Send + Sync + 'static>(&self) -> Result<&'a T, Error> {
        self.local_opt::<T>().ok_or_else(missing_local::<T>)
    }

    /// Like [`EntityCtx::local`], returning `None` when absent.
    #[inline]
    pub fn local_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.inner.local_opt::<T>()
    }

    /// A subtree-scoped local context value as a shared `Arc<T>`.
    #[inline]
    pub fn local_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        self.inner.local_arc::<T>().ok_or_else(missing_local::<T>)
    }

    /// The full subtree-scoped [`LocalContext`] inherited by `_entities`.
    #[inline]
    pub const fn local_context(&self) -> &'a LocalContext {
        self.inner.local_context
    }

    /// This request's dataloader for `L`.
    ///
    /// Checks loaders registered on [`crate::ServerBuilder`] first and falls
    /// back to an attached [`crate::Request::loader_registry`] in request
    /// data; server-registered loaders take precedence. See [`Ctx::loader`].
    #[inline]
    pub fn loader<L>(&self) -> Result<DataLoader<L>, Error>
    where
        L: BatchLoader + 'static,
    {
        loader_of(self.inner.data, self.shared)
    }

    /// This request's dataloader registered under `name`.
    ///
    /// Checks named loaders registered on [`crate::ServerBuilder`] first and
    /// falls back to an attached [`crate::Request::loader_registry`] in
    /// request data; server-registered loaders take precedence. See
    /// [`Ctx::loader_named`].
    #[inline]
    pub fn loader_named<L>(&self, name: &str) -> Result<DataLoader<L>, Error>
    where
        L: BatchLoader + 'static,
    {
        named_loader_of(self.inner.data, self.shared, name)
    }

    /// Shorthand for `self.loader::<TryLoader<L>>()` to look up a registered
    /// [`TryBatchLoader`].
    #[inline]
    pub fn loader_try<L>(&self) -> Result<DataLoader<TryLoader<L>>, Error>
    where
        L: TryBatchLoader + 'static,
    {
        self.loader::<TryLoader<L>>()
    }

    /// Shorthand for `self.loader_named::<TryLoader<L>>(name)` to look up a
    /// named [`TryBatchLoader`].
    #[inline]
    pub fn loader_try_named<L>(&self, name: &str) -> Result<DataLoader<TryLoader<L>>, Error>
    where
        L: TryBatchLoader + 'static,
    {
        self.loader_named::<TryLoader<L>>(name)
    }

    /// Coerced operation variables.
    #[inline]
    pub fn variables(&self) -> &'a OrderedMap<String, Value> {
        self.inner.variables
    }

    /// The request's `extensions` map (from the GraphQL-over-HTTP body,
    /// including any mutations made by `REQUEST`-phase
    /// [`artemis_core::Instrumentation::on_request_start`] hooks via
    /// [`artemis_core::RequestContext::extensions_mut`]).
    #[inline]
    pub const fn request_extensions(&self) -> Option<&'a OrderedMap<String, Value>> {
        Some(self.inner.extensions)
    }

    /// The executable schema.
    #[inline]
    pub const fn schema(&self) -> &'a Schema {
        self.inner.schema
    }

    /// The primary `_entities` AST field node (first in source order).
    ///
    /// The AST is raw: its selection set covers every entity type in the
    /// request (filter fragments by [`type_name`](Self::type_name)), and
    /// `@skip`/`@include` are not evaluated. See [`EntityContext::field_node`].
    #[inline]
    pub const fn field_node(&self) -> &'a ast::Field {
        self.inner.field_node
    }

    /// All merged `_entities` AST field nodes contributing to this response
    /// field.
    #[inline]
    pub const fn field_nodes(&self) -> &'a [&'a ast::Field] {
        self.inner.field_nodes
    }

    /// The operation definition being executed.
    #[inline]
    pub const fn operation(&self) -> &'a ast::OperationDefinition {
        self.inner.operation
    }

    /// Named fragment definitions in the document.
    #[inline]
    pub const fn fragments(&self) -> &'a HashMap<String, &'a ast::FragmentDefinition> {
        self.inner.fragments
    }

    /// The underlying `artemis-federation` context.
    #[inline]
    pub const fn entity_context(&self) -> &EntityContext<'a> {
        &self.inner
    }

    /// Lazy lookahead view over the `_entities` selection set scoped to this
    /// batch's entity type ([`EntityCtx::type_name`]).
    ///
    /// Selections inside inline or named fragments targeting this entity type
    /// (or a shared interface / `_Entity`) are included automatically, while
    /// fragments for sibling entity types are excluded.
    #[inline]
    pub const fn selection_set(&self) -> SelectionSetLookahead<'a> {
        self.inner.selection_set()
    }

    /// Set an outgoing HTTP response header, replacing any earlier value for
    /// the same header name.
    #[inline]
    pub fn set_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        self.inner.set_response_header(name, value);
    }

    /// Append an outgoing HTTP response header value without removing earlier
    /// values for the same header name.
    #[inline]
    pub fn append_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        self.inner.append_response_header(name, value);
    }

    /// Return a cloneable `'static` handle for setting or appending HTTP
    /// response headers from inside an `async move` entity resolver block.
    #[inline]
    pub fn response_headers(&self) -> ResponseHeadersHandle {
        self.inner.response_headers_handle()
    }

    /// Set a dynamic cache control hint for this batch's entities.
    ///
    /// Same semantics as [`EntityContext::set_cache_hint`]: the hint replaces
    /// the static (or default) components of every `_entities` item of this
    /// batch's type under this response key, and repeated calls within one
    /// batch combine conservatively (`min` `max_age`, `PRIVATE` wins over
    /// `PUBLIC`).
    ///
    /// A no-op when [`crate::CacheControlInstrumentation`] is not installed
    /// and on mutations and subscriptions.
    #[inline]
    pub fn set_cache_hint(&self, hint: CacheHint) {
        self.inner.set_cache_hint(hint);
    }

    /// Cooperative cancellation and deadline handle for this request, if a
    /// timeout or deadline is active.
    #[inline]
    pub fn cancellation(&self) -> Option<&'a Cancellation> {
        self.inner.data.get::<Cancellation>()
    }

    /// Absolute deadline for this request, if a timeout is configured.
    #[inline]
    pub fn deadline(&self) -> Option<Instant> {
        self.cancellation().and_then(Cancellation::deadline)
    }

    /// Remaining time until this request's deadline (`Some(Duration::ZERO)`
    /// once cancelled or expired, `None` if no timeout is configured).
    #[inline]
    pub fn remaining_timeout(&self) -> Option<Duration> {
        self.cancellation().and_then(Cancellation::remaining)
    }

    /// Return `true` if this request has been cancelled or its deadline has
    /// elapsed.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.cancellation().is_some_and(Cancellation::is_cancelled)
    }
}

/// Owned, `'static`, `Send + Sync` handle to a request's dependency-injection
/// data (per-request [`crate::Request::data`] shadowing server-wide
/// [`crate::ServerBuilder::app_data`]), request extensions, and cancellation
/// handle.
///
/// Creating or cloning one never clones a stored value: application data is
/// shared by a single refcount bump, and the request-scoped entry table is
/// copied (one small allocation when the request carries data, plus a
/// refcount bump per entry). Prefer [`Ctx::data_arc`] or a `#[data] x: Arc<T>`
/// parameter when a resolver only needs one value.
///
/// Unlike [`Ctx`] and [`EntityCtx`], `ContextData` does not borrow from the
/// resolver invocation, so `async fn` resolvers can accept it by value
/// (`data: ContextData` or `#[extract] data: ContextData` in
/// `artemis-schema-first` / `artemis-code-first`, or via
/// [`Ctx::context_data`] / [`EntityCtx::context_data`]) and share helper
/// functions across sync and async resolvers without lifetime gymnastics.
#[derive(Clone)]
pub struct ContextData {
    request: RequestData,
    app: AppData,
    extensions: Option<Arc<OrderedMap<String, Value>>>,
}

impl fmt::Debug for ContextData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ContextData")
            .field("request", &self.request)
            .field("app_entry_count", &self.app.len())
            .field("extensions", &self.extensions)
            .finish()
    }
}

impl ContextData {
    /// An injected value of type `T`: request data first, then application
    /// data, failing with an internal error when absent.
    ///
    /// Values registered with `app_data_arc` / `Request::data_arc` are keyed by
    /// `T`, not `Arc<T>` — call [`ContextData::data_arc`] to clone an `Arc<T>`.
    /// Values passed as `app_data(Arc<T>)` or `Request::data(Arc<T>)` are
    /// transparently unwrapped (direct `T` entries take precedence; prefer
    /// `app_data_arc` / `data_arc` to avoid an extra outer `Arc`).
    #[inline]
    pub fn data<T: Send + Sync + 'static>(&self) -> Result<&T, Error> {
        self.data_opt::<T>().ok_or_else(missing_data::<T>)
    }

    /// Like [`ContextData::data`], returning `None` when absent.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&T> {
        lookup::<T>(&self.request, &self.app)
    }

    /// An injected value as a shared `Arc<T>` (cloning only the `Arc`, never
    /// `T`), failing with an internal error when absent.
    ///
    /// Works identically for values registered with `app_data` / `Request::data`
    /// (including when wrapped in `Arc<T>`) or `app_data_arc` /
    /// `Request::data_arc`. Pass `T`, not `Arc<T>`.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        self.data_arc_opt::<T>().ok_or_else(missing_data::<T>)
    }

    /// Like [`ContextData::data_arc`], returning `None` when absent.
    #[inline]
    pub fn data_arc_opt<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        lookup_arc::<T>(&self.request, &self.app)
    }

    /// The request's `extensions` map (from the GraphQL-over-HTTP body,
    /// including any mutations made by `REQUEST`-phase
    /// [`artemis_core::Instrumentation::on_request_start`] hooks via
    /// [`artemis_core::RequestContext::extensions_mut`]).
    #[inline]
    pub fn request_extensions(&self) -> Option<&OrderedMap<String, Value>> {
        Some(self.extensions.as_deref().unwrap_or(&EMPTY_EXTENSIONS))
    }

    /// Cooperative cancellation and deadline handle for this request, if a
    /// timeout or deadline is active.
    #[inline]
    pub fn cancellation(&self) -> Option<&Cancellation> {
        self.request.get::<Cancellation>()
    }

    /// Absolute deadline for this request, if a timeout is configured.
    #[inline]
    pub fn deadline(&self) -> Option<Instant> {
        self.cancellation().and_then(Cancellation::deadline)
    }

    /// Remaining time until this request's deadline (`Some(Duration::ZERO)`
    /// once cancelled or expired, `None` if no timeout is configured).
    #[inline]
    pub fn remaining_timeout(&self) -> Option<Duration> {
        self.cancellation().and_then(Cancellation::remaining)
    }

    /// Return `true` if this request has been cancelled or its deadline has
    /// elapsed.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.cancellation().is_some_and(Cancellation::is_cancelled)
    }
}

/// Shared request context interface implemented by both [`Ctx`] and
/// [`EntityCtx`].
///
/// Covers the common surface shared by field resolvers and Apollo Federation
/// `_entities` resolvers — dependency injection, local context, request-scoped
/// dataloaders, schema access, request extensions, selection-set lookahead,
/// cancellation/deadlines, response headers, cache hints, and
/// [`FromRequestCtx`] extraction — so shared helpers and custom extractors can
/// be written once against `&impl RequestCtx` without duplicating code for
/// [`Ctx`] and [`EntityCtx`].
///
/// Because methods such as [`data`](Self::data) and [`loader`](Self::loader)
/// are generic, `RequestCtx` is not dyn-compatible; accept `&impl RequestCtx`
/// or `<C: RequestCtx>(ctx: &C)` for zero-overhead monomorphization.
pub trait RequestCtx {
    /// Look up an injected value of type `T` (request data shadowing
    /// application data), returning `None` when absent.
    fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&T>;

    /// Look up an injected value as a shared `Arc<T>` (cloning only the
    /// `Arc`, never `T`), returning `None` when absent.
    fn data_arc_opt<T: Send + Sync + 'static>(&self) -> Option<Arc<T>>;

    /// Snapshot this request's dependency-injection data, extensions, and
    /// cancellation handle into an owned, `'static` [`ContextData`].
    fn context_data(&self) -> ContextData;

    /// The full subtree-scoped [`LocalContext`] inherited by this resolver.
    fn local_context(&self) -> &LocalContext;

    /// This request's typed dataloader for `L`.
    fn loader<L: BatchLoader + 'static>(&self) -> Result<DataLoader<L>, Error>;

    /// This request's dataloader registered under `name`.
    fn loader_named<L: BatchLoader + 'static>(&self, name: &str) -> Result<DataLoader<L>, Error>;

    /// The executable [`Schema`].
    fn schema(&self) -> &Schema;

    /// The request's `extensions` map, if available.
    fn request_extensions(&self) -> Option<&OrderedMap<String, Value>>;

    /// Lazy lookahead view over this resolver's selection set.
    fn selection_set(&self) -> SelectionSetLookahead<'_>;

    /// Cooperative cancellation and deadline handle for this request, if a
    /// timeout or deadline is active.
    fn cancellation(&self) -> Option<&Cancellation>;

    /// Set an outgoing HTTP response header, replacing any earlier value for
    /// the same header name.
    fn set_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    );

    /// Append an outgoing HTTP response header value without removing earlier
    /// values for the same header name.
    fn append_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    );

    /// Return a cloneable `'static` handle for setting or appending HTTP
    /// response headers from inside an `async move` block.
    fn response_headers(&self) -> ResponseHeadersHandle;

    /// Set a dynamic cache control hint for this field or entity batch.
    fn set_cache_hint(&self, hint: CacheHint);

    /// Look up an injected value of type `T` (request data shadowing
    /// application data), failing with an internal error when absent.
    #[inline]
    fn data<T: Send + Sync + 'static>(&self) -> Result<&T, Error> {
        self.data_opt::<T>().ok_or_else(missing_data::<T>)
    }

    /// Look up an injected value as a shared `Arc<T>`, failing with an
    /// internal error when absent.
    #[inline]
    fn data_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        self.data_arc_opt::<T>().ok_or_else(missing_data::<T>)
    }

    /// Look up a subtree-scoped local context value of type `T`, failing with
    /// an internal error when absent.
    #[inline]
    fn local<T: Send + Sync + 'static>(&self) -> Result<&T, Error> {
        self.local_opt::<T>().ok_or_else(missing_local::<T>)
    }

    /// Look up a subtree-scoped local context value of type `T`, returning
    /// `None` when absent.
    #[inline]
    fn local_opt<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.local_context().get::<T>()
    }

    /// Look up a subtree-scoped local context value as a shared `Arc<T>`,
    /// failing with an internal error when absent.
    #[inline]
    fn local_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        self.local_context()
            .get_arc::<T>()
            .ok_or_else(missing_local::<T>)
    }

    /// Absolute deadline for this request, if a timeout is configured.
    #[inline]
    fn deadline(&self) -> Option<Instant> {
        self.cancellation().and_then(Cancellation::deadline)
    }

    /// Remaining time until this request's deadline (`Some(Duration::ZERO)`
    /// once cancelled or expired, `None` if no timeout is configured).
    #[inline]
    fn remaining_timeout(&self) -> Option<Duration> {
        self.cancellation().and_then(Cancellation::remaining)
    }

    /// Return `true` if this request has been cancelled or its deadline has
    /// elapsed.
    #[inline]
    fn is_cancelled(&self) -> bool {
        self.cancellation().is_some_and(Cancellation::is_cancelled)
    }

    /// Extract a value implementing [`FromRequestCtx`] synchronously from this
    /// context.
    ///
    /// Always runs [`FromRequestCtx::from_request_ctx`], even when `T` also has
    /// its own [`FromCtx`] / [`FromEntityCtx`] impl (which `#[extract]`,
    /// [`Ctx::extract`], and [`EntityCtx::extract`] use instead).
    #[inline]
    fn extract<T: FromRequestCtx>(&self) -> Result<T, Error>
    where
        Self: Sized,
    {
        T::from_request_ctx(self)
    }

    /// Optionally extract a value implementing [`FromRequestCtx`] synchronously
    /// from this context (delegating to
    /// [`FromRequestCtx::from_request_ctx_opt`]).
    #[inline]
    fn extract_opt<T: FromRequestCtx>(&self) -> Result<Option<T>, Error>
    where
        Self: Sized,
    {
        T::from_request_ctx_opt(self)
    }
}

impl RequestCtx for Ctx<'_> {
    #[inline]
    fn data<T: Send + Sync + 'static>(&self) -> Result<&T, Error> {
        Self::data(self)
    }

    #[inline]
    fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&T> {
        Self::data_opt(self)
    }

    #[inline]
    fn data_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        Self::data_arc(self)
    }

    #[inline]
    fn data_arc_opt<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        Self::data_arc_opt(self)
    }

    #[inline]
    fn context_data(&self) -> ContextData {
        Self::context_data(self)
    }

    #[inline]
    fn local<T: Send + Sync + 'static>(&self) -> Result<&T, Error> {
        Self::local(self)
    }

    #[inline]
    fn local_opt<T: Send + Sync + 'static>(&self) -> Option<&T> {
        Self::local_opt(self)
    }

    #[inline]
    fn local_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        Self::local_arc(self)
    }

    #[inline]
    fn local_context(&self) -> &LocalContext {
        Self::local_context(self)
    }

    #[inline]
    fn loader<L: BatchLoader + 'static>(&self) -> Result<DataLoader<L>, Error> {
        Self::loader(self)
    }

    #[inline]
    fn loader_named<L: BatchLoader + 'static>(&self, name: &str) -> Result<DataLoader<L>, Error> {
        Self::loader_named(self, name)
    }

    #[inline]
    fn schema(&self) -> &Schema {
        Self::schema(self)
    }

    #[inline]
    fn request_extensions(&self) -> Option<&OrderedMap<String, Value>> {
        Self::request_extensions(self)
    }

    #[inline]
    fn selection_set(&self) -> SelectionSetLookahead<'_> {
        Self::selection_set(self)
    }

    #[inline]
    fn cancellation(&self) -> Option<&Cancellation> {
        Self::cancellation(self)
    }

    #[inline]
    fn deadline(&self) -> Option<Instant> {
        Self::deadline(self)
    }

    #[inline]
    fn remaining_timeout(&self) -> Option<Duration> {
        Self::remaining_timeout(self)
    }

    #[inline]
    fn is_cancelled(&self) -> bool {
        Self::is_cancelled(self)
    }

    #[inline]
    fn set_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        Self::set_response_header(self, name, value);
    }

    #[inline]
    fn append_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        Self::append_response_header(self, name, value);
    }

    #[inline]
    fn response_headers(&self) -> ResponseHeadersHandle {
        Self::response_headers(self)
    }

    #[inline]
    fn set_cache_hint(&self, hint: CacheHint) {
        Self::set_cache_hint(self, hint);
    }
}

impl RequestCtx for EntityCtx<'_> {
    #[inline]
    fn data<T: Send + Sync + 'static>(&self) -> Result<&T, Error> {
        Self::data(self)
    }

    #[inline]
    fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&T> {
        Self::data_opt(self)
    }

    #[inline]
    fn data_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        Self::data_arc(self)
    }

    #[inline]
    fn data_arc_opt<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        Self::data_arc_opt(self)
    }

    #[inline]
    fn context_data(&self) -> ContextData {
        Self::context_data(self)
    }

    #[inline]
    fn local<T: Send + Sync + 'static>(&self) -> Result<&T, Error> {
        Self::local(self)
    }

    #[inline]
    fn local_opt<T: Send + Sync + 'static>(&self) -> Option<&T> {
        Self::local_opt(self)
    }

    #[inline]
    fn local_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        Self::local_arc(self)
    }

    #[inline]
    fn local_context(&self) -> &LocalContext {
        Self::local_context(self)
    }

    #[inline]
    fn loader<L: BatchLoader + 'static>(&self) -> Result<DataLoader<L>, Error> {
        Self::loader(self)
    }

    #[inline]
    fn loader_named<L: BatchLoader + 'static>(&self, name: &str) -> Result<DataLoader<L>, Error> {
        Self::loader_named(self, name)
    }

    #[inline]
    fn schema(&self) -> &Schema {
        Self::schema(self)
    }

    #[inline]
    fn request_extensions(&self) -> Option<&OrderedMap<String, Value>> {
        Self::request_extensions(self)
    }

    #[inline]
    fn selection_set(&self) -> SelectionSetLookahead<'_> {
        Self::selection_set(self)
    }

    #[inline]
    fn cancellation(&self) -> Option<&Cancellation> {
        Self::cancellation(self)
    }

    #[inline]
    fn deadline(&self) -> Option<Instant> {
        Self::deadline(self)
    }

    #[inline]
    fn remaining_timeout(&self) -> Option<Duration> {
        Self::remaining_timeout(self)
    }

    #[inline]
    fn is_cancelled(&self) -> bool {
        Self::is_cancelled(self)
    }

    #[inline]
    fn set_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        Self::set_response_header(self, name, value);
    }

    #[inline]
    fn append_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        Self::append_response_header(self, name, value);
    }

    #[inline]
    fn response_headers(&self) -> ResponseHeadersHandle {
        Self::response_headers(self)
    }

    #[inline]
    fn set_cache_hint(&self, hint: CacheHint) {
        Self::set_cache_hint(self, hint);
    }
}

/// Extract an owned value synchronously from any [`RequestCtx`] ([`Ctx`] or
/// [`EntityCtx`]).
///
/// Implement this once instead of duplicating [`FromCtx`] and [`FromEntityCtx`]
/// for extractors that only read shared request context (request/app data,
/// [`ContextData`], [`LocalContext`], dataloaders, schema, extensions, or
/// cancellation).
///
/// - In `artemis-schema-first` / `artemis-code-first` resolvers (`#[query]`,
///   `#[mutation]`, `#[resolver]`, `#[subscription]`, `#[entity]`, and
///   `#[entity(batch)]`), `#[extract] x: MyType` and
///   `#[extract] x: Option<MyType>` work directly with `FromRequestCtx` (no
///   bridge macro needed).
/// - For direct [`Ctx::extract`] / [`Ctx::extract_opt`] or
///   [`EntityCtx::extract`] / [`EntityCtx::extract_opt`] calls (or generic code
///   bounded by `FromCtx` / `FromEntityCtx`), also invoke
///   [`impl_from_request_ctx!`](crate::impl_from_request_ctx) to forward both
///   traits without breaking existing `Option<T>` blanket impls.
///
/// `Option<T>` implements `FromRequestCtx` for every `T: FromRequestCtx` by
/// delegating to [`FromRequestCtx::from_request_ctx_opt`]. Override
/// [`FromRequestCtx::from_request_ctx_opt`] when absence (`Ok(None)`) should
/// be distinguished from invalid data (`Err(_)`).
///
/// A hand-written [`FromCtx`] / [`FromEntityCtx`] impl on the same type takes
/// precedence for `#[extract]`, including for `Option<T>`. Such an impl does
/// not inherit a custom [`FromRequestCtx::from_request_ctx_opt`]: also override
/// [`FromCtx::from_ctx_opt`] / [`FromEntityCtx::from_entity_ctx_opt`], or their
/// defaults turn invalid data into `Ok(None)`.
/// [`impl_from_request_ctx!`](crate::impl_from_request_ctx) forwards both.
///
/// # Example
///
/// ```
/// use artemis_server::{Error, FromRequestCtx, RequestCtx, impl_from_request_ctx};
///
/// struct Locale(&'static str);
///
/// #[derive(Debug, PartialEq, Eq)]
/// struct Market(&'static str);
///
/// impl FromRequestCtx for Market {
///     fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
///         Ok(Self(ctx.data::<Locale>()?.0))
///     }
/// }
///
/// impl_from_request_ctx!(Market);
///
/// fn read_market(ctx: &impl RequestCtx) -> Result<Market, Error> {
///     Market::from_request_ctx(ctx)
/// }
/// # fn _check(c: &artemis_server::Ctx<'_>, e: &artemis_server::EntityCtx<'_>) -> Result<(), Error> {
/// #     let _ = read_market(c)?;
/// #     let _ = read_market(e)?;
/// #     Ok(())
/// # }
/// ```
#[diagnostic::on_unimplemented(
    note = "implement `FromRequestCtx` to share one extractor across both `Ctx` and `EntityCtx`, or implement `FromCtx` (resolvers) / `FromEntityCtx` (`#[entity]` functions) for context-specific extraction"
)]
pub trait FromRequestCtx: Sized {
    /// Extract `Self` synchronously from `ctx`.
    fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error>;

    /// Optional extraction used by `Option<Self>`, `#[extract] x: Option<Self>`,
    /// and [`RequestCtx::extract_opt`].
    ///
    /// The default implementation calls [`FromRequestCtx::from_request_ctx`]
    /// and turns any `Err` into `Ok(None)`. Override this when absence
    /// (`Ok(None)`) should not swallow validation or parsing errors (`Err(_)`).
    #[inline]
    fn from_request_ctx_opt(ctx: &impl RequestCtx) -> Result<Option<Self>, Error> {
        Ok(Self::from_request_ctx(ctx).ok())
    }
}

impl<T: FromRequestCtx> FromRequestCtx for Option<T> {
    #[inline]
    fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
        T::from_request_ctx_opt(ctx)
    }
}

/// Forward both [`FromCtx`](crate::FromCtx) and
/// [`FromEntityCtx`](crate::FromEntityCtx) (including `from_ctx_opt` and
/// `from_entity_ctx_opt`) to an existing
/// [`FromRequestCtx`](crate::FromRequestCtx) implementation.
///
/// Because [`FromCtx`](crate::FromCtx) and
/// [`FromEntityCtx`](crate::FromEntityCtx) already have blanket impls for
/// `Option<T>`, Rust's coherence rules forbid blanket-impl'ing them for all
/// `T: FromRequestCtx`. This macro bridges one or more concrete (or generic)
/// types in a single line while preserving custom
/// [`FromRequestCtx::from_request_ctx_opt`](crate::FromRequestCtx::from_request_ctx_opt)
/// error-propagation semantics.
///
/// Note that `#[extract]` parameters in `artemis-schema-first` and
/// `artemis-code-first` accept `FromRequestCtx` directly even without invoking
/// this macro. Use `impl_from_request_ctx!` when calling
/// [`Ctx::extract`](crate::Ctx::extract) /
/// [`EntityCtx::extract`](crate::EntityCtx::extract) or satisfying `FromCtx` /
/// `FromEntityCtx` trait bounds.
///
/// # Forms
///
/// - Single type: `impl_from_request_ctx!(MyType);`
/// - Multiple types: `impl_from_request_ctx!(TypeA, TypeB);`
/// - Generic type: `impl_from_request_ctx!(for [T: Clone + Send + Sync + 'static] Wrap<T>);`
/// - Generic type with `where` clause:
///   `impl_from_request_ctx!(for [T] Wrap<T> where T: Clone + Send + Sync + 'static);`
///
/// # Example
///
/// ```
/// use artemis_server::{Error, FromCtx, FromEntityCtx, FromRequestCtx, RequestCtx, impl_from_request_ctx};
///
/// struct Tenant(String);
///
/// impl FromRequestCtx for Tenant {
///     fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
///         Ok(Self(ctx.data::<String>()?.clone()))
///     }
/// }
///
/// impl_from_request_ctx!(Tenant);
///
/// fn _assert_bounds<T: FromCtx + FromEntityCtx>() {}
/// _assert_bounds::<Tenant>();
/// ```
#[macro_export]
macro_rules! impl_from_request_ctx {
    (
        for [ $($generics:tt)+ ] $ty:ty
        $(where $($where_clause:tt)+)?
    ) => {
        impl<$($generics)+> $crate::FromCtx for $ty
        $(where $($where_clause)+)?
        {
            #[inline]
            fn from_ctx(ctx: &$crate::Ctx<'_>) -> $crate::Result<Self> {
                <Self as $crate::FromRequestCtx>::from_request_ctx(ctx)
            }

            #[inline]
            fn from_ctx_opt(
                ctx: &$crate::Ctx<'_>,
            ) -> $crate::Result<::core::option::Option<Self>> {
                <Self as $crate::FromRequestCtx>::from_request_ctx_opt(ctx)
            }
        }

        impl<$($generics)+> $crate::FromEntityCtx for $ty
        $(where $($where_clause)+)?
        {
            #[inline]
            fn from_entity_ctx(ctx: &$crate::EntityCtx<'_>) -> $crate::Result<Self> {
                <Self as $crate::FromRequestCtx>::from_request_ctx(ctx)
            }

            #[inline]
            fn from_entity_ctx_opt(
                ctx: &$crate::EntityCtx<'_>,
            ) -> $crate::Result<::core::option::Option<Self>> {
                <Self as $crate::FromRequestCtx>::from_request_ctx_opt(ctx)
            }
        }
    };
    ($($ty:ty),+ $(,)?) => {
        $(
            impl $crate::FromCtx for $ty {
                #[inline]
                fn from_ctx(ctx: &$crate::Ctx<'_>) -> $crate::Result<Self> {
                    <Self as $crate::FromRequestCtx>::from_request_ctx(ctx)
                }

                #[inline]
                fn from_ctx_opt(
                    ctx: &$crate::Ctx<'_>,
                ) -> $crate::Result<::core::option::Option<Self>> {
                    <Self as $crate::FromRequestCtx>::from_request_ctx_opt(ctx)
                }
            }

            impl $crate::FromEntityCtx for $ty {
                #[inline]
                fn from_entity_ctx(ctx: &$crate::EntityCtx<'_>) -> $crate::Result<Self> {
                    <Self as $crate::FromRequestCtx>::from_request_ctx(ctx)
                }

                #[inline]
                fn from_entity_ctx_opt(
                    ctx: &$crate::EntityCtx<'_>,
                ) -> $crate::Result<::core::option::Option<Self>> {
                    <Self as $crate::FromRequestCtx>::from_request_ctx_opt(ctx)
                }
            }
        )+
    };
}

impl FromRequestCtx for ContextData {
    #[inline]
    fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
        Ok(ctx.context_data())
    }
}

impl FromRequestCtx for LocalContext {
    #[inline]
    fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
        Ok(ctx.local_context().clone())
    }
}

/// Extract an owned value synchronously from a resolver's [`Ctx`].
///
/// Implement this for field-specific extractors that need [`Ctx`]-only APIs
/// (arguments, parent, field definition, response path). For extractors that
/// only read data shared with [`EntityCtx`], implement [`FromRequestCtx`]
/// instead (and optionally invoke
/// [`impl_from_request_ctx!`](crate::impl_from_request_ctx) to also satisfy
/// `FromCtx` and `FromEntityCtx`).
///
/// Consume extractors via `#[extract]` parameters in
/// `artemis-schema-first` / `artemis-code-first` or directly via
/// [`Ctx::extract`] / [`Ctx::extract_opt`].
///
/// In `async fn` resolvers, `#[extract]` runs [`FromCtx::from_ctx`]
/// synchronously *before* the returned future starts, keeping the future
/// `'static` with zero lifetime issues and propagating extraction errors before
/// polling.
///
/// `Option<T>` implements `FromCtx` for every `T: FromCtx` by delegating to
/// [`FromCtx::from_ctx_opt`], so `#[extract] x: Option<MyType>` works out of
/// the box. Override [`FromCtx::from_ctx_opt`] when absence (`Ok(None)`)
/// should be distinguished from invalid data (`Err(_)`).
#[diagnostic::on_unimplemented(
    note = "implement `FromRequestCtx` (with `artemis_server::impl_from_request_ctx!({Self});` for `ctx.extract()`) to share one extractor across both `Ctx` and `EntityCtx`, or implement `FromCtx` directly"
)]
pub trait FromCtx: Sized {
    /// Extract `Self` synchronously from `ctx`.
    fn from_ctx(ctx: &Ctx<'_>) -> Result<Self, Error>;

    /// Optional extraction used by `Option<Self>` and [`Ctx::extract_opt`].
    ///
    /// The default implementation calls [`FromCtx::from_ctx`] and turns any
    /// `Err` into `Ok(None)`. Override this when absence (`Ok(None)`) should
    /// not swallow validation or parsing errors (`Err(_)`).
    #[inline]
    fn from_ctx_opt(ctx: &Ctx<'_>) -> Result<Option<Self>, Error> {
        Ok(Self::from_ctx(ctx).ok())
    }
}

impl<T: FromCtx> FromCtx for Option<T> {
    #[inline]
    fn from_ctx(ctx: &Ctx<'_>) -> Result<Self, Error> {
        T::from_ctx_opt(ctx)
    }
}

/// Extract an owned value synchronously from a federation entity resolver's
/// [`EntityCtx`].
///
/// The entity-resolver counterpart to [`FromCtx`], consumed via `#[extract]`
/// parameters in `#[entity]` / `#[entity(batch)]` functions or directly via
/// [`EntityCtx::extract`] / [`EntityCtx::extract_opt`]. For extractors that
/// only read data shared with [`Ctx`], implement [`FromRequestCtx`] instead
/// (and optionally invoke
/// [`impl_from_request_ctx!`](crate::impl_from_request_ctx) to also satisfy
/// `FromCtx` and `FromEntityCtx`).
///
/// `Option<T>` implements `FromEntityCtx` for every `T: FromEntityCtx` by
/// delegating to [`FromEntityCtx::from_entity_ctx_opt`].
#[diagnostic::on_unimplemented(
    note = "implement `FromRequestCtx` (with `artemis_server::impl_from_request_ctx!({Self});` for `ctx.extract()`) to share one extractor across both `Ctx` and `EntityCtx`, or implement `FromEntityCtx` directly"
)]
pub trait FromEntityCtx: Sized {
    /// Extract `Self` synchronously from `ctx`.
    fn from_entity_ctx(ctx: &EntityCtx<'_>) -> Result<Self, Error>;

    /// Optional extraction used by `Option<Self>` and
    /// [`EntityCtx::extract_opt`].
    ///
    /// The default implementation calls [`FromEntityCtx::from_entity_ctx`] and
    /// turns any `Err` into `Ok(None)`. Override this when absence (`Ok(None)`)
    /// should not swallow validation or parsing errors (`Err(_)`).
    #[inline]
    fn from_entity_ctx_opt(ctx: &EntityCtx<'_>) -> Result<Option<Self>, Error> {
        Ok(Self::from_entity_ctx(ctx).ok())
    }
}

impl<T: FromEntityCtx> FromEntityCtx for Option<T> {
    #[inline]
    fn from_entity_ctx(ctx: &EntityCtx<'_>) -> Result<Self, Error> {
        T::from_entity_ctx_opt(ctx)
    }
}

crate::impl_from_request_ctx!(ContextData, LocalContext);

#[cfg(test)]
mod scope_bug_tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Barrier};

    use artemis_core::RequestData;
    use artemis_dataloader::{BatchLoader, DataLoader};

    use super::*;
    use crate::loaders::LoaderFactory;

    #[derive(Clone)]
    struct DummyLoader;

    impl BatchLoader for DummyLoader {
        type Key = i64;
        type Value = i64;
        type Error = std::convert::Infallible;

        fn load_batch(
            &self,
            keys: &[i64],
        ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
            std::future::ready(Ok(keys.iter().map(|&k| (k, k)).collect()))
        }
    }

    fn dummy_shared() -> Arc<Shared> {
        Arc::new(Shared::new(
            AppData::default(),
            ErrorPolicy::default(),
            vec![LoaderFactory::typed::<DummyLoader, _>(|_| {
                DataLoader::new(DummyLoader)
            })],
            LoaderObserverConfig::None,
        ))
    }

    /// Bug RS-1a (TOCTOU + Relaxed ordering in `recycle_scope`):
    /// If a concurrent thread holds an `Arc<RequestScope>` clone, initializes
    /// `OnceLock`, and drops its clone concurrently with `recycle_scope`,
    /// `recycle_scope` must NEVER place an initialized `RequestScope` into
    /// `SPARE_SCOPE`.
    #[test]
    fn recycle_scope_never_recycles_concurrently_initialized_scope() {
        let shared = dummy_shared();

        for _ in 0..20_000 {
            let scope = Arc::new(RequestScope::new(shared.server_id));
            let worker_scope = Arc::clone(&scope);
            let worker_shared = Arc::clone(&shared);
            let barrier = Arc::new(Barrier::new(2));
            let worker_barrier = Arc::clone(&barrier);

            std::thread::scope(|s| {
                s.spawn(move || {
                    let worker_data = RequestData::new();
                    worker_barrier.wait();
                    let _ = worker_scope.loaders(&worker_shared, &worker_data);
                    drop(worker_scope);
                });
                barrier.wait();
                crate::scope::recycle_scope(scope);
            });

            let (next, _) = crate::scope::acquire_scope(true, false, shared.server_id);
            assert!(
                next.expect("scope acquired").is_unused(),
                "TOCTOU bug: SPARE_SCOPE returned an ALREADY-INITIALIZED RequestScope!"
            );
        }
    }

    /// Bug RS-1b (`Arc::strong_count(&scope) == 1` ignores `Weak` refs and
    /// lacks Acquire ordering; `Arc::get_mut` requires strict uniqueness):
    /// A scope with a live `Weak<RequestScope>` (which can be upgraded on
    /// another thread and initialized!) must NOT be recycled into `SPARE_SCOPE`.
    #[test]
    fn recycle_scope_does_not_recycle_while_weak_ref_exists() {
        let shared = dummy_shared();
        let data = RequestData::new();

        // Clear any leftover spare scope on this thread.
        let _ = crate::scope::acquire_scope(true, false, shared.server_id);

        let scope = Arc::new(RequestScope::new(shared.server_id));
        let weak = Arc::downgrade(&scope);
        crate::scope::recycle_scope(scope);

        // With `Arc::get_mut`, `scope` was dropped instead of recycled, so
        // `weak.upgrade()` returns `None` and the spare slot stays clean.
        if let Some(upgraded) = weak.upgrade() {
            let _ = upgraded.loaders(&shared, &data);
            drop(upgraded);
            let (next, _) = crate::scope::acquire_scope(true, false, shared.server_id);
            assert!(
                next.expect("scope acquired").is_unused(),
                "Weak reference upgraded and initialized a RequestScope sitting in SPARE_SCOPE!"
            );
        }
    }
}

#[cfg(test)]
mod join_all_sum_tests {
    use std::collections::HashMap;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};

    use artemis_core::{BatchDispatcher, RequestData};
    use artemis_dataloader::{BatchLoader, DataLoader};

    use super::*;
    use crate::loaders::LoaderFactory;

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    struct CountingPanicFuture {
        polls: Arc<AtomicUsize>,
    }

    impl Future for CountingPanicFuture {
        type Output = usize;

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<usize> {
            self.polls.fetch_add(1, Ordering::SeqCst);
            panic!("boom in child dispatch");
        }
    }

    fn panic_message(payload: &(dyn Any + Send)) -> String {
        if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_owned()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            String::new()
        }
    }

    /// Bug 1: `JoinAllSum` must panic on re-poll after returning `Poll::Ready`
    /// instead of silently returning `Poll::Ready(total)` a second time.
    #[test]
    fn join_all_sum_repoll_after_completion_panics() {
        let mut fut = JoinAllSum::new(vec![
            Some(Box::pin(std::future::ready(2))),
            Some(Box::pin(std::future::ready(3))),
        ]);
        let mut cx = Context::from_waker(Waker::noop());

        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Ready(5));
        assert_eq!(fut.phase(), JoinPhase::Completed);

        let repoll = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        let payload = repoll.expect_err("re-poll after completion must panic");
        let msg = panic_message(payload.as_ref());
        assert!(
            msg.contains("JoinAllSum polled after completion"),
            "expected completed panic, got {msg:?}"
        );
    }

    /// Bug 2: A caught panic inside `JoinAllSum::poll` must drop all sibling
    /// futures immediately during unwind and trap any subsequent re-poll
    /// without re-polling the panicked child.
    #[test]
    fn join_all_sum_caught_panic_drops_sibling_and_traps_repoll() {
        let sibling_dropped = Arc::new(AtomicBool::new(false));
        let flag = DropFlag(Arc::clone(&sibling_dropped));
        let panicker_polls = Arc::new(AtomicUsize::new(0));

        let panicker: BoxFuture<'static, usize> = Box::pin(CountingPanicFuture {
            polls: Arc::clone(&panicker_polls),
        });
        let sibling: BoxFuture<'static, usize> = Box::pin(async move {
            let _flag = flag;
            std::future::pending::<usize>().await
        });

        let mut fut = JoinAllSum::new(vec![Some(panicker), Some(sibling)]);
        let mut cx = Context::from_waker(Waker::noop());

        let first = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        assert!(first.is_err(), "expected panic from slot 0");
        assert_eq!(fut.phase(), JoinPhase::Completed);
        assert!(
            sibling_dropped.load(Ordering::SeqCst),
            "sibling future must be dropped immediately during unwind while JoinAllSum is still alive"
        );

        let repoll = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        let payload = repoll.expect_err("re-poll after caught panic must panic");
        let msg = panic_message(payload.as_ref());
        assert!(
            msg.contains("JoinAllSum polled after completion"),
            "expected completed panic, got {msg:?}"
        );
        assert_eq!(
            panicker_polls.load(Ordering::SeqCst),
            1,
            "panicked child future must never be re-polled"
        );
    }

    /// Bug 2 (end-to-end via `RequestScope::dispatch`): when loader 0 has an
    /// active in-flight `DispatchFuture`/`DispatchGuard` (`Poll::Pending`) and
    /// loader 1 panics inside `load_batch` with the unwind caught, sibling
    /// loader 0's `DispatchFuture`/`DispatchGuard` drops immediately during
    /// unwind, aborting its pending `load` waiter instead of leaving it alive.
    #[test]
    fn join_all_sum_caught_panic_via_request_scope_drops_sibling_loader_guard() {
        #[derive(Clone)]
        struct PanickingLoader;
        impl BatchLoader for PanickingLoader {
            type Key = i64;
            type Value = i64;
            type Error = std::convert::Infallible;
            fn load_batch(
                &self,
                _keys: &[i64],
            ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
                std::future::poll_fn(|_| panic!("boom in loader 1 batch"))
            }
        }

        #[derive(Clone)]
        struct PendingSiblingLoader {
            dropped: Arc<AtomicBool>,
        }
        impl BatchLoader for PendingSiblingLoader {
            type Key = i64;
            type Value = i64;
            type Error = std::convert::Infallible;
            fn load_batch(
                &self,
                _keys: &[i64],
            ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
                let flag = DropFlag(Arc::clone(&self.dropped));
                async move {
                    let _flag = flag;
                    std::future::pending::<Result<HashMap<i64, i64>, Self::Error>>().await
                }
            }
        }

        let sibling_batch_dropped = Arc::new(AtomicBool::new(false));
        let dropped_for_factory = Arc::clone(&sibling_batch_dropped);
        let shared = Arc::new(Shared::new(
            AppData::default(),
            ErrorPolicy::default(),
            vec![
                // Register PendingSiblingLoader at slot 0 so its `dispatch()`
                // starts `load_batch` and arms its `DispatchGuard` before
                // slot 1 (`PanickingLoader`) panics on the same poll pass.
                LoaderFactory::typed::<PendingSiblingLoader, _>(move |_| {
                    DataLoader::new(PendingSiblingLoader {
                        dropped: Arc::clone(&dropped_for_factory),
                    })
                }),
                LoaderFactory::typed::<PanickingLoader, _>(|_| DataLoader::new(PanickingLoader)),
            ],
            LoaderObserverConfig::None,
        ));
        let data = RequestData::new();
        let scope = RequestScope::new(shared.server_id);
        let loaders = scope.loaders(&shared, &data);
        let l0 = loaders
            .get_typed::<PendingSiblingLoader>(0)
            .expect("loader 0");
        let l1 = loaders.get_typed::<PanickingLoader>(1).expect("loader 1");

        let mut cx = Context::from_waker(Waker::noop());
        let mut req0 = Box::pin(l0.load(1));
        let mut req1 = std::pin::pin!(l1.load(2));
        assert!(matches!(req0.as_mut().poll(&mut cx), Poll::Pending));
        assert!(matches!(req1.as_mut().poll(&mut cx), Poll::Pending));

        let mut dispatch_fut = scope.dispatch();
        let res = catch_unwind(AssertUnwindSafe(|| dispatch_fut.as_mut().poll(&mut cx)));
        assert!(res.is_err(), "expected panic from loader 1");
        assert!(
            sibling_batch_dropped.load(Ordering::SeqCst),
            "sibling loader 0 DispatchFuture/load_batch must drop immediately during unwind"
        );
        // Sibling loader 0's waiter must already see dispatch cancellation
        // (its DispatchGuard dropped during unwind while `dispatch_fut` is still alive).
        let waiter_res = catch_unwind(AssertUnwindSafe(|| req0.as_mut().poll(&mut cx)));
        let waiter_payload = waiter_res
            .expect_err("sibling loader waiter must be aborted immediately during unwind");
        assert!(
            panic_message(waiter_payload.as_ref()).contains("dispatch was cancelled or panicked"),
            "expected aborted dispatch waiter"
        );
        // Keep `dispatch_fut` alive across the assertions above.
        let repoll = catch_unwind(AssertUnwindSafe(|| dispatch_fut.as_mut().poll(&mut cx)));
        assert!(
            repoll.is_err(),
            "re-polling dispatch_fut after panic must trap"
        );
    }

    /// Bug 3: `JoinAllSum` must accumulate counts with `saturating_add`
    /// instead of unchecked `+=`.
    #[test]
    fn join_all_sum_saturates_total_without_overflow() {
        let mut fut = JoinAllSum::new(vec![
            Some(Box::pin(std::future::ready(usize::MAX))),
            Some(Box::pin(std::future::ready(1))),
        ]);
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Ready(usize::MAX));
    }

    #[test]
    fn join_all_sum_multi_poll_pending_then_ready_and_empty_traps() {
        let ready = Arc::new(AtomicBool::new(false));
        let ready_flag = Arc::clone(&ready);
        let delayed: BoxFuture<'static, usize> = Box::pin(std::future::poll_fn(move |_| {
            if ready_flag.load(Ordering::SeqCst) {
                Poll::Ready(4)
            } else {
                Poll::Pending
            }
        }));
        let mut fut = JoinAllSum::new(vec![Some(Box::pin(std::future::ready(3))), Some(delayed)]);
        let mut cx = Context::from_waker(Waker::noop());

        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending);
        assert_eq!(fut.phase(), JoinPhase::Running);

        ready.store(true, Ordering::SeqCst);
        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Ready(7));
        assert_eq!(fut.phase(), JoinPhase::Completed);

        // Even an empty JoinAllSum completes once and traps on re-poll.
        let mut empty = JoinAllSum::new(Vec::new());
        assert_eq!(Pin::new(&mut empty).poll(&mut cx), Poll::Ready(0));
        let repoll = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut empty).poll(&mut cx)));
        assert!(repoll.is_err());
    }
}
