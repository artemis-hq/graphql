use std::any::{Any, TypeId, type_name};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use artemis_core::{Cancellation, OrderedMap, RequestData, Value};

use crate::error::Error;

/// Small-table linear scan threshold for `AppData::Many` lookup (matching
/// `artemis_core::map::INDEX_THRESHOLD`).
const APP_DATA_INDEX_THRESHOLD: usize = 12;

static EMPTY_EXTENSIONS: OrderedMap<String, Value> = OrderedMap::new();

enum FoundAppEntry<'a> {
    Direct(&'a Arc<dyn Any + Send + Sync>),
    WrappedArc(&'a Arc<dyn Any + Send + Sync>),
}

/// Immutable application-level DI storage on [`super::Shared`].
///
/// The common cases (zero or one `app_data` value) avoid `OrderedMap`'s heap
/// `Vec` allocation at startup and avoid a pointer chase + redundant `TypeId`
/// comparison on every [`super::Ctx::data`] call. `Many` is `Arc`-wrapped so
/// cloning the application data into a [`ContextData`] is a single refcount
/// bump with no heap allocation, whatever the number of entries.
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

#[inline]
pub(super) fn lookup<'a, T: Send + Sync + 'static>(
    data: &'a RequestData,
    app: &'a AppData,
) -> Option<&'a T> {
    data.get::<T>().or_else(|| app.get::<T>())
}

#[inline]
pub(super) fn lookup_arc<T: Send + Sync + 'static>(
    data: &RequestData,
    app: &AppData,
) -> Option<Arc<T>> {
    data.get_arc::<T>().or_else(|| app.get_arc::<T>())
}

#[cold]
#[inline(never)]
pub(super) fn missing_data<T>() -> Error {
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
pub(super) fn missing_local<T>() -> Error {
    Error::internal_message(format!(
        "no local context value of type `{}` was provided by an ancestor field or request \
         (attach it with WithLocal::new or Request::local)",
        type_name::<T>()
    ))
}

/// Owned, `'static`, `Send + Sync` handle to a request's dependency-injection
/// data (per-request [`crate::Request::data`] shadowing server-wide
/// [`crate::ServerBuilder::app_data`]), request extensions, and cancellation
/// handle.
///
/// Creating or cloning one never clones a stored value: application data is
/// shared by a single refcount bump, and the request-scoped entry table is
/// copied (one small allocation when the request carries data, plus a
/// refcount bump per entry). Prefer [`super::Ctx::data_arc`] or a
/// `#[data] x: Arc<T>` parameter when a resolver only needs one value.
///
/// Unlike [`super::Ctx`] and [`super::EntityCtx`], `ContextData` does not
/// borrow from the resolver invocation, so `async fn` resolvers can accept it by
/// value (`data: ContextData` or `#[extract] data: ContextData` in
/// `artemis-schema-first` / `artemis-code-first`, or via
/// [`super::Ctx::context_data`] / [`super::EntityCtx::context_data`]) and share
/// helper functions across sync and async resolvers without lifetime
/// gymnastics.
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
    #[inline]
    pub(super) fn snapshot(
        request: &RequestData,
        app: &AppData,
        extensions: &OrderedMap<String, Value>,
    ) -> Self {
        Self {
            request: request.clone(),
            app: app.clone(),
            extensions: (!extensions.is_empty()).then(|| Arc::new(extensions.clone())),
        }
    }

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
