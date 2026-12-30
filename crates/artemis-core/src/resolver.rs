//! Dynamic resolver interfaces (`FieldResolver`, `TypeResolver`) and request-scoped
//! context data, mirroring `graphql-java`'s `DataFetcher` architecture.

use std::any::{Any, TypeId};
use std::borrow::Cow;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use artemis_parser as ast;

use crate::cache_control::{CacheHint, record_dynamic_cache_hint};
use crate::error::{ErrorSink, FieldError, PathSegment};
use crate::headers::{ResponseHeaderSink, ResponseHeadersHandle};
use crate::incremental::list_stream::{
    AsyncListStreamer, CollectListStream, ItemStream, ListStreamResolver, SyncListStreamer,
};
use crate::local_context::{LocalContext, ResolvedValue};
use crate::lookahead::SelectionSetLookahead;
use crate::map::OrderedMap;
use crate::subscription::{AsyncSubscriber, EventStream, SubscriptionResolver, SyncSubscriber};
use crate::timeout::Cancellation;
use crate::types::{FieldDef, ObjectType, Schema};
use crate::value::{ObjectField, TypedObject, Value};

/// Heap-allocated, `Send` boxed future used for async resolvers and batch dispatch.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Exhaustively matchable form of a [`ResolveFuture`], returned by
/// [`ResolveFuture::into_step`].
///
/// Lets executors, wrapping [`FieldResolver`]s, and [`crate::FieldWrapper`]
/// implementations branch synchronously vs. asynchronously with zero heap
/// allocation. Convert back with [`ResolveFuture::from`] (or [`Into::into`]).
#[must_use = "dropping a `ResolveStep` discards the resolved result or cancels the pending future"]
pub enum ResolveStep<'a> {
    /// Immediately resolved value or error (no boxing or polling overhead).
    Ready(Result<ResolvedValue, FieldError>),
    /// Asynchronous future producing a value or error.
    Pending(BoxFuture<'a, Result<ResolvedValue, FieldError>>),
}

impl std::fmt::Debug for ResolveStep<'_> {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ready(_) => f.debug_tuple("Ready").field(&format_args!("..")).finish(),
            Self::Pending(_) => f.debug_tuple("Pending").field(&format_args!("..")).finish(),
        }
    }
}

enum ResolveFutureState<'a> {
    Ready(Result<ResolvedValue, FieldError>),
    Pending(BoxFuture<'a, Result<ResolvedValue, FieldError>>),
    Done,
}

impl ResolveFutureState<'_> {
    /// Payload-free phase of this state, used to check the runtime state
    /// against [`resolve_future_transition`].
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn phase(&self) -> ResolveFuturePhase {
        match self {
            Self::Ready(_) => ResolveFuturePhase::Ready,
            Self::Pending(_) => ResolveFuturePhase::Pending,
            Self::Done => ResolveFuturePhase::Done,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ResolveFuturePhase {
    Ready,
    Pending,
    Done,
}

// `InnerPanic` and `Drop` have no runtime call site: unwinding and drop glue
// perform them implicitly, so only the transition tests construct them.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ResolveFutureEvent {
    PollEntered,
    InnerPending,
    InnerReady,
    InnerPanic,
    Map,
    IntoStep,
    Drop,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ResolveFutureAction {
    ReturnReady,
    PollInner,
    RestorePending,
    DropInnerReturnReady,
    DisposeOnUnwind,
    MapReady,
    MapPending,
    UnpackReady,
    UnpackPending,
    PanicDone,
    DropPayload,
    Noop,
    Invalid,
}

/// Pure transition table mirrored row-for-row by `spec/ResolveFuture.tla`
/// (3 phases × 7 events = 21 pairs).
///
/// `Pending` + `PollEntered` keeps the logical phase `Pending` while the inner
/// future is being polled. [`Future::poll`] parks the slot in `Done` for that
/// window, which nothing can observe through its exclusive borrow unless the
/// inner poll unwinds, and then `InnerPanic` makes `Done` the real phase.
#[deny(clippy::wildcard_enum_match_arm)]
const fn resolve_future_transition(
    phase: ResolveFuturePhase,
    event: ResolveFutureEvent,
) -> (ResolveFuturePhase, ResolveFutureAction) {
    match phase {
        ResolveFuturePhase::Ready => match event {
            ResolveFutureEvent::PollEntered => {
                (ResolveFuturePhase::Done, ResolveFutureAction::ReturnReady)
            }
            ResolveFutureEvent::InnerPending
            | ResolveFutureEvent::InnerReady
            | ResolveFutureEvent::InnerPanic => {
                (ResolveFuturePhase::Ready, ResolveFutureAction::Invalid)
            }
            ResolveFutureEvent::Map => (ResolveFuturePhase::Ready, ResolveFutureAction::MapReady),
            ResolveFutureEvent::IntoStep => {
                (ResolveFuturePhase::Done, ResolveFutureAction::UnpackReady)
            }
            ResolveFutureEvent::Drop => {
                (ResolveFuturePhase::Done, ResolveFutureAction::DropPayload)
            }
        },
        ResolveFuturePhase::Pending => match event {
            ResolveFutureEvent::PollEntered => {
                (ResolveFuturePhase::Pending, ResolveFutureAction::PollInner)
            }
            ResolveFutureEvent::InnerPending => (
                ResolveFuturePhase::Pending,
                ResolveFutureAction::RestorePending,
            ),
            ResolveFutureEvent::InnerReady => (
                ResolveFuturePhase::Done,
                ResolveFutureAction::DropInnerReturnReady,
            ),
            ResolveFutureEvent::InnerPanic => (
                ResolveFuturePhase::Done,
                ResolveFutureAction::DisposeOnUnwind,
            ),
            ResolveFutureEvent::Map => {
                (ResolveFuturePhase::Pending, ResolveFutureAction::MapPending)
            }
            ResolveFutureEvent::IntoStep => {
                (ResolveFuturePhase::Done, ResolveFutureAction::UnpackPending)
            }
            ResolveFutureEvent::Drop => {
                (ResolveFuturePhase::Done, ResolveFutureAction::DropPayload)
            }
        },
        ResolveFuturePhase::Done => match event {
            ResolveFutureEvent::PollEntered
            | ResolveFutureEvent::Map
            | ResolveFutureEvent::IntoStep => {
                (ResolveFuturePhase::Done, ResolveFutureAction::PanicDone)
            }
            ResolveFutureEvent::InnerPending
            | ResolveFutureEvent::InnerReady
            | ResolveFutureEvent::InnerPanic => {
                (ResolveFuturePhase::Done, ResolveFutureAction::Invalid)
            }
            ResolveFutureEvent::Drop => (ResolveFuturePhase::Done, ResolveFutureAction::Noop),
        },
    }
}

/// Return value of [`FieldResolver::resolve`].
///
/// Synchronous resolvers construct a ready result via [`ResolveFuture::ready`],
/// [`ResolveFuture::ok`], or [`ResolveFuture::err`] with zero heap allocation,
/// while async resolvers construct a pending future via
/// [`ResolveFuture::pending`], [`ResolveFuture::pending_value`], or
/// [`ResolveFuture::pending_boxed`].
///
/// Callers that want to branch synchronously vs. asynchronously without
/// allocating (such as [`crate::FieldWrapper`] implementations) can unpack a
/// freshly created `ResolveFuture` with [`ResolveFuture::into_step`].
///
/// # Panics
///
/// Like most futures, polling again after completion (or after an inner poll
/// panicked) panics.
#[must_use = "a `ResolveFuture` does nothing unless returned, awaited, or unpacked with `into_step`"]
pub struct ResolveFuture<'a>(ResolveFutureState<'a>);

const _: () =
    assert!(std::mem::size_of::<ResolveFuture<'_>>() == std::mem::size_of::<ResolveStep<'_>>());
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<ResolveFuture<'_>>() == 56);

impl std::fmt::Debug for ResolveFuture<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ResolveFuture")
            .field(&self.0.phase())
            .finish()
    }
}

impl<'a> ResolveFuture<'a> {
    /// Wrap a synchronous result without heap allocation. Accepts either a
    /// plain [`Value`] or a [`ResolvedValue`] carrying local context.
    #[inline]
    pub fn ready<V: Into<ResolvedValue>>(result: Result<V, FieldError>) -> Self {
        Self(ResolveFutureState::Ready(result.map(Into::into)))
    }

    /// Wrap an immediately ready `Ok` value without heap allocation.
    #[inline]
    pub fn ok<V: Into<ResolvedValue>>(value: V) -> Self {
        Self(ResolveFutureState::Ready(Ok(value.into())))
    }

    /// Wrap an immediately ready `Err` without heap allocation or turbofish
    /// type annotations.
    #[inline]
    pub fn err(error: FieldError) -> Self {
        Self(ResolveFutureState::Ready(Err(error)))
    }

    /// Wrap an async future producing a [`ResolvedValue`], boxing it once.
    ///
    /// If the future is already a [`BoxFuture`], use
    /// [`ResolveFuture::pending_boxed`] to avoid a second allocation.
    #[inline]
    pub fn pending<F>(fut: F) -> Self
    where
        F: Future<Output = Result<ResolvedValue, FieldError>> + Send + 'a,
    {
        Self(ResolveFutureState::Pending(Box::pin(fut)))
    }

    /// Wrap an async future producing a plain [`Value`], boxing it once.
    #[inline]
    pub fn pending_value<F>(fut: F) -> Self
    where
        F: Future<Output = Result<Value, FieldError>> + Send + 'a,
    {
        Self(ResolveFutureState::Pending(Box::pin(async move {
            fut.await.map(ResolvedValue::new)
        })))
    }

    /// Wrap an already-boxed [`BoxFuture`] without allocating a second box.
    #[inline]
    pub fn pending_boxed(fut: BoxFuture<'a, Result<ResolvedValue, FieldError>>) -> Self {
        Self(ResolveFutureState::Pending(fut))
    }

    /// Unpack a [`ResolveFuture`] into [`ResolveStep::Ready`] or
    /// [`ResolveStep::Pending`] with zero allocation.
    ///
    /// # Panics
    ///
    /// Panics if called after this `ResolveFuture` has already been polled to
    /// completion (or after an inner poll panicked).
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn into_step(self) -> ResolveStep<'a> {
        match self.0 {
            ResolveFutureState::Ready(res) => {
                debug_assert_eq!(
                    resolve_future_transition(
                        ResolveFuturePhase::Ready,
                        ResolveFutureEvent::IntoStep
                    ),
                    (ResolveFuturePhase::Done, ResolveFutureAction::UnpackReady)
                );
                ResolveStep::Ready(res)
            }
            ResolveFutureState::Pending(fut) => {
                debug_assert_eq!(
                    resolve_future_transition(
                        ResolveFuturePhase::Pending,
                        ResolveFutureEvent::IntoStep
                    ),
                    (ResolveFuturePhase::Done, ResolveFutureAction::UnpackPending)
                );
                ResolveStep::Pending(fut)
            }
            ResolveFutureState::Done => {
                debug_assert_eq!(
                    resolve_future_transition(
                        ResolveFuturePhase::Done,
                        ResolveFutureEvent::IntoStep
                    ),
                    (ResolveFuturePhase::Done, ResolveFutureAction::PanicDone)
                );
                panic!("ResolveFuture::into_step called after completion")
            }
        }
    }

    /// Return `true` if this future holds an immediately available synchronous
    /// result.
    #[inline]
    #[must_use]
    pub const fn is_ready(&self) -> bool {
        matches!(self.0, ResolveFutureState::Ready(_))
    }

    /// Return `true` if this future holds an active asynchronous future.
    #[inline]
    #[must_use]
    pub const fn is_pending(&self) -> bool {
        matches!(self.0, ResolveFutureState::Pending(_))
    }

    /// Return `true` if this future has already completed (or unwound on a
    /// poll) and cannot be polled again.
    #[cfg_attr(not(test), allow(dead_code))]
    #[inline]
    #[must_use]
    pub(crate) const fn is_done(&self) -> bool {
        matches!(self.0, ResolveFutureState::Done)
    }

    /// Transform the resolved output synchronously when already ready, or after
    /// the inner future completes when pending.
    ///
    /// Never allocates when ready. When pending, the inner boxed future and `f`
    /// are moved into one new boxed future.
    ///
    /// # Panics
    ///
    /// Panics if called after this `ResolveFuture` has already been polled to
    /// completion (or after an inner poll panicked).
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn map<F>(self, f: F) -> Self
    where
        F: FnOnce(Result<ResolvedValue, FieldError>) -> Result<ResolvedValue, FieldError>
            + Send
            + 'a,
    {
        match self.0 {
            ResolveFutureState::Ready(res) => {
                let mapped = ResolveFutureState::Ready(f(res));
                debug_assert_eq!(
                    resolve_future_transition(ResolveFuturePhase::Ready, ResolveFutureEvent::Map),
                    (mapped.phase(), ResolveFutureAction::MapReady)
                );
                Self(mapped)
            }
            ResolveFutureState::Pending(fut) => {
                let mapped = ResolveFutureState::Pending(Box::pin(async move { f(fut.await) }));
                debug_assert_eq!(
                    resolve_future_transition(ResolveFuturePhase::Pending, ResolveFutureEvent::Map),
                    (mapped.phase(), ResolveFutureAction::MapPending)
                );
                Self(mapped)
            }
            ResolveFutureState::Done => {
                debug_assert_eq!(
                    resolve_future_transition(ResolveFuturePhase::Done, ResolveFutureEvent::Map),
                    (ResolveFuturePhase::Done, ResolveFutureAction::PanicDone)
                );
                panic!("ResolveFuture::map called after completion")
            }
        }
    }

    /// Transform only the [`Value`] of the resolved output while preserving any
    /// attached [`crate::LocalContextTree`].
    ///
    /// # Panics
    ///
    /// Panics if called after this `ResolveFuture` has already been polled to
    /// completion (or after an inner poll panicked).
    #[inline]
    pub fn map_value<F>(self, f: F) -> Self
    where
        F: FnOnce(Result<Value, FieldError>) -> Result<Value, FieldError> + Send + 'a,
    {
        self.map(move |res| match res {
            Ok(ResolvedValue {
                value,
                local_updates,
            }) => f(Ok(value)).map(|v| ResolvedValue::with_local_updates(v, local_updates)),
            Err(e) => f(Err(e)).map(ResolvedValue::new),
        })
    }
}

impl<'a> From<ResolveStep<'a>> for ResolveFuture<'a> {
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn from(step: ResolveStep<'a>) -> Self {
        match step {
            ResolveStep::Ready(res) => Self(ResolveFutureState::Ready(res)),
            ResolveStep::Pending(fut) => Self(ResolveFutureState::Pending(fut)),
        }
    }
}

impl Future for ResolveFuture<'_> {
    type Output = Result<ResolvedValue, FieldError>;

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut self.get_mut().0;
        match std::mem::replace(this, ResolveFutureState::Done) {
            ResolveFutureState::Ready(res) => {
                debug_assert_eq!(
                    resolve_future_transition(
                        ResolveFuturePhase::Ready,
                        ResolveFutureEvent::PollEntered
                    ),
                    (this.phase(), ResolveFutureAction::ReturnReady)
                );
                Poll::Ready(res)
            }
            ResolveFutureState::Pending(mut fut) => {
                debug_assert_eq!(
                    resolve_future_transition(
                        ResolveFuturePhase::Pending,
                        ResolveFutureEvent::PollEntered
                    ),
                    (ResolveFuturePhase::Pending, ResolveFutureAction::PollInner)
                );
                match fut.as_mut().poll(cx) {
                    Poll::Pending => {
                        *this = ResolveFutureState::Pending(fut);
                        debug_assert_eq!(
                            resolve_future_transition(
                                ResolveFuturePhase::Pending,
                                ResolveFutureEvent::InnerPending
                            ),
                            (this.phase(), ResolveFutureAction::RestorePending)
                        );
                        Poll::Pending
                    }
                    Poll::Ready(res) => {
                        debug_assert_eq!(
                            resolve_future_transition(
                                ResolveFuturePhase::Pending,
                                ResolveFutureEvent::InnerReady
                            ),
                            (this.phase(), ResolveFutureAction::DropInnerReturnReady)
                        );
                        drop(fut);
                        Poll::Ready(res)
                    }
                }
            }
            ResolveFutureState::Done => {
                debug_assert_eq!(
                    resolve_future_transition(
                        ResolveFuturePhase::Done,
                        ResolveFutureEvent::PollEntered
                    ),
                    (this.phase(), ResolveFutureAction::PanicDone)
                );
                panic!("ResolveFuture polled after completion")
            }
        }
    }
}

enum FoundEntry<'a> {
    Direct(&'a Arc<dyn Any + Send + Sync>),
    WrappedArc(&'a Arc<dyn Any + Send + Sync>),
}

/// Request-scoped heterogeneous context container (e.g. auth claims, DB pool,
/// standalone `artemis_dataloader::LoaderRegistry`), indexed by concrete Rust
/// [`TypeId`].
#[derive(Default, Clone)]
pub struct RequestData {
    entries: OrderedMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl std::fmt::Debug for RequestData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestData")
            .field("entry_count", &self.entries.len())
            .finish()
    }
}

impl RequestData {
    /// Create an empty `RequestData` map.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the number of stored entries.
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Return `true` if no entries are stored.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Insert a value of type `T`, replacing any existing value of the same type.
    ///
    /// If an `Arc<T>` is passed here by mistake, [`RequestData::get::<T>()`],
    /// [`RequestData::get_arc::<T>()`], [`RequestData::contains::<T>()`], and
    /// [`RequestData::remove::<T>()`] transparently find it; prefer
    /// [`RequestData::insert_arc`] to avoid the extra outer `Arc` wrapper.
    /// Direct `T` entries (via `insert` or `insert_arc`) take precedence over
    /// wrapped `Arc<T>` entries.
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) -> &mut Self {
        self.entries.insert(TypeId::of::<T>(), Arc::new(value));
        self
    }

    /// Insert an already `Arc`-wrapped value of type `T` without an extra
    /// outer `Arc` wrapper.
    ///
    /// Keyed by the inner type `T`, **not** `Arc<T>`. Direct `T` entries take
    /// precedence over any wrapped `Arc<T>` entry inserted via
    /// [`RequestData::insert`].
    pub fn insert_arc<T: Send + Sync + 'static>(&mut self, value: Arc<T>) -> &mut Self {
        self.entries.insert(TypeId::of::<T>(), value);
        self
    }

    /// Builder-style variant of [`RequestData::insert`].
    ///
    /// Passing an `Arc<T>` is transparently found by
    /// [`RequestData::get::<T>()`] / [`RequestData::get_arc::<T>()`]; prefer
    /// [`RequestData::with_arc`] to avoid the extra outer `Arc` wrapper.
    pub fn with<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.insert(value);
        self
    }

    /// Builder-style variant of [`RequestData::insert_arc`].
    pub fn with_arc<T: Send + Sync + 'static>(mut self, value: Arc<T>) -> Self {
        self.insert_arc(value);
        self
    }

    /// Return `true` if a value of type `T` (or a wrapped `Arc<T>` fallback)
    /// is present.
    #[inline]
    pub fn contains<T: Send + Sync + 'static>(&self) -> bool {
        if self.entries.is_empty() {
            return false;
        }
        self.find_entry(TypeId::of::<T>(), TypeId::of::<Arc<T>>())
            .is_some()
    }

    /// Retrieve a reference to a stored value of type `T`.
    ///
    /// Direct `T` entries (via [`RequestData::insert`] or
    /// [`RequestData::insert_arc`]) take precedence; if absent, a wrapped
    /// `Arc<T>` inserted via `insert(Arc::new(value))` is transparently
    /// unwrapped.
    #[inline]
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        if self.entries.is_empty() {
            return None;
        }
        match self.find_entry(TypeId::of::<T>(), TypeId::of::<Arc<T>>())? {
            FoundEntry::Direct(entry) => entry.downcast_ref::<T>(),
            FoundEntry::WrappedArc(entry) => entry.downcast_ref::<Arc<T>>().map(Arc::as_ref),
        }
    }

    /// Retrieve a cloned `Arc<T>` for a stored value of type `T`.
    ///
    /// Direct `T` entries take precedence; if absent, a wrapped `Arc<T>`
    /// inserted via `insert(Arc::new(value))` is transparently cloned (same
    /// inner allocation).
    #[inline]
    pub fn get_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        if self.entries.is_empty() {
            return None;
        }
        match self.find_entry(TypeId::of::<T>(), TypeId::of::<Arc<T>>())? {
            FoundEntry::Direct(entry) => Arc::clone(entry).downcast::<T>().ok(),
            FoundEntry::WrappedArc(entry) => entry.downcast_ref::<Arc<T>>().map(Arc::clone),
        }
    }

    #[inline(never)]
    fn find_entry(&self, direct_id: TypeId, arc_id: TypeId) -> Option<FoundEntry<'_>> {
        if self.entries.is_empty() {
            return None;
        }
        if self.entries.len() <= crate::map::INDEX_THRESHOLD {
            let mut wrapped = None;
            for (k, v) in self.entries.as_slice() {
                if *k == direct_id {
                    return Some(FoundEntry::Direct(v));
                }
                if *k == arc_id {
                    wrapped = Some(v);
                }
            }
            return wrapped.map(FoundEntry::WrappedArc);
        }
        if let Some(entry) = self.entries.get(&direct_id) {
            return Some(FoundEntry::Direct(entry));
        }
        self.entries.get(&arc_id).map(FoundEntry::WrappedArc)
    }

    /// Remove and return the stored value of type `T`, if present.
    ///
    /// Returns what [`RequestData::get_arc::<T>()`] would have returned and
    /// removes both the direct `T` entry and any wrapped `Arc<T>` entry, so no
    /// value of type `T` can be found afterwards.
    pub fn remove<T: Send + Sync + 'static>(&mut self) -> Option<Arc<T>> {
        let direct = self.entries.shift_remove(&TypeId::of::<T>());
        let wrapped = self.entries.shift_remove(&TypeId::of::<Arc<T>>());
        if let Some(arc) = direct {
            return arc.downcast::<T>().ok();
        }
        wrapped
            .and_then(|outer| outer.downcast::<Arc<T>>().ok())
            .map(Arc::unwrap_or_clone)
    }
}

/// Execution context passed to every [`FieldResolver::resolve`] invocation.
pub struct ResolveContext<'a> {
    /// The GraphQL schema being executed against.
    pub schema: &'a Schema,
    /// The resolved parent value (`Value::Null` or root value at operation root).
    pub parent: &'a Value,
    /// The concrete parent object type definition.
    pub parent_type: &'a ObjectType,
    /// The schema field definition being resolved.
    pub field_def: &'a FieldDef,
    /// The primary AST field node (first in source order).
    pub field_node: &'a ast::Field,
    /// All merged AST field nodes contributing to this response field.
    pub field_nodes: &'a [&'a ast::Field],
    /// Coerced field arguments (including defaults).
    pub arguments: &'a OrderedMap<String, Value>,
    /// Coerced operation variables.
    pub variables: &'a OrderedMap<String, Value>,
    /// Request-scoped `extensions` map (including any mutations made by
    /// `REQUEST`-phase [`crate::Instrumentation::on_request_start`] hooks via
    /// [`crate::RequestContext::extensions_mut`]).
    pub extensions: &'a OrderedMap<String, Value>,
    /// Current response path to this field.
    pub path: &'a [PathSegment],
    /// Request-scoped dependency-injection / context data.
    pub data: &'a RequestData,
    /// Subtree-scoped local context inherited from ancestor fields (and any
    /// initial local context on [`crate::ExecutionRequest`]).
    pub local_context: &'a LocalContext,
    /// The operation definition being executed.
    pub operation: &'a ast::OperationDefinition,
    /// Named fragment definitions in the document.
    pub fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    /// Execution-scoped error collector for errors beyond the resolver's own
    /// result (see [`ResolveContext::report_error_at`]).
    pub errors: &'a ErrorSink<'a>,
    /// Execution-scoped collector for outgoing HTTP response headers emitted
    /// by resolvers during execution.
    pub response_headers: &'a ResponseHeaderSink,
}

impl<'a> ResolveContext<'a> {
    /// Look up a coerced field argument by name.
    #[inline]
    pub fn arg_value(&self, name: &str) -> Option<&'a Value> {
        self.arguments.get(name)
    }

    /// Downcast `self.parent` to `&'a T` when it is a [`Value::Typed`] holding a `T`.
    #[inline]
    pub fn parent_downcast<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.parent.downcast_ref::<T>()
    }

    /// Clone `Arc<T>` from `self.parent` when it is a [`Value::Typed`] holding a `T`.
    #[inline]
    pub fn parent_downcast_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.parent.downcast_arc::<T>()
    }

    /// Return the underlying [`TypedObject`] trait object if `self.parent` is [`Value::Typed`].
    #[inline]
    pub fn parent_typed(&self) -> Option<&'a dyn TypedObject> {
        self.parent.as_typed().map(Arc::as_ref)
    }

    /// Request-scoped `extensions` map, including any mutations made by
    /// `REQUEST`-phase [`crate::Instrumentation::on_request_start`] hooks via
    /// [`crate::RequestContext::extensions_mut`].
    #[inline]
    pub const fn extensions(&self) -> &'a OrderedMap<String, Value> {
        self.extensions
    }

    /// Lazy lookahead view over this field's selection set.
    ///
    /// Constructing the view copies only references (zero heap allocation);
    /// AST traversal, fragment expansion, and `@skip`/`@include` evaluation
    /// run on demand when query methods are called.
    #[inline]
    pub fn selection_set(&self) -> SelectionSetLookahead<'a> {
        SelectionSetLookahead::new(
            self.schema,
            self.field_nodes,
            self.field_def.ty.type_name(),
            self.fragments,
            self.variables,
        )
    }

    /// Look up a request-scoped context value by type.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.data.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from request-scoped context data.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.data.get_arc::<T>()
    }

    /// Look up a subtree-scoped local context value by type.
    #[inline]
    pub fn local_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.local_context.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from subtree-scoped local context.
    #[inline]
    pub fn local_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.local_context.get_arc::<T>()
    }

    /// Cooperative cancellation and deadline handle for this request, if a
    /// timeout or deadline is active.
    #[inline]
    pub fn cancellation(&self) -> Option<&'a Cancellation> {
        self.data.get::<Cancellation>()
    }

    /// Absolute deadline for this request, if a timeout is configured.
    #[inline]
    pub fn deadline(&self) -> Option<Instant> {
        self.cancellation().and_then(Cancellation::deadline)
    }

    /// Remaining time until this request's deadline (`Some(Duration::ZERO)`
    /// once expired or cancelled, `None` if no timeout is configured).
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

    /// Set an outgoing HTTP response header, replacing any earlier value for
    /// the same header name.
    #[inline]
    pub fn set_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        self.response_headers.insert(name, value);
    }

    /// Append an outgoing HTTP response header value without removing earlier
    /// values for the same header name.
    #[inline]
    pub fn append_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        self.response_headers.append(name, value);
    }

    /// Obtain a cloneable `'static` handle for emitting response headers from
    /// an `async move` future.
    #[inline]
    pub fn response_headers_handle(&self) -> ResponseHeadersHandle {
        self.response_headers.handle()
    }

    /// Set a dynamic cache control hint for this field, mirroring Apollo
    /// Server's `info.cacheControl.setCacheHint({ maxAge, scope })`.
    ///
    /// Each `Some` component (`max_age`, `scope`) *replaces* this field's
    /// static `@cacheControl` (or default) component, so it may raise `maxAge`
    /// or relax `scope` to `PUBLIC` as well as tighten them; `None` leaves the
    /// component intact. Repeated calls on the same field path are
    /// last-write-wins per provided component. The overridden field policy
    /// then restricts the overall response policy like any other field
    /// (`min` `maxAge`, `PRIVATE` wins over `PUBLIC`), so it never loosens the
    /// response past another field's hint. In a list, each item is its own
    /// field path. A call made after the instrumentation has recorded the field
    /// (by an outer [`FieldWrapper`](crate::FieldWrapper), once its
    /// `next.resolve(ctx)` completed) can only tighten the recorded policy.
    ///
    /// A no-op when
    /// [`CacheControlInstrumentation`](crate::CacheControlInstrumentation) is
    /// not installed (a single request-data lookup) and on mutations,
    /// subscriptions, and incremental (`@defer` / `@stream`) executions.
    ///
    /// The hint goes to the execution owning
    /// [`response_headers`](Self::response_headers), so a hand-built context
    /// must reuse the executor's sink: with a standalone
    /// [`ResponseHeaderSink::new`] the hint is dropped.
    #[inline]
    pub fn set_cache_hint(&self, hint: CacheHint) {
        record_dynamic_cache_hint(
            self.data,
            self.response_headers.execution_id(),
            || self.path,
            hint,
        );
    }

    /// Report an additional error located at this field, at the response path
    /// of this field extended by `relative_path`.
    ///
    /// This lets a list-returning resolver fail individual items: return
    /// `Value::Null` for the failed (nullable) item and report its error at
    /// `[PathSegment::Index(i)]`, e.g. `["_entities", 3]`.
    pub fn report_error_at(&self, relative_path: &[PathSegment], error: FieldError) {
        let mut path = Vec::with_capacity(self.path.len() + relative_path.len());
        path.extend_from_slice(self.path);
        path.extend_from_slice(relative_path);
        self.errors
            .push_field_error(error, self.field_node.span, path);
    }

    /// Create a view of this context with `parent` replaced by a shorter-lived
    /// reference.
    #[inline]
    pub(crate) fn reborrow_with_parent<'p>(&self, parent: &'p Value) -> ResolveContext<'p>
    where
        'a: 'p,
    {
        ResolveContext {
            schema: self.schema,
            parent,
            parent_type: self.parent_type,
            field_def: self.field_def,
            field_node: self.field_node,
            field_nodes: self.field_nodes,
            arguments: self.arguments,
            variables: self.variables,
            extensions: self.extensions,
            path: self.path,
            data: self.data,
            local_context: self.local_context,
            operation: self.operation,
            fragments: self.fragments,
            errors: self.errors,
            response_headers: self.response_headers,
        }
    }

    /// Create a view of this context with `arguments` replaced by a shorter-lived
    /// reference (for example in an `ARGUMENT_DEFINITION` directive wrapper that
    /// rewrites coerced field arguments before delegating to an inner
    /// [`FieldResolver`]).
    #[inline]
    pub fn with_arguments<'b>(&self, arguments: &'b OrderedMap<String, Value>) -> ResolveContext<'b>
    where
        'a: 'b,
    {
        ResolveContext {
            schema: self.schema,
            parent: self.parent,
            parent_type: self.parent_type,
            field_def: self.field_def,
            field_node: self.field_node,
            field_nodes: self.field_nodes,
            arguments,
            variables: self.variables,
            extensions: self.extensions,
            path: self.path,
            data: self.data,
            local_context: self.local_context,
            operation: self.operation,
            fragments: self.fragments,
            errors: self.errors,
            response_headers: self.response_headers,
        }
    }
}

/// Owned AST field-node list for [`OwnedResolveContext`], staying
/// allocation-free for the common single-node case.
#[derive(Clone)]
pub(crate) enum OwnedFieldNodes<'a> {
    One(&'a ast::Field),
    // Boxed to keep `OwnedFieldNodes` 16 bytes on the common `One` path inside `OwnedResolveContext`.
    #[allow(clippy::box_collection)]
    Many(Box<Vec<&'a ast::Field>>),
}

impl<'a> OwnedFieldNodes<'a> {
    #[inline]
    pub(crate) fn first(&self) -> &'a ast::Field {
        match self {
            Self::One(f) => f,
            Self::Many(v) => v[0],
        }
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &[&'a ast::Field] {
        match self {
            Self::One(f) => std::slice::from_ref(f),
            Self::Many(v) => v.as_slice(),
        }
    }
}

/// Single borrowed response-path segment referencing an AST response name or list index.
#[derive(Clone, Copy)]
pub(crate) enum BorrowedPathSeg<'a> {
    Field(&'a str),
    Index(usize),
}

/// Default inline capacity of [`SavedPath`] for detached async continuations.
pub(crate) const SAVED_PATH_INLINE_CAP: usize = 3;

/// Inline capacity of [`OwnedResolveContext`]'s parent-path snapshot: excludes
/// the current field's own response name (reconstructed lazily from
/// `field_nodes.first()` when [`OwnedResolveContext::path`] is read), so
/// capacity `3` covers full depth-4 traversals such as
/// `["posts", i, "author", "org"]` with zero heap allocation while saving
/// 16 bytes inside every boxed `resolve_owned` future.
pub(crate) const OWNED_CTX_PARENT_PATH_INLINE_CAP: usize = 3;

/// Shared empty argument map returned by [`OwnedResolveContext::arguments`]
/// when the resolved field has no arguments.
static EMPTY_OWNED_ARGS: OrderedMap<String, Value> = OrderedMap::new();

/// Zero-allocation snapshot of a response path for depths `<= N`, spilling to
/// the heap only for deeper async continuations.
pub(crate) enum SavedPath<'a, const N: usize = SAVED_PATH_INLINE_CAP> {
    Inline {
        len: u8,
        segs: [BorrowedPathSeg<'a>; N],
    },
    Heap(Vec<BorrowedPathSeg<'a>>),
}

impl<'a, const N: usize> SavedPath<'a, N> {
    #[inline]
    pub(crate) fn from_borrowed_slice(slice: &[BorrowedPathSeg<'a>]) -> Self {
        if slice.len() <= N {
            let mut segs = [BorrowedPathSeg::Index(0); N];
            segs[..slice.len()].copy_from_slice(slice);
            #[allow(clippy::cast_possible_truncation)]
            Self::Inline {
                len: slice.len() as u8,
                segs,
            }
        } else {
            Self::Heap(slice.to_vec())
        }
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &[BorrowedPathSeg<'a>] {
        match self {
            Self::Inline { len, segs } => &segs[..usize::from(*len)],
            Self::Heap(v) => v.as_slice(),
        }
    }

    pub(crate) fn to_vec(&self) -> Vec<PathSegment> {
        let slice = self.as_slice();
        let mut out = Vec::with_capacity(slice.len());
        for seg in slice {
            match *seg {
                BorrowedPathSeg::Field(name) => out.push(PathSegment::Field(name.to_owned())),
                BorrowedPathSeg::Index(idx) => out.push(PathSegment::Index(idx)),
            }
        }
        out
    }

    pub(crate) fn to_vec_with_trailing_field(&self, field: &str) -> Vec<PathSegment> {
        let slice = self.as_slice();
        let mut out = Vec::with_capacity(slice.len() + 1);
        for seg in slice {
            match *seg {
                BorrowedPathSeg::Field(name) => out.push(PathSegment::Field(name.to_owned())),
                BorrowedPathSeg::Index(idx) => out.push(PathSegment::Index(idx)),
            }
        }
        out.push(PathSegment::Field(field.to_owned()));
        out
    }

    #[inline]
    pub(crate) fn into_default_cap_with_field(
        self,
        field: &'a str,
    ) -> SavedPath<'a, SAVED_PATH_INLINE_CAP> {
        match self {
            Self::Inline { len, segs } => {
                let n = usize::from(len);
                if n < SAVED_PATH_INLINE_CAP {
                    let mut out = [BorrowedPathSeg::Index(0); SAVED_PATH_INLINE_CAP];
                    out[..n].copy_from_slice(&segs[..n]);
                    out[n] = BorrowedPathSeg::Field(field);
                    #[allow(clippy::cast_possible_truncation)]
                    SavedPath::Inline {
                        len: (n + 1) as u8,
                        segs: out,
                    }
                } else {
                    let mut v = Vec::with_capacity(n + 1);
                    v.extend_from_slice(&segs[..n]);
                    v.push(BorrowedPathSeg::Field(field));
                    SavedPath::Heap(v)
                }
            }
            Self::Heap(mut v) => {
                v.push(BorrowedPathSeg::Field(field));
                SavedPath::Heap(v)
            }
        }
    }
}

/// Execution context that owns the per-field values (`parent`, `arguments`,
/// `local_context`) and an inline parent-path snapshot so an async
/// [`FieldResolver`] whose future borrows [`ResolveContext`] can move it into
/// one `async move` future via [`FieldResolver::resolve_owned`], staying on
/// the executor's single-box detached list-join path without allocating a
/// `Vec<PathSegment>` unless [`OwnedResolveContext::path`] is read.
pub struct OwnedResolveContext<'a> {
    pub(crate) exec: &'a crate::executor::ExecCtx<'a>,
    pub(crate) parent: Value,
    pub(crate) parent_type: &'a ObjectType,
    pub(crate) field_def: &'a FieldDef,
    pub(crate) field_nodes: OwnedFieldNodes<'a>,
    /// Boxed when non-empty so argument-free async fields (the common case)
    /// spend 8 bytes instead of 32 bytes inside every boxed resolver future.
    pub(crate) arguments: Option<Box<OrderedMap<String, Value>>>,
    /// Parent segments preceding this field's own response name (reconstructed
    /// from `field_nodes.first()` on demand).
    pub(crate) parent_path: SavedPath<'a, OWNED_CTX_PARENT_PATH_INLINE_CAP>,
    // Double-boxed to keep `path_cache` 16 bytes (instead of 24–32) while unpopulated.
    #[allow(clippy::box_collection)]
    pub(crate) path_cache: OnceLock<Box<Vec<PathSegment>>>,
    pub(crate) local_context: LocalContext,
}

impl<'a> OwnedResolveContext<'a> {
    /// The GraphQL schema being executed against.
    #[inline]
    pub const fn schema(&self) -> &'a Schema {
        self.exec.schema
    }

    /// The resolved parent value.
    #[inline]
    pub const fn parent(&self) -> &Value {
        &self.parent
    }

    /// Downcast `self.parent()` to `&T` when it is a [`Value::Typed`] holding a `T`.
    #[inline]
    pub fn parent_downcast<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.parent.downcast_ref::<T>()
    }

    /// Clone `Arc<T>` from `self.parent()` when it is a [`Value::Typed`] holding a `T`.
    #[inline]
    pub fn parent_downcast_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.parent.downcast_arc::<T>()
    }

    /// Return the underlying [`TypedObject`] trait object if `self.parent()` is [`Value::Typed`].
    #[inline]
    pub fn parent_typed(&self) -> Option<&dyn TypedObject> {
        self.parent.as_typed().map(Arc::as_ref)
    }

    /// The concrete parent object type definition.
    #[inline]
    pub const fn parent_type(&self) -> &'a ObjectType {
        self.parent_type
    }

    /// The schema field definition being resolved.
    #[inline]
    pub const fn field_def(&self) -> &'a FieldDef {
        self.field_def
    }

    /// All coerced field arguments.
    #[inline]
    pub const fn arguments(&self) -> &OrderedMap<String, Value> {
        match &self.arguments {
            Some(args) => args,
            None => &EMPTY_OWNED_ARGS,
        }
    }

    /// Look up a coerced field argument by name.
    #[inline]
    pub fn arg_value(&self, name: &str) -> Option<&Value> {
        self.arguments.as_deref().and_then(|a| a.get_str(name))
    }

    /// Lazy lookahead view over this field's selection set (zero allocation).
    #[inline]
    pub fn selection_set(&self) -> SelectionSetLookahead<'_> {
        SelectionSetLookahead::new(
            self.exec.schema,
            self.field_nodes.as_slice(),
            self.field_def.ty.type_name(),
            self.exec.fragments,
            self.exec.variables,
        )
    }

    /// Request-scoped dependency-injection / context data.
    #[inline]
    pub const fn data(&self) -> &'a RequestData {
        self.exec.data
    }

    /// Look up a request-scoped context value by type.
    #[inline]
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.exec.data.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from request-scoped context data.
    #[inline]
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.exec.data.get_arc::<T>()
    }

    /// Request-scoped `extensions` map, including any mutations made by
    /// `REQUEST`-phase [`crate::Instrumentation::on_request_start`] hooks via
    /// [`crate::RequestContext::extensions_mut`].
    #[inline]
    pub const fn extensions(&self) -> &'a OrderedMap<String, Value> {
        self.exec.extensions
    }

    /// Subtree-scoped local context inherited from ancestor fields.
    #[inline]
    pub const fn local_context(&self) -> &LocalContext {
        &self.local_context
    }

    /// Look up a subtree-scoped local context value by type.
    #[inline]
    pub fn local_opt<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.local_context.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from subtree-scoped local context.
    #[inline]
    pub fn local_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.local_context.get_arc::<T>()
    }

    /// Current response path to this field (materialized lazily on first call).
    #[inline]
    pub fn path(&self) -> &[PathSegment] {
        self.path_cache
            .get_or_init(|| {
                let first = self.field_nodes.first();
                let rname = first
                    .alias
                    .as_ref()
                    .map_or(first.name.as_str(), ast::Name::as_str);
                Box::new(self.parent_path.to_vec_with_trailing_field(rname))
            })
            .as_slice()
    }

    /// Report an additional error located at this field extended by
    /// `relative_path` (see [`ResolveContext::report_error_at`]).
    pub fn report_error_at(&self, relative_path: &[PathSegment], error: FieldError) {
        let base = self.path();
        let mut path = Vec::with_capacity(base.len() + relative_path.len());
        path.extend_from_slice(base);
        path.extend_from_slice(relative_path);
        self.exec
            .errors
            .push_field_error(error, self.field_nodes.first().span, path);
    }

    /// Set an outgoing HTTP response header, replacing any earlier value for
    /// the same header name.
    #[inline]
    pub fn set_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        self.exec.response_headers.insert(name, value);
    }

    /// Append an outgoing HTTP response header value without removing earlier
    /// values for the same header name.
    #[inline]
    pub fn append_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    ) {
        self.exec.response_headers.append(name, value);
    }

    /// Obtain a cloneable `'static` handle for emitting response headers from
    /// an `async move` future.
    #[inline]
    pub fn response_headers_handle(&self) -> ResponseHeadersHandle {
        self.exec.response_headers.handle()
    }

    /// Set a dynamic cache control hint for this field (see
    /// [`ResolveContext::set_cache_hint`]).
    #[inline]
    pub fn set_cache_hint(&self, hint: CacheHint) {
        record_dynamic_cache_hint(self.exec.data, self.exec.execution_id, || self.path(), hint);
    }

    /// Borrow a [`ResolveContext`] referencing the fields owned by `self`.
    #[inline]
    pub fn as_resolve_context(&self) -> ResolveContext<'_> {
        ResolveContext {
            schema: self.exec.schema,
            parent: &self.parent,
            parent_type: self.parent_type,
            field_def: self.field_def,
            field_node: self.field_nodes.first(),
            field_nodes: self.field_nodes.as_slice(),
            arguments: self.arguments(),
            variables: self.exec.variables,
            extensions: self.exec.extensions,
            path: self.path(),
            data: self.exec.data,
            local_context: &self.local_context,
            operation: self.exec.operation,
            fragments: self.exec.fragments,
            errors: &self.exec.errors,
            response_headers: &self.exec.response_headers,
        }
    }
}

/// Dynamic field resolver interface (the `graphql-java` `DataFetcher` analog).
///
/// Both `artemis-server` and `artemis-schema-first` target this trait.
pub trait FieldResolver: Send + Sync {
    /// Resolve a field value given the current [`ResolveContext`].
    ///
    /// For struct-based resolvers whose future does not need to borrow from
    /// [`ResolveContext`] across `.await`, prefer implementing
    /// [`DetachedCoreFieldResolver`] (or overriding
    /// [`FieldResolver::resolve_detached`] /
    /// [`FieldResolver::resolve_detached_borrowed`]) — or [`SyncFieldResolver`]
    /// for purely synchronous resolvers — so hot-path lists stay on the
    /// executor's detached fast path without cloning parent [`Value`]s or
    /// boxing an extra wrapper future.
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a>;

    /// Optional fast-path hook for resolvers whose result does not borrow from
    /// [`ResolveContext`] (such as [`SyncResolver`] and [`AsyncFnResolver`]).
    ///
    /// Returning `Some(fut)` lets the executor avoid cloning the parent value
    /// and boxing an extra wrapper future. Returning `None` falls back to
    /// [`FieldResolver::resolve`].
    #[inline]
    fn resolve_detached(&self, _ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        None
    }

    /// Like [`FieldResolver::resolve_detached`], but allows the returned
    /// future to borrow from `&self` (which lives for the duration of
    /// execution) instead of requiring `'static` (avoiding per-call `Arc`
    /// clones for wrapper resolvers).
    ///
    /// Defaults to calling [`FieldResolver::resolve_detached`].
    #[inline]
    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        self.resolve_detached(ctx)
    }

    /// Optional fast-path hook for async resolvers whose future borrows from
    /// [`ResolveContext`] (for example `artemis-server`'s `AsyncFieldResolver`):
    /// takes ownership of the per-field values from `ctx` so the resolver can
    /// move them into a single boxed future and stay on the executor's
    /// detached list-join path without an extra wrapper box.
    ///
    /// Returning `None` leaves `ctx` intact to fall through to
    /// [`FieldResolver::resolve_taking_args`] / [`FieldResolver::resolve`].
    #[inline]
    fn resolve_owned<'a>(
        &'a self,
        _ctx: &mut Option<OwnedResolveContext<'a>>,
    ) -> Option<ResolveFuture<'a>> {
        None
    }

    /// Optional fast-path hook for resolvers that consume coerced field
    /// `arguments` by value (avoiding deep clones of large input lists/objects
    /// such as federation `_entities(representations:)`).
    ///
    /// When invoked, `ctx.arguments` is empty and the coerced arguments are
    /// passed owned in `arguments`. Returning `Ok(fut)` consumes them;
    /// returning `Err(arguments)` hands them back to fall through to
    /// [`FieldResolver::resolve`].
    #[inline]
    fn resolve_taking_args<'a>(
        &'a self,
        _ctx: ResolveContext<'a>,
        arguments: OrderedMap<String, Value>,
    ) -> Result<ResolveFuture<'a>, OrderedMap<String, Value>> {
        Err(arguments)
    }

    /// Convert into a shared trait object without double-wrapping an existing
    /// [`Arc`].
    #[doc(hidden)]
    #[inline]
    fn into_shared(self) -> Arc<dyn FieldResolver>
    where
        Self: Sized + 'static,
    {
        Arc::new(self)
    }
}

macro_rules! forward_field_resolver_arc {
    () => {
        #[inline]
        fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            (**self).resolve(ctx)
        }

        #[inline]
        fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
            (**self).resolve_detached(ctx)
        }

        #[inline]
        fn resolve_detached_borrowed<'a>(
            &'a self,
            ctx: ResolveContext<'_>,
        ) -> Option<ResolveFuture<'a>> {
            (**self).resolve_detached_borrowed(ctx)
        }

        #[inline]
        fn resolve_owned<'a>(
            &'a self,
            ctx: &mut Option<OwnedResolveContext<'a>>,
        ) -> Option<ResolveFuture<'a>> {
            (**self).resolve_owned(ctx)
        }

        #[inline]
        fn resolve_taking_args<'a>(
            &'a self,
            ctx: ResolveContext<'a>,
            arguments: OrderedMap<String, Value>,
        ) -> Result<ResolveFuture<'a>, OrderedMap<String, Value>> {
            (**self).resolve_taking_args(ctx, arguments)
        }

        #[inline]
        fn into_shared(self) -> Arc<dyn FieldResolver>
        where
            Self: Sized + 'static,
        {
            self
        }
    };
}

impl<T: FieldResolver> FieldResolver for Arc<T> {
    forward_field_resolver_arc!();
}

impl FieldResolver for Arc<dyn FieldResolver> {
    forward_field_resolver_arc!();
}

/// Synchronous field resolver whose result never suspends, so the executor
/// needs no boxed future to run it (allocations made by `resolve_sync` itself
/// are up to the implementation).
///
/// Implement this trait for struct-based synchronous resolvers (for example
/// directive-backed, config-holding, or precompiled field resolvers) instead of
/// implementing [`FieldResolver`] directly: you implement a single method and
/// automatically participate in the executor's `resolve_detached` fast path via
/// [`SyncFieldResolverAdapter`].
///
/// `Arc<T>` implements `SyncFieldResolver` for any `T: SyncFieldResolver + ?Sized`,
/// so a single resolver instance (concrete `Arc<R>` or `Arc<dyn SyncFieldResolver>`)
/// can be shared across multiple fields without cloning its state.
pub trait SyncFieldResolver: Send + Sync {
    /// Resolve a field value synchronously given the current [`ResolveContext`].
    fn resolve_sync(&self, ctx: ResolveContext<'_>) -> Result<Value, FieldError>;
}

impl<T: SyncFieldResolver + ?Sized> SyncFieldResolver for Arc<T> {
    #[inline]
    fn resolve_sync(&self, ctx: ResolveContext<'_>) -> Result<Value, FieldError> {
        (**self).resolve_sync(ctx)
    }
}

/// Zero-cost adapter lifting any [`SyncFieldResolver`] into a [`FieldResolver`]
/// that automatically participates in the executor's `resolve_detached` fast path.
#[derive(Debug, Clone, Copy)]
pub struct SyncFieldResolverAdapter<R>(pub R);

impl<R: SyncFieldResolver> FieldResolver for SyncFieldResolverAdapter<R> {
    #[inline]
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::ready(self.0.resolve_sync(ctx))
    }

    #[inline]
    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        Some(ResolveFuture::ready(self.0.resolve_sync(ctx)))
    }
}

/// Core field resolver whose returned [`ResolveFuture`] does not borrow from
/// [`ResolveContext`] (it may still borrow from `&self`, and may return either
/// [`ResolveFuture::ready`] for synchronous fast paths without boxing a future
/// or [`ResolveFuture::pending`] for async I/O).
///
/// Implement this single-method trait instead of [`FieldResolver`] directly
/// for struct-based `artemis-core` resolvers (such as DataLoader-backed,
/// cache-backed, or precompiled dynamic resolvers) to guarantee participation
/// in the executor's [`FieldResolver::resolve_detached_borrowed`] fast path via
/// [`DetachedCoreFieldResolverAdapter`], avoiding parent [`Value`] clones and
/// extra wrapper-future allocations across sibling fields and lists.
///
/// `Arc<T>` implements `DetachedCoreFieldResolver` for any
/// `T: DetachedCoreFieldResolver + ?Sized`, so a single resolver instance
/// (concrete `Arc<R>` or `Arc<dyn DetachedCoreFieldResolver>`) can be shared
/// across multiple fields without cloning its state.
///
/// Note: `artemis-server` also defines a higher-level `DetachedFieldResolver`
/// taking `Ctx<'_>` and returning `Result<impl Future<...>, Error>`. Use
/// `DetachedCoreFieldResolver` when working directly with [`ResolveContext`]
/// or when returning [`ResolveFuture::ready`] on synchronous hits without
/// boxing a future.
pub trait DetachedCoreFieldResolver: Send + Sync {
    /// Resolve a field without borrowing from `ctx`.
    fn resolve_detached<'a>(&'a self, ctx: ResolveContext<'_>) -> ResolveFuture<'a>;
}

impl<T: DetachedCoreFieldResolver + ?Sized> DetachedCoreFieldResolver for Arc<T> {
    #[inline]
    fn resolve_detached<'a>(&'a self, ctx: ResolveContext<'_>) -> ResolveFuture<'a> {
        (**self).resolve_detached(ctx)
    }
}

/// Zero-cost adapter lifting any [`DetachedCoreFieldResolver`] into a
/// [`FieldResolver`] that always takes the executor's
/// [`FieldResolver::resolve_detached_borrowed`] fast path.
#[derive(Debug, Clone, Copy)]
pub struct DetachedCoreFieldResolverAdapter<R>(pub R);

impl<R: DetachedCoreFieldResolver> FieldResolver for DetachedCoreFieldResolverAdapter<R> {
    #[inline]
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        self.0.resolve_detached(ctx)
    }

    #[inline]
    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        Some(self.0.resolve_detached(ctx))
    }
}

/// Adapter wrapping a synchronous closure returning [`Value`] as a
/// [`FieldResolver`] with zero per-call heap allocation.
pub struct SyncResolver<F>(pub F);

impl<F> FieldResolver for SyncResolver<F>
where
    F: Fn(ResolveContext<'_>) -> Result<Value, FieldError> + Send + Sync,
{
    #[inline]
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::ready((self.0)(ctx))
    }

    #[inline]
    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        Some(ResolveFuture::ready((self.0)(ctx)))
    }
}

/// Adapter wrapping a synchronous closure returning [`ResolvedValue`] (with
/// optional [`crate::LocalContextTree`]) as a [`FieldResolver`].
pub struct SyncScopedResolver<F>(pub F);

impl<F> FieldResolver for SyncScopedResolver<F>
where
    F: Fn(ResolveContext<'_>) -> Result<ResolvedValue, FieldError> + Send + Sync,
{
    #[inline]
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::ready((self.0)(ctx))
    }

    #[inline]
    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        Some(ResolveFuture::ready((self.0)(ctx)))
    }
}

/// Adapter wrapping an async closure returning [`Value`] as a [`FieldResolver`].
pub struct AsyncFnResolver<F>(pub F);

impl<F, Fut> FieldResolver for AsyncFnResolver<F>
where
    F: Fn(ResolveContext<'_>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<Value, FieldError>> + Send + 'static,
{
    #[inline]
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let fut = (self.0)(ctx);
        ResolveFuture::pending_value(fut)
    }

    #[inline]
    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        let fut = (self.0)(ctx);
        Some(ResolveFuture::pending_value(fut))
    }
}

/// Adapter wrapping an async closure returning [`ResolvedValue`] (with
/// optional [`crate::LocalContextTree`]) as a [`FieldResolver`].
pub struct AsyncScopedResolver<F>(pub F);

impl<F, Fut> FieldResolver for AsyncScopedResolver<F>
where
    F: Fn(ResolveContext<'_>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<ResolvedValue, FieldError>> + Send + 'static,
{
    #[inline]
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::pending((self.0)(ctx))
    }

    #[inline]
    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        Some(ResolveFuture::pending((self.0)(ctx)))
    }
}

/// Default GraphQL property resolver: if `parent` is a [`Value::Object`],
/// returns the entry matching `field_def.name`, or [`Value::Null`] if absent.
#[inline]
pub fn default_field_resolver(parent: &Value, field_name: &str) -> Result<Value, FieldError> {
    match parent {
        Value::Object(map) => Ok(map.get(field_name).cloned().unwrap_or(Value::Null)),
        Value::Typed(obj) => Ok(obj
            .field(field_name)
            .map_or(Value::Null, ObjectField::into_value)),
        _ => Ok(Value::Null),
    }
}

/// [`default_field_resolver`] for an owned `parent` (as handed to
/// [`NextField::resolve_with_parent`](crate::NextField::resolve_with_parent)):
/// moves the field value out of an owned object instead of deep-cloning it.
#[inline]
pub(crate) fn default_field_resolver_owned(
    parent: Value,
    field_name: &str,
) -> Result<Value, FieldError> {
    match parent {
        Value::Object(mut map) => match map.take_owned(field_name, Value::Null) {
            Ok(v) => Ok(v),
            Err(_) => Ok(map.get(field_name).cloned().unwrap_or(Value::Null)),
        },
        other => default_field_resolver(&other, field_name),
    }
}

/// Resolves the concrete object type name for an abstract (interface or union) value.
pub trait TypeResolver: Send + Sync {
    /// Return the concrete GraphQL object type name for `value`, or `None` if
    /// it cannot be determined.
    fn resolve_type(
        &self,
        value: &Value,
        abstract_type: &str,
        data: &RequestData,
    ) -> Option<String>;

    /// Borrowing fast path avoiding a per-object `String` allocation when the
    /// concrete type name can be borrowed from `value` or `'static`.
    ///
    /// Defaults to calling [`TypeResolver::resolve_type`] and wrapping in [`Cow::Owned`].
    #[inline]
    fn resolve_type_cow<'v>(
        &self,
        value: &'v Value,
        abstract_type: &str,
        data: &RequestData,
    ) -> Option<Cow<'v, str>> {
        self.resolve_type(value, abstract_type, data)
            .map(Cow::Owned)
    }
}

impl<T: TypeResolver + ?Sized> TypeResolver for Arc<T> {
    #[inline]
    fn resolve_type(
        &self,
        value: &Value,
        abstract_type: &str,
        data: &RequestData,
    ) -> Option<String> {
        (**self).resolve_type(value, abstract_type, data)
    }

    #[inline]
    fn resolve_type_cow<'v>(
        &self,
        value: &'v Value,
        abstract_type: &str,
        data: &RequestData,
    ) -> Option<Cow<'v, str>> {
        (**self).resolve_type_cow(value, abstract_type, data)
    }
}

/// Adapter wrapping a closure as a [`TypeResolver`].
pub struct FnTypeResolver<F>(pub F);

impl<F> TypeResolver for FnTypeResolver<F>
where
    F: Fn(&Value, &str, &RequestData) -> Option<String> + Send + Sync,
{
    fn resolve_type(
        &self,
        value: &Value,
        abstract_type: &str,
        data: &RequestData,
    ) -> Option<String> {
        (self.0)(value, abstract_type, data)
    }
}

/// Default abstract type resolver: inspects the `__typename` string field on a
/// [`Value::Object`] or calls [`TypedObject::type_name`]
/// on a [`Value::Typed`].
#[inline]
pub fn default_type_resolver(value: &Value) -> Option<&str> {
    match value {
        Value::Object(map) => map.get("__typename").and_then(Value::as_str),
        Value::Typed(obj) => Some(obj.type_name()),
        _ => None,
    }
}

/// Discriminant of a single `(TypeName, FieldName)` slot in a
/// [`ResolverRegistry`] (`spec/ResolverRegistry.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FieldEntryKind {
    /// No custom resolver registered for this coordinate.
    Empty,
    /// A plain [`FieldResolver`] (including directive-wrapped fields).
    Field,
    /// A [`ListStreamResolver`] paired with its [`CollectListStream`] fallback.
    ListStream,
}

/// Registration events that mutate one `(TypeName, FieldName)` slot in a
/// [`ResolverRegistry`] (`spec/ResolverRegistry.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResolverEntryEvent {
    /// `ResolverRegistry::register_resolver_impl` (including `ServerBuilder::apply_wirings`
    /// wrapping a field or list-stream resolver into a plain `FieldResolver`).
    RegisterField,
    /// `ResolverRegistry::register_list_stream_impl`.
    RegisterListStream,
}

/// Pure transition table for one `(TypeName, FieldName)` slot in a
/// [`ResolverRegistry`] (`spec/ResolverRegistry.tla::EntryTransition`).
///
/// Every registration atomically replaces the slot with the new kind, making
/// stale `list_streams` entries unrepresentable.
#[inline]
pub(crate) const fn resolver_entry_transition(
    _current: FieldEntryKind,
    event: ResolverEntryEvent,
) -> FieldEntryKind {
    match event {
        ResolverEntryEvent::RegisterField => FieldEntryKind::Field,
        ResolverEntryEvent::RegisterListStream => FieldEntryKind::ListStream,
    }
}

/// Lookup outcome for one field execution across `(request_entry,
/// schema_entry, stream_active)` (`spec/ResolverRegistry.tla::ResolveLookup`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResolvedLookup {
    /// No custom resolver in either registry: use default property lookup.
    Default,
    /// Run the per-request [`FieldResolver`] (post-resolve slicing if `@stream`
    /// is active).
    RequestField,
    /// Run the per-request [`ListStreamResolver`] (only when `@stream` is active).
    RequestListStream,
    /// Run the schema [`FieldResolver`] (post-resolve slicing if `@stream` is
    /// active).
    SchemaField,
    /// Run the schema [`ListStreamResolver`] (only when `@stream` is active).
    SchemaListStream,
}

/// Pure precedence decision across `(request, schema, stream_active)`
/// (`spec/ResolverRegistry.tla::ResolveLookup`).
///
/// Whenever the per-request registry holds *any* entry for `(TypeName,
/// FieldName)`, it shadows the schema registry completely: a per-request
/// `Field` entry never falls through to a schema `ListStream` entry under
/// `@stream`.
#[inline]
pub(crate) const fn resolve_stream_lookup(
    request: FieldEntryKind,
    schema: FieldEntryKind,
    stream_active: bool,
) -> ResolvedLookup {
    match (request, schema, stream_active) {
        (FieldEntryKind::ListStream, _, true) => ResolvedLookup::RequestListStream,
        (FieldEntryKind::Field, _, _) | (FieldEntryKind::ListStream, _, false) => {
            ResolvedLookup::RequestField
        }
        (FieldEntryKind::Empty, FieldEntryKind::ListStream, true) => {
            ResolvedLookup::SchemaListStream
        }
        (FieldEntryKind::Empty, FieldEntryKind::Field, _)
        | (FieldEntryKind::Empty, FieldEntryKind::ListStream, false) => ResolvedLookup::SchemaField,
        (FieldEntryKind::Empty, FieldEntryKind::Empty, _) => ResolvedLookup::Default,
    }
}

/// Unified entry stored in [`ResolverRegistry::fields`] for one
/// `(TypeName, FieldName)` coordinate (`spec/ResolverRegistry.tla`).
///
/// Keeping plain field resolvers and list-stream resolvers in a single
/// map makes dual-map desynchronization (`fields[T][f] != list_streams[T][f]`)
/// unrepresentable.
#[derive(Clone)]
pub(crate) enum FieldEntry {
    /// Plain [`FieldResolver`] (including directive-wrapped fields).
    Field(Arc<dyn FieldResolver>),
    /// [`ListStreamResolver`] paired with its [`CollectListStream`] fallback
    /// for non-streamed execution.
    ListStream {
        field: Arc<dyn FieldResolver>,
        stream: Arc<dyn ListStreamResolver>,
    },
}

impl FieldEntry {
    #[inline]
    pub(crate) fn field_resolver(&self) -> &Arc<dyn FieldResolver> {
        match self {
            Self::Field(r) | Self::ListStream { field: r, .. } => r,
        }
    }

    #[inline]
    pub(crate) fn list_stream(&self) -> Option<&Arc<dyn ListStreamResolver>> {
        match self {
            Self::Field(_) => None,
            Self::ListStream { stream, .. } => Some(stream),
        }
    }

    #[inline]
    pub(crate) const fn kind(&self) -> FieldEntryKind {
        match self {
            Self::Field(_) => FieldEntryKind::Field,
            Self::ListStream { .. } => FieldEntryKind::ListStream,
        }
    }
}

/// Registry mapping `(TypeName, FieldName)` to [`FieldResolver`]s /
/// [`ListStreamResolver`]s, root subscription fields to
/// [`SubscriptionResolver`]s, and abstract type names to [`TypeResolver`]s.
#[derive(Default, Clone)]
pub struct ResolverRegistry {
    fields: OrderedMap<String, OrderedMap<String, FieldEntry>>,
    subscriptions: OrderedMap<String, OrderedMap<String, Arc<dyn SubscriptionResolver>>>,
    types: OrderedMap<String, Arc<dyn TypeResolver>>,
    default_type_resolver: Option<Arc<dyn TypeResolver>>,
}

impl std::fmt::Debug for ResolverRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let field_count: usize = self.fields.values().map(OrderedMap::len).sum();
        let list_stream_count: usize = self
            .fields
            .values()
            .flat_map(OrderedMap::values)
            .filter(|entry| entry.list_stream().is_some())
            .count();
        f.debug_struct("ResolverRegistry")
            .field("field_resolvers", &field_count)
            .field(
                "subscription_resolvers",
                &self
                    .subscriptions
                    .values()
                    .map(OrderedMap::len)
                    .sum::<usize>(),
            )
            .field("type_resolvers", &self.types.len())
            .field(
                "has_default_type_resolver",
                &self.default_type_resolver.is_some(),
            )
            .field("list_stream_resolvers", &list_stream_count)
            .finish()
    }
}

impl ResolverRegistry {
    /// Create an empty `ResolverRegistry`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Single writer for `self.fields`: atomically installs `entry` for
    /// `(type_name, field_name)` in accordance with [`resolver_entry_transition`].
    fn insert_field_entry(&mut self, type_name: String, field_name: String, entry: FieldEntry) {
        let event = match &entry {
            FieldEntry::Field(_) => ResolverEntryEvent::RegisterField,
            FieldEntry::ListStream { .. } => ResolverEntryEvent::RegisterListStream,
        };
        if let Some(by_field) = self.fields.get_mut(&type_name) {
            let prev = by_field
                .get(&field_name)
                .map_or(FieldEntryKind::Empty, FieldEntry::kind);
            debug_assert_eq!(resolver_entry_transition(prev, event), entry.kind());
            by_field.insert(field_name, entry);
        } else {
            debug_assert_eq!(
                resolver_entry_transition(FieldEntryKind::Empty, event),
                entry.kind()
            );
            let mut by_field = OrderedMap::with_capacity(1);
            by_field.push_unique(field_name, entry);
            self.fields.push_unique(type_name, by_field);
        }
    }

    /// Register a [`FieldResolver`] (owned, `Arc<R>`, or `Arc<dyn FieldResolver>`)
    /// for `type_name.field_name`, replacing any field or list-stream resolver
    /// previously registered for it.
    pub fn register_resolver_impl(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl FieldResolver + 'static,
    ) -> &mut Self {
        self.insert_field_entry(
            type_name.into(),
            field_name.into(),
            FieldEntry::Field(resolver.into_shared()),
        );
        self
    }

    /// Register a [`SyncFieldResolver`] (owned, `Arc<R>`, or
    /// `Arc<dyn SyncFieldResolver>`) for `type_name.field_name`, wrapped in
    /// [`SyncFieldResolverAdapter`] so it automatically participates in the
    /// executor's `resolve_detached` fast path without boxing a future.
    pub fn register_sync_resolver_impl(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl SyncFieldResolver + 'static,
    ) -> &mut Self {
        self.register_resolver_impl(type_name, field_name, SyncFieldResolverAdapter(resolver))
    }

    /// Register a [`DetachedCoreFieldResolver`] (owned, `Arc<R>`, or
    /// `Arc<dyn DetachedCoreFieldResolver>`) for `type_name.field_name`,
    /// wrapped in [`DetachedCoreFieldResolverAdapter`] so it automatically
    /// participates in the executor's `resolve_detached_borrowed` fast path.
    pub fn register_detached_resolver_impl(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl DetachedCoreFieldResolver + 'static,
    ) -> &mut Self {
        self.register_resolver_impl(
            type_name,
            field_name,
            DetachedCoreFieldResolverAdapter(resolver),
        )
    }

    /// Convenience helper to register a synchronous resolver closure.
    pub fn register_sync_resolver<F>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: Fn(ResolveContext<'_>) -> Result<Value, FieldError> + Send + Sync + 'static,
    {
        self.register_resolver_impl(type_name, field_name, SyncResolver(f))
    }

    /// Convenience helper to register a synchronous resolver closure returning
    /// a [`ResolvedValue`] (with optional [`crate::LocalContextTree`]).
    pub fn register_sync_scoped_resolver<F>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: Fn(ResolveContext<'_>) -> Result<ResolvedValue, FieldError> + Send + Sync + 'static,
    {
        self.register_resolver_impl(type_name, field_name, SyncScopedResolver(f))
    }

    /// Convenience helper to register an async resolver closure.
    pub fn register_async_resolver<F, Fut>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: Fn(ResolveContext<'_>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, FieldError>> + Send + 'static,
    {
        self.register_resolver_impl(type_name, field_name, AsyncFnResolver(f))
    }

    /// Convenience helper to register an async resolver closure returning a
    /// [`ResolvedValue`] (with optional [`crate::LocalContextTree`]).
    pub fn register_async_scoped_resolver<F, Fut>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: Fn(ResolveContext<'_>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<ResolvedValue, FieldError>> + Send + 'static,
    {
        self.register_resolver_impl(type_name, field_name, AsyncScopedResolver(f))
    }

    /// Register a [`SubscriptionResolver`] (owned, `Arc<R>`, or
    /// `Arc<dyn SubscriptionResolver>`) for the root subscription field
    /// `type_name.field_name`: it creates the field's source event stream
    /// (spec `ResolveFieldEventStream`). A [`FieldResolver`] registered for
    /// the same field, if any, maps each event to the field's value;
    /// without one the event is the value.
    pub fn register_subscription_impl(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl SubscriptionResolver + 'static,
    ) -> &mut Self {
        let type_name = type_name.into();
        let field_name = field_name.into();
        let resolver = resolver.into_shared();
        if let Some(by_field) = self.subscriptions.get_mut(&type_name) {
            by_field.insert(field_name, resolver);
        } else {
            let mut by_field = OrderedMap::with_capacity(1);
            by_field.push_unique(field_name, resolver);
            self.subscriptions.push_unique(type_name, by_field);
        }
        self
    }

    /// Convenience helper to register a synchronous subscribe closure.
    pub fn register_sync_subscription<F>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: Fn(ResolveContext<'_>) -> Result<EventStream, FieldError> + Send + Sync + 'static,
    {
        self.register_subscription_impl(type_name, field_name, SyncSubscriber(f))
    }

    /// Convenience helper to register an async subscribe closure (for a
    /// setup that awaits, such as connecting to a message broker).
    pub fn register_async_subscription<F, Fut>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: Fn(ResolveContext<'_>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<EventStream, FieldError>> + Send + 'static,
    {
        self.register_subscription_impl(type_name, field_name, AsyncSubscriber(f))
    }

    /// Look up a registered [`SubscriptionResolver`] by `(type_name, field_name)`.
    #[inline]
    pub fn subscription_resolver(
        &self,
        type_name: &str,
        field_name: &str,
    ) -> Option<&Arc<dyn SubscriptionResolver>> {
        if self.subscriptions.is_empty() {
            return None;
        }
        self.subscriptions.get(type_name)?.get(field_name)
    }

    /// Register a [`ListStreamResolver`] (owned, `Arc<R>`, or
    /// `Arc<dyn ListStreamResolver>`) for the list field
    /// `type_name.field_name` (a list stream; see
    /// [`crate::incremental::list_stream`]).
    ///
    /// The field also gets a [`FieldResolver`] that collects the stream into
    /// a list, used wherever the field is executed without an active
    /// `@stream` (replacing any field resolver registered for it before).
    pub fn register_list_stream_impl(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl ListStreamResolver + 'static,
    ) -> &mut Self {
        let resolver = resolver.into_shared();
        let field: Arc<dyn FieldResolver> = Arc::new(CollectListStream(Arc::clone(&resolver)));
        self.insert_field_entry(
            type_name.into(),
            field_name.into(),
            FieldEntry::ListStream {
                field,
                stream: resolver,
            },
        );
        self
    }

    /// Convenience helper to register a synchronous list-stream closure.
    pub fn register_sync_list_stream<F>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: Fn(ResolveContext<'_>) -> Result<ItemStream, FieldError> + Send + Sync + 'static,
    {
        self.register_list_stream_impl(type_name, field_name, SyncListStreamer(f))
    }

    /// Convenience helper to register an async list-stream closure (for an
    /// item stream that needs async setup).
    pub fn register_async_list_stream<F, Fut>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: Fn(ResolveContext<'_>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<ItemStream, FieldError>> + Send + 'static,
    {
        self.register_list_stream_impl(type_name, field_name, AsyncListStreamer(f))
    }

    /// Look up a registered [`ListStreamResolver`] by `(type_name, field_name)`.
    #[inline]
    pub fn list_stream_resolver(
        &self,
        type_name: &str,
        field_name: &str,
    ) -> Option<&Arc<dyn ListStreamResolver>> {
        self.get_type_fields(type_name)?
            .get(field_name)?
            .list_stream()
    }

    /// Iterate over every registered list-stream field as
    /// `(type_name, field_name)`.
    pub fn list_stream_fields(&self) -> impl Iterator<Item = (&str, &str)> {
        self.fields.iter().flat_map(|(type_name, by_field)| {
            by_field.iter().filter_map(move |(field_name, entry)| {
                entry
                    .list_stream()
                    .map(|_| (type_name.as_str(), field_name.as_str()))
            })
        })
    }

    /// Register a [`TypeResolver`] for an abstract type (interface or union).
    pub fn register_type_resolver_impl(
        &mut self,
        abstract_type: impl Into<String>,
        resolver: impl TypeResolver + 'static,
    ) -> &mut Self {
        self.types.insert(abstract_type.into(), Arc::new(resolver));
        self
    }

    /// Register a fallback closure as the default [`TypeResolver`] used for
    /// any abstract type without a matching per-type resolver (or whose
    /// per-type resolver returns `None`).
    pub fn register_default_type_resolver<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn(&Value, &str, &RequestData) -> Option<String> + Send + Sync + 'static,
    {
        self.register_default_type_resolver_impl(FnTypeResolver(f))
    }

    /// Register a fallback [`TypeResolver`] used for any abstract type without
    /// a matching per-type resolver (or whose per-type resolver returns `None`).
    pub fn register_default_type_resolver_impl(
        &mut self,
        resolver: impl TypeResolver + 'static,
    ) -> &mut Self {
        self.default_type_resolver = Some(Arc::new(resolver));
        self
    }

    /// Look up all registered field entries for `type_name` without allocating.
    #[inline]
    pub(crate) fn get_type_fields(
        &self,
        type_name: &str,
    ) -> Option<&OrderedMap<String, FieldEntry>> {
        if self.fields.is_empty() {
            return None;
        }
        self.fields.get(type_name)
    }

    /// Look up a registered [`FieldResolver`] by `(type_name, field_name)` without allocating.
    #[inline]
    pub fn field_resolver(
        &self,
        type_name: &str,
        field_name: &str,
    ) -> Option<&Arc<dyn FieldResolver>> {
        self.get_type_fields(type_name)?
            .get(field_name)
            .map(FieldEntry::field_resolver)
    }

    /// Look up a registered [`TypeResolver`] for an abstract type.
    #[inline]
    pub fn type_resolver(&self, abstract_type: &str) -> Option<&Arc<dyn TypeResolver>> {
        if self.types.is_empty() {
            return None;
        }
        self.types.get(abstract_type)
    }

    /// Look up the fallback default [`TypeResolver`], if registered.
    #[inline]
    pub fn default_type_resolver(&self) -> Option<&Arc<dyn TypeResolver>> {
        self.default_type_resolver.as_ref()
    }

    /// Resolve the concrete object type name for `value` implementing
    /// `abstract_type`, applying the 5-step precedence order:
    ///
    /// 1. Request-scoped per-type [`TypeResolver::resolve_type_cow`]
    /// 2. Schema-scoped per-type [`TypeResolver::resolve_type_cow`]
    /// 3. Request-scoped default [`TypeResolver::resolve_type_cow`]
    /// 4. Schema-scoped default [`TypeResolver::resolve_type_cow`]
    /// 5. Built-in [`default_type_resolver`] (`__typename` / `TypedObject::type_name`)
    #[inline]
    pub(crate) fn resolve_abstract_type<'v>(
        &self,
        request_resolvers: Option<&Self>,
        abstract_type: &str,
        value: &'v Value,
        data: &RequestData,
    ) -> Option<Cow<'v, str>> {
        if let Some(req_reg) = request_resolvers
            && let Some(tr) = req_reg.type_resolver(abstract_type)
            && let Some(name) = tr.resolve_type_cow(value, abstract_type, data)
        {
            return Some(name);
        }
        if let Some(tr) = self.type_resolver(abstract_type)
            && let Some(name) = tr.resolve_type_cow(value, abstract_type, data)
        {
            return Some(name);
        }
        if let Some(req_reg) = request_resolvers
            && let Some(tr) = req_reg.default_type_resolver()
            && let Some(name) = tr.resolve_type_cow(value, abstract_type, data)
        {
            return Some(name);
        }
        if let Some(tr) = self.default_type_resolver()
            && let Some(name) = tr.resolve_type_cow(value, abstract_type, data)
        {
            return Some(name);
        }
        default_type_resolver(value).map(Cow::Borrowed)
    }

    /// Return `true` if no field, subscription or type resolvers are registered.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
            && self.subscriptions.is_empty()
            && self.types.is_empty()
            && self.default_type_resolver.is_none()
    }
}

#[cfg(test)]
mod arc_unwrap_tests {
    use super::*;
    use crate::incremental::list_stream::ListStreamFuture;
    use crate::subscription::SubscribeFuture;

    struct DummyResolver;
    impl FieldResolver for DummyResolver {
        fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            ResolveFuture::ok(Value::Null)
        }
    }
    impl SubscriptionResolver for DummyResolver {
        fn subscribe<'a>(&'a self, _ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
            SubscribeFuture::Ready(Err(FieldError::new("unused")))
        }
    }
    impl ListStreamResolver for DummyResolver {
        fn resolve_stream<'a>(&'a self, _ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
            ListStreamFuture::Ready(Err(FieldError::new("unused")))
        }
    }

    #[test]
    fn register_field_unwraps_arc_without_double_wrapping() {
        let mut reg = ResolverRegistry::new();
        let concrete = Arc::new(DummyResolver);
        let dyn_arc: Arc<dyn FieldResolver> = Arc::new(DummyResolver);
        let concrete_ptr = Arc::as_ptr(&concrete).cast::<()>();
        let dyn_ptr = Arc::as_ptr(&dyn_arc).cast::<()>();

        reg.register_resolver_impl("Query", "owned", DummyResolver)
            .register_resolver_impl("Query", "concrete", Arc::clone(&concrete))
            .register_resolver_impl("Query", "dyn", Arc::clone(&dyn_arc));

        assert_eq!(
            Arc::as_ptr(reg.field_resolver("Query", "concrete").unwrap()).cast::<()>(),
            concrete_ptr
        );
        assert_eq!(
            Arc::as_ptr(reg.field_resolver("Query", "dyn").unwrap()).cast::<()>(),
            dyn_ptr
        );
        assert_eq!(Arc::strong_count(&concrete), 2);
        assert_eq!(Arc::strong_count(&dyn_arc), 2);
    }

    #[test]
    fn register_subscription_unwraps_arc_without_double_wrapping() {
        let mut reg = ResolverRegistry::new();
        let concrete = Arc::new(DummyResolver);
        let dyn_arc: Arc<dyn SubscriptionResolver> = Arc::new(DummyResolver);
        let concrete_ptr = Arc::as_ptr(&concrete).cast::<()>();
        let dyn_ptr = Arc::as_ptr(&dyn_arc).cast::<()>();

        reg.register_subscription_impl("Subscription", "owned", DummyResolver)
            .register_subscription_impl("Subscription", "concrete", Arc::clone(&concrete))
            .register_subscription_impl("Subscription", "dyn", Arc::clone(&dyn_arc));

        assert_eq!(
            Arc::as_ptr(
                reg.subscription_resolver("Subscription", "concrete")
                    .unwrap()
            )
            .cast::<()>(),
            concrete_ptr
        );
        assert_eq!(
            Arc::as_ptr(reg.subscription_resolver("Subscription", "dyn").unwrap()).cast::<()>(),
            dyn_ptr
        );
        assert_eq!(Arc::strong_count(&concrete), 2);
        assert_eq!(Arc::strong_count(&dyn_arc), 2);
    }

    #[test]
    fn register_list_stream_unwraps_arc_without_double_wrapping() {
        let mut reg = ResolverRegistry::new();
        let concrete = Arc::new(DummyResolver);
        let dyn_arc: Arc<dyn ListStreamResolver> = Arc::new(DummyResolver);
        let concrete_ptr = Arc::as_ptr(&concrete).cast::<()>();
        let dyn_ptr = Arc::as_ptr(&dyn_arc).cast::<()>();

        reg.register_list_stream_impl("Query", "owned", DummyResolver)
            .register_list_stream_impl("Query", "concrete", Arc::clone(&concrete))
            .register_list_stream_impl("Query", "dyn", Arc::clone(&dyn_arc));

        assert_eq!(
            Arc::as_ptr(reg.list_stream_resolver("Query", "concrete").unwrap()).cast::<()>(),
            concrete_ptr
        );
        assert_eq!(
            Arc::as_ptr(reg.list_stream_resolver("Query", "dyn").unwrap()).cast::<()>(),
            dyn_ptr
        );
        // One in local var, one in FieldEntry::ListStream::stream, one in CollectListStream fallback.
        assert_eq!(Arc::strong_count(&concrete), 3);
        assert_eq!(Arc::strong_count(&dyn_arc), 3);
    }

    #[test]
    fn arc_field_resolver_forwards_resolve_owned() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingOwnedResolver {
            owned_calls: Arc<AtomicUsize>,
            borrowed_calls: Arc<AtomicUsize>,
        }

        impl FieldResolver for CountingOwnedResolver {
            fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                self.borrowed_calls.fetch_add(1, Ordering::SeqCst);
                ResolveFuture::ok(Value::Int(1))
            }

            fn resolve_owned<'a>(
                &'a self,
                ctx: &mut Option<OwnedResolveContext<'a>>,
            ) -> Option<ResolveFuture<'a>> {
                let _owned = ctx.take()?;
                self.owned_calls.fetch_add(1, Ordering::SeqCst);
                Some(ResolveFuture::pending_value(async { Ok(Value::Int(42)) }))
            }
        }

        let owned_calls = Arc::new(AtomicUsize::new(0));
        let borrowed_calls = Arc::new(AtomicUsize::new(0));
        let resolver = CountingOwnedResolver {
            owned_calls: Arc::clone(&owned_calls),
            borrowed_calls: Arc::clone(&borrowed_calls),
        };
        let schema = crate::SchemaBuilder::new()
            .add_sdl("type Query { answer: Int! }")
            .resolver_impl("Query", "answer", resolver)
            .build()
            .unwrap();

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let resp = rt.block_on(crate::execute(
            &schema,
            crate::ExecutionRequest::new("{ answer }"),
        ));
        assert_eq!(resp.to_json_string(), r#"{"data":{"answer":42}}"#);
        assert_eq!(owned_calls.load(Ordering::SeqCst), 1);
        assert_eq!(borrowed_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn resolve_context_with_arguments_rewrites_for_inner_resolver() {
        struct RewriteArgsWrapper {
            inner: Arc<dyn FieldResolver>,
        }

        impl FieldResolver for RewriteArgsWrapper {
            fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                let mut rewritten = ctx.arguments.clone();
                rewritten.insert("code".to_owned(), Value::from("INTERNAL-42"));
                let orig_before = ctx.arg_value("code").and_then(Value::as_str);
                assert_eq!(orig_before, Some("DISPLAY-42"));

                if let Some(fut) = self
                    .inner
                    .resolve_detached_borrowed(ctx.with_arguments(&rewritten))
                {
                    assert_eq!(
                        ctx.arg_value("code").and_then(Value::as_str),
                        Some("DISPLAY-42")
                    );
                    return fut;
                }

                ResolveFuture::pending(async move {
                    let res = self.inner.resolve(ctx.with_arguments(&rewritten)).await;
                    assert_eq!(
                        ctx.arg_value("code").and_then(Value::as_str),
                        Some("DISPLAY-42")
                    );
                    res
                })
            }

            fn resolve_detached_borrowed<'a>(
                &'a self,
                ctx: ResolveContext<'_>,
            ) -> Option<ResolveFuture<'a>> {
                let mut rewritten = ctx.arguments.clone();
                rewritten.insert("code".to_owned(), Value::from("INTERNAL-42"));
                let fut = self
                    .inner
                    .resolve_detached_borrowed(ctx.with_arguments(&rewritten))?;
                assert_eq!(
                    ctx.arg_value("code").and_then(Value::as_str),
                    Some("DISPLAY-42")
                );
                Some(fut)
            }
        }

        let inner: Arc<dyn FieldResolver> = Arc::new(SyncResolver(|ctx: ResolveContext<'_>| {
            Ok(ctx.arg_value("code").cloned().unwrap_or(Value::Null))
        }));
        let schema = crate::SchemaBuilder::new()
            .add_sdl("type Query { lookup(code: String!): String! }")
            .resolver_impl("Query", "lookup", RewriteArgsWrapper { inner })
            .build()
            .unwrap();

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let resp = rt.block_on(crate::execute(
            &schema,
            crate::ExecutionRequest::new(r#"{ lookup(code: "DISPLAY-42") }"#),
        ));
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"lookup":"INTERNAL-42"}}"#
        );
    }
}

#[cfg(test)]
mod resolver_registry_state_tests {
    use super::*;
    use crate::executor::TypeResolvers;
    use crate::incremental::list_stream::ListStreamFuture;

    struct MarkerResolver;
    impl FieldResolver for MarkerResolver {
        fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            ResolveFuture::ok(Value::Null)
        }
    }
    impl ListStreamResolver for MarkerResolver {
        fn resolve_stream<'a>(&'a self, _ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
            ListStreamFuture::Ready(Err(FieldError::new("unused")))
        }
    }

    /// Pins `resolver_entry_transition` and real `ResolverRegistry` mutations
    /// to `spec/ResolverRegistry.tla::EntryTransition` on all 3 x 2 pairs.
    #[test]
    fn resolver_entry_transition_agrees_with_spec_on_every_pair() {
        use FieldEntryKind as K;
        use ResolverEntryEvent as E;

        let table: [(K, E, K); 6] = [
            (K::Empty, E::RegisterField, K::Field),
            (K::Empty, E::RegisterListStream, K::ListStream),
            (K::Field, E::RegisterField, K::Field),
            (K::Field, E::RegisterListStream, K::ListStream),
            (K::ListStream, E::RegisterField, K::Field),
            (K::ListStream, E::RegisterListStream, K::ListStream),
        ];

        for (initial, event, expected) in table {
            assert_eq!(
                resolver_entry_transition(initial, event),
                expected,
                "transition mismatch for ({initial:?}, {event:?})"
            );

            // Verify live `ResolverRegistry` reaches the exact same kind and
            // keeps `field_resolver`, `list_stream_resolver`, and `list_stream_fields`
            // consistent.
            let mut reg = ResolverRegistry::new();
            match initial {
                K::Empty => {}
                K::Field => {
                    reg.register_resolver_impl("Query", "f", MarkerResolver);
                }
                K::ListStream => {
                    reg.register_list_stream_impl("Query", "f", MarkerResolver);
                }
            }
            match event {
                E::RegisterField => {
                    reg.register_resolver_impl("Query", "f", MarkerResolver);
                }
                E::RegisterListStream => {
                    reg.register_list_stream_impl("Query", "f", MarkerResolver);
                }
            }
            let actual = reg
                .get_type_fields("Query")
                .and_then(|m| m.get("f"))
                .map_or(K::Empty, FieldEntry::kind);
            assert_eq!(
                actual, expected,
                "live registry mismatch for ({initial:?}, {event:?})"
            );
            assert!(reg.field_resolver("Query", "f").is_some());
            assert_eq!(
                reg.list_stream_resolver("Query", "f").is_some(),
                expected == K::ListStream
            );
            assert_eq!(
                reg.list_stream_fields().count(),
                usize::from(expected == K::ListStream)
            );
        }
    }

    /// Pins `resolve_stream_lookup` and live `TypeResolvers::resolve_for_stream`
    /// to `spec/ResolverRegistry.tla::ResolveLookup` on all 3 x 3 x 2 = 18 triples.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn resolve_stream_lookup_agrees_with_spec_on_every_triple() {
        use FieldEntryKind as K;
        use ResolvedLookup as L;

        let table: [(K, K, bool, L); 18] = [
            (K::Empty, K::Empty, false, L::Default),
            (K::Empty, K::Empty, true, L::Default),
            (K::Empty, K::Field, false, L::SchemaField),
            (K::Empty, K::Field, true, L::SchemaField),
            (K::Empty, K::ListStream, false, L::SchemaField),
            (K::Empty, K::ListStream, true, L::SchemaListStream),
            (K::Field, K::Empty, false, L::RequestField),
            (K::Field, K::Empty, true, L::RequestField),
            (K::Field, K::Field, false, L::RequestField),
            (K::Field, K::Field, true, L::RequestField),
            (K::Field, K::ListStream, false, L::RequestField),
            (K::Field, K::ListStream, true, L::RequestField),
            (K::ListStream, K::Empty, false, L::RequestField),
            (K::ListStream, K::Empty, true, L::RequestListStream),
            (K::ListStream, K::Field, false, L::RequestField),
            (K::ListStream, K::Field, true, L::RequestListStream),
            (K::ListStream, K::ListStream, false, L::RequestField),
            (K::ListStream, K::ListStream, true, L::RequestListStream),
        ];

        for (req_kind, schema_kind, stream_active, expected) in table {
            assert_eq!(
                resolve_stream_lookup(req_kind, schema_kind, stream_active),
                expected,
                "lookup mismatch for ({req_kind:?}, {schema_kind:?}, {stream_active})"
            );

            // Build distinct Arc pointers so we can verify which registry won.
            let mut req_reg = ResolverRegistry::new();
            let req_field_arc: Arc<dyn FieldResolver> = Arc::new(MarkerResolver);
            let req_stream_arc: Arc<dyn ListStreamResolver> = Arc::new(MarkerResolver);
            match req_kind {
                K::Empty => {}
                K::Field => {
                    req_reg.register_resolver_impl("Query", "f", Arc::clone(&req_field_arc));
                }
                K::ListStream => {
                    req_reg.register_list_stream_impl("Query", "f", Arc::clone(&req_stream_arc));
                }
            }

            let mut schema_reg = ResolverRegistry::new();
            let schema_field_arc: Arc<dyn FieldResolver> = Arc::new(MarkerResolver);
            let schema_stream_arc: Arc<dyn ListStreamResolver> = Arc::new(MarkerResolver);
            match schema_kind {
                K::Empty => {}
                K::Field => {
                    schema_reg.register_resolver_impl("Query", "f", Arc::clone(&schema_field_arc));
                }
                K::ListStream => {
                    schema_reg.register_list_stream_impl(
                        "Query",
                        "f",
                        Arc::clone(&schema_stream_arc),
                    );
                }
            }

            let tr = TypeResolvers::from_parts(
                req_reg.get_type_fields("Query"),
                schema_reg.get_type_fields("Query"),
            );
            let resolved = tr.resolve_for_stream("f", stream_active);
            let field_res = resolved.field;
            let stream_res = resolved.list_stream;
            match expected {
                L::Default => {
                    assert!(field_res.is_none());
                    assert!(stream_res.is_none());
                }
                L::RequestField => {
                    let f = field_res.expect("request field resolver");
                    assert!(stream_res.is_none());
                    assert_eq!(
                        Arc::as_ptr(f).cast::<()>(),
                        Arc::as_ptr(req_reg.field_resolver("Query", "f").unwrap()).cast::<()>()
                    );
                }
                L::RequestListStream => {
                    assert!(field_res.is_some());
                    let s = stream_res.expect("request list stream");
                    assert_eq!(
                        Arc::as_ptr(s).cast::<()>(),
                        Arc::as_ptr(&req_stream_arc).cast::<()>()
                    );
                }
                L::SchemaField => {
                    let f = field_res.expect("schema field resolver");
                    assert!(stream_res.is_none());
                    assert_eq!(
                        Arc::as_ptr(f).cast::<()>(),
                        Arc::as_ptr(schema_reg.field_resolver("Query", "f").unwrap()).cast::<()>()
                    );
                }
                L::SchemaListStream => {
                    assert!(field_res.is_some());
                    let s = stream_res.expect("schema list stream");
                    assert_eq!(
                        Arc::as_ptr(s).cast::<()>(),
                        Arc::as_ptr(&schema_stream_arc).cast::<()>()
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod default_field_resolver_owned_tests {
    use super::*;

    #[test]
    fn owned_lookup_matches_borrowed_lookup() {
        let nested = Value::object([("label", Value::from("L"))]);
        let parent = Value::object([("title", Value::from("T")), ("details", nested.clone())]);
        for name in ["title", "details", "missing"] {
            assert_eq!(
                default_field_resolver_owned(parent.clone(), name).unwrap(),
                default_field_resolver(&parent, name).unwrap(),
                "field {name}"
            );
        }
        assert_eq!(
            default_field_resolver_owned(Value::from(1), "title").unwrap(),
            Value::Null
        );
        assert_eq!(
            default_field_resolver_owned(Value::Null, "x").unwrap(),
            Value::Null
        );
    }

    #[test]
    fn owned_lookup_falls_back_for_shared_object_views() {
        let data: Arc<[(String, Value)]> = Arc::from([
            ("a".to_owned(), Value::from(1)),
            ("b".to_owned(), Value::from(2)),
        ]);
        let parent = Value::Object(OrderedMap::from_shared_slice(Arc::clone(&data), 0, 2));
        assert_eq!(
            default_field_resolver_owned(parent, "b").unwrap(),
            Value::from(2)
        );
        assert_eq!(Arc::strong_count(&data), 1);
    }
}

#[cfg(test)]
mod owned_resolve_context_tests {
    use super::*;
    use crate::{ExecutionRequest, SchemaBuilder, execute};

    struct InspectOwnedResolver;

    impl FieldResolver for InspectOwnedResolver {
        fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            ResolveFuture::err(FieldError::new("expected resolve_owned"))
        }

        fn resolve_owned<'a>(
            &'a self,
            ctx: &mut Option<OwnedResolveContext<'a>>,
        ) -> Option<ResolveFuture<'a>> {
            let ctx = ctx.take()?;
            Some(ResolveFuture::pending(async move {
                let tag = ctx
                    .arg_value("tag")
                    .and_then(Value::as_str)
                    .unwrap_or("none")
                    .to_owned();
                let arg_count = ctx.arguments().len();
                let path_str = ctx
                    .path()
                    .iter()
                    .map(|seg| match seg {
                        PathSegment::Field(s) => s.clone(),
                        PathSegment::Index(i) => i.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(".");
                let via_rctx = ctx.as_resolve_context().path.len();
                assert_eq!(via_rctx, ctx.path().len());
                Ok(ResolvedValue::new(Value::String(format!(
                    "{path_str}|{tag}|{arg_count}"
                ))))
            }))
        }
    }

    struct BorrowedFallbackResolver;

    impl FieldResolver for BorrowedFallbackResolver {
        fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            ResolveFuture::pending(async move {
                let path_str = ctx
                    .path
                    .iter()
                    .map(|seg| match seg {
                        PathSegment::Field(s) => s.clone(),
                        PathSegment::Index(i) => i.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(".");
                let n = ctx.arg_value("n").and_then(Value::as_i64).unwrap_or(-1);
                Ok(ResolvedValue::new(Value::String(format!("{path_str}|{n}"))))
            })
        }
    }

    #[tokio::test]
    async fn owned_resolve_context_args_aliases_depths_and_fallback() {
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query {
                    items: [L1!]!
                    fb(n: Int): String!
                }
                type L1 {
                    leaf(tag: String): String!
                    child: L2!
                }
                type L2 {
                    leaf(tag: String): String!
                    child: L3!
                }
                type L3 {
                    leaf(tag: String): String!
                }
                ",
            )
            .sync_resolver("Query", "items", |_| {
                Ok(Value::List(vec![Value::object([(
                    "child",
                    Value::object([("child", Value::empty_object())]),
                )])]))
            })
            .resolver_impl("L1", "leaf", InspectOwnedResolver)
            .resolver_impl("L2", "leaf", InspectOwnedResolver)
            .resolver_impl("L3", "leaf", InspectOwnedResolver)
            .resolver_impl("Query", "fb", BorrowedFallbackResolver)
            .build()
            .unwrap();

        // Exercises depth 3 (inline), depth 4 (inline with parent_path cap 3),
        // depth 5 (heap spill), alias in path(), empty & non-empty arguments,
        // and fallback when `resolve_owned` returns `None`.
        let query = r#"{
            items {
                d3: leaf
                child {
                    d4: leaf(tag: "ok")
                    child {
                        d5: leaf(tag: "deep")
                    }
                }
            }
            aliasedFb: fb(n: 42)
        }"#;
        let resp = execute(&schema, ExecutionRequest::new(query)).await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"items":[{"d3":"items.0.d3|none|0","child":{"d4":"items.0.child.d4|ok|1","child":{"d5":"items.0.child.child.d5|deep|1"}}}],"aliasedFb":"aliasedFb|42"}}"#
        );
    }

    #[tokio::test]
    async fn owned_and_borrowed_context_data_and_local_accessors() {
        #[derive(Debug, PartialEq, Eq)]
        struct Svc(&'static str);
        #[derive(Debug, PartialEq, Eq)]
        struct DirectSvc(u32);
        #[derive(Debug, PartialEq, Eq)]
        struct Tag(&'static str);
        #[derive(Debug, PartialEq, Eq)]
        struct DirectTag(u32);

        struct CheckOwnedAccessors {
            svc: Arc<Svc>,
            tag: Arc<Tag>,
        }

        impl FieldResolver for CheckOwnedAccessors {
            fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                ResolveFuture::err(FieldError::new("expected resolve_owned"))
            }

            fn resolve_owned<'a>(
                &'a self,
                ctx: &mut Option<OwnedResolveContext<'a>>,
            ) -> Option<ResolveFuture<'a>> {
                let ctx = ctx.take()?;
                let expected_svc = Arc::clone(&self.svc);
                let expected_tag = Arc::clone(&self.tag);
                Some(ResolveFuture::pending(async move {
                    assert_eq!(ctx.data_opt::<Svc>(), Some(&Svc("wrapped-svc")));
                    assert!(Arc::ptr_eq(
                        &ctx.data_arc::<Svc>().expect("svc arc"),
                        &expected_svc
                    ));
                    assert_eq!(ctx.data_opt::<DirectSvc>(), Some(&DirectSvc(7)));
                    assert_eq!(ctx.data_arc::<DirectSvc>().as_deref(), Some(&DirectSvc(7)));
                    assert_eq!(ctx.local_opt::<Tag>(), Some(&Tag("wrapped-tag")));
                    assert!(Arc::ptr_eq(
                        &ctx.local_arc::<Tag>().expect("tag arc"),
                        &expected_tag
                    ));
                    assert_eq!(ctx.local_opt::<DirectTag>(), Some(&DirectTag(9)));
                    assert_eq!(ctx.local_arc::<DirectTag>().as_deref(), Some(&DirectTag(9)));
                    Ok(ResolvedValue::new(Value::from("owned-ok")))
                }))
            }
        }

        let svc = Arc::new(Svc("wrapped-svc"));
        let tag = Arc::new(Tag("wrapped-tag"));
        let svc_check = Arc::clone(&svc);
        let tag_check = Arc::clone(&tag);

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { owned: String! borrowed: String! }")
            .resolver_impl(
                "Query",
                "owned",
                CheckOwnedAccessors {
                    svc: Arc::clone(&svc),
                    tag: Arc::clone(&tag),
                },
            )
            .sync_resolver("Query", "borrowed", move |ctx| {
                assert_eq!(ctx.data_opt::<Svc>(), Some(&Svc("wrapped-svc")));
                assert!(Arc::ptr_eq(
                    &ctx.data_arc::<Svc>().expect("svc arc"),
                    &svc_check
                ));
                assert_eq!(ctx.data_opt::<DirectSvc>(), Some(&DirectSvc(7)));
                assert_eq!(ctx.local_opt::<Tag>(), Some(&Tag("wrapped-tag")));
                assert!(Arc::ptr_eq(
                    &ctx.local_arc::<Tag>().expect("tag arc"),
                    &tag_check
                ));
                assert_eq!(ctx.local_opt::<DirectTag>(), Some(&DirectTag(9)));
                Ok(Value::from("borrowed-ok"))
            })
            .build()
            .unwrap();

        let req = ExecutionRequest::new("{ owned borrowed }")
            .data(svc)
            .data(DirectSvc(7))
            .local(tag)
            .local(DirectTag(9));
        let resp = execute(&schema, req).await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"owned":"owned-ok","borrowed":"borrowed-ok"}}"#
        );
    }
}

#[cfg(test)]
mod request_data_tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    struct Svc(u32);

    struct Pad<const N: usize>;

    fn fill_past_threshold(data: &mut RequestData) {
        data.insert(Pad::<0>)
            .insert(Pad::<1>)
            .insert(Pad::<2>)
            .insert(Pad::<3>)
            .insert(Pad::<4>)
            .insert(Pad::<5>)
            .insert(Pad::<6>)
            .insert(Pad::<7>)
            .insert(Pad::<8>)
            .insert(Pad::<9>)
            .insert(Pad::<10>)
            .insert(Pad::<11>)
            .insert(Pad::<12>);
        assert!(data.len() > crate::map::INDEX_THRESHOLD);
    }

    #[test]
    fn len_is_empty_contains_and_wrapped_arc_fallback_small_and_large() {
        for large in [false, true] {
            let mut data = RequestData::new();
            assert!(data.is_empty());
            assert_eq!(data.len(), 0);
            assert!(!data.contains::<Svc>());
            assert_eq!(data.get::<Svc>(), None);
            assert!(data.get_arc::<Svc>().is_none());

            if large {
                fill_past_threshold(&mut data);
            }
            let base_len = data.len();

            let svc = Arc::new(Svc(42));
            data.insert(Arc::clone(&svc));
            assert!(!data.is_empty());
            assert_eq!(data.len(), base_len + 1);
            assert!(data.contains::<Svc>());
            assert!(data.contains::<Arc<Svc>>());
            assert_eq!(data.get::<Svc>(), Some(&Svc(42)));
            let got_arc = data.get_arc::<Svc>().expect("wrapped arc found");
            assert!(Arc::ptr_eq(&got_arc, &svc));
            let got_explicit_arc = data.get::<Arc<Svc>>().expect("explicit Arc<Svc>");
            assert!(Arc::ptr_eq(got_explicit_arc, &svc));

            // Cloned RequestData exercises the Arc::try_unwrap fallback inside remove.
            let mut cloned = data.clone();
            let removed_cloned = cloned.remove::<Svc>().expect("removed inner arc");
            assert!(Arc::ptr_eq(&removed_cloned, &svc));
            assert_eq!(cloned.len(), base_len);
            assert!(!cloned.contains::<Svc>());

            // Unique owner unwraps cleanly and returns the exact same inner Arc.
            let removed = data.remove::<Svc>().expect("removed inner arc");
            assert!(Arc::ptr_eq(&removed, &svc));
            assert_eq!(data.len(), base_len);
            assert!(!data.contains::<Svc>());
        }
    }

    #[test]
    fn direct_entry_takes_precedence_over_wrapped_arc_in_both_orders_and_sizes() {
        for large in [false, true] {
            for direct_first in [false, true] {
                let mut data = RequestData::new();
                if large {
                    fill_past_threshold(&mut data);
                }
                let wrapped = Arc::new(Svc(1));
                let direct = Arc::new(Svc(2));
                if direct_first {
                    data.insert_arc(Arc::clone(&direct))
                        .insert(Arc::clone(&wrapped));
                } else {
                    data.insert(Arc::clone(&wrapped))
                        .insert_arc(Arc::clone(&direct));
                }

                assert!(data.contains::<Svc>());
                assert_eq!(data.get::<Svc>(), Some(&Svc(2)));
                assert!(Arc::ptr_eq(&data.get_arc::<Svc>().unwrap(), &direct));
                // Explicit Arc<Svc> lookup still finds the wrapped entry.
                assert!(Arc::ptr_eq(data.get::<Arc<Svc>>().unwrap(), &wrapped));

                // Removing Svc returns the direct entry and leaves no wrapped
                // Arc<Svc> behind for a later lookup to resurrect.
                let removed = data.remove::<Svc>().expect("direct removed");
                assert!(Arc::ptr_eq(&removed, &direct));
                assert!(!data.contains::<Svc>());
                assert!(data.get::<Svc>().is_none());
                assert!(data.get_arc::<Svc>().is_none());
                assert!(data.remove::<Svc>().is_none());
            }
        }
    }

    #[test]
    fn insert_arc_is_not_matched_as_nested_arc() {
        let mut data = RequestData::new();
        let svc = Arc::new(Svc(99));
        data.insert_arc(Arc::clone(&svc));
        assert!(data.contains::<Svc>());
        assert!(!data.contains::<Arc<Svc>>());
        assert_eq!(data.get::<Arc<Svc>>(), None);
        assert!(Arc::ptr_eq(&data.get_arc::<Svc>().unwrap(), &svc));
    }
}

#[cfg(test)]
mod parent_downcast_tests {
    use super::*;
    use crate::{ExecutionRequest, SchemaBuilder, execute};

    #[derive(Debug, PartialEq, Eq)]
    struct ParentA {
        id: String,
        secret: u32,
    }

    impl TypedObject for ParentA {
        fn type_name(&self) -> &'static str {
            "Node"
        }

        fn field(&self, name: &str) -> Option<ObjectField<'_>> {
            match name {
                "id" => Some(ObjectField::Str(&self.id)),
                _ => None,
            }
        }

        fn to_value_object(&self) -> OrderedMap<String, Value> {
            OrderedMap::from_iter([("id".to_owned(), Value::from(self.id.as_str()))])
        }

        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }

        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct ParentB {
        label: String,
    }

    impl TypedObject for ParentB {
        fn type_name(&self) -> &'static str {
            "Other"
        }

        fn field(&self, name: &str) -> Option<ObjectField<'_>> {
            match name {
                "label" => Some(ObjectField::Str(&self.label)),
                _ => None,
            }
        }

        fn to_value_object(&self) -> OrderedMap<String, Value> {
            OrderedMap::from_iter([("label".to_owned(), Value::from(self.label.as_str()))])
        }

        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }

        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    // Compile-time lifetime check: `parent_downcast` borrows with `'a`, not `&self`,
    // so the returned reference outlives the anonymous `&ResolveContext<'a>` borrow.
    fn borrow_parent_with_ctx_lifetime<'a>(ctx: &ResolveContext<'a>) -> &'a ParentA {
        let borrowed: &'a ParentA = ctx.parent_downcast::<ParentA>().unwrap();
        borrowed
    }

    // Compile-time lifetime check: `parent_typed` borrows with `'a`, not `&self`.
    fn borrow_parent_typed_with_ctx_lifetime<'a>(ctx: &ResolveContext<'a>) -> &'a dyn TypedObject {
        let typed: &'a dyn TypedObject = ctx.parent_typed().unwrap();
        typed
    }

    struct BorrowedParentCheckResolver {
        expected_a: Arc<ParentA>,
    }

    impl FieldResolver for BorrowedParentCheckResolver {
        fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            let expected_a = Arc::clone(&self.expected_a);
            ResolveFuture::pending(async move {
                let outcome = match ctx.arg_value("case").and_then(Value::as_str).unwrap() {
                    "match" => {
                        let ref_a = ctx.parent_downcast::<ParentA>().expect("ParentA ref");
                        assert!(std::ptr::eq(ref_a, Arc::as_ptr(&expected_a)));
                        assert_eq!(ref_a.secret, 42);

                        let arc_a = ctx.parent_downcast_arc::<ParentA>().expect("ParentA arc");
                        assert!(Arc::ptr_eq(&arc_a, &expected_a));

                        let typed = ctx.parent_typed().expect("ParentA typed");
                        assert_eq!(typed.type_name(), "Node");
                        assert_eq!(
                            typed.field("id").map(ObjectField::into_value),
                            Some(Value::from("a1"))
                        );

                        // Exercise the `'a`-preserving lifetime helpers.
                        let id_from_ref = borrow_parent_with_ctx_lifetime(&ctx).id.clone();
                        let tn_from_typed = borrow_parent_typed_with_ctx_lifetime(&ctx)
                            .type_name()
                            .to_owned();
                        format!("{id_from_ref}:{tn_from_typed}:{}", ref_a.secret)
                    }
                    "mismatch" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        let typed = ctx.parent_typed().expect("ParentB typed");
                        assert_eq!(typed.type_name(), "Other");
                        format!("mismatch:{}", typed.type_name())
                    }
                    "object" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        assert!(ctx.parent_typed().is_none());
                        "object:none".to_owned()
                    }
                    "null" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        assert!(ctx.parent_typed().is_none());
                        "null:none".to_owned()
                    }
                    other => panic!("unexpected case: {other}"),
                };
                Ok(ResolvedValue::new(Value::String(outcome)))
            })
        }
    }

    struct OwnedParentCheckResolver {
        expected_a: Arc<ParentA>,
    }

    impl FieldResolver for OwnedParentCheckResolver {
        fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            ResolveFuture::err(FieldError::new("expected resolve_owned"))
        }

        fn resolve_owned<'a>(
            &'a self,
            ctx: &mut Option<OwnedResolveContext<'a>>,
        ) -> Option<ResolveFuture<'a>> {
            let ctx = ctx.take()?;
            let expected_a = Arc::clone(&self.expected_a);
            Some(ResolveFuture::pending(async move {
                let outcome = match ctx.arg_value("case").and_then(Value::as_str).unwrap() {
                    "match" => {
                        let ref_a = ctx.parent_downcast::<ParentA>().expect("ParentA ref");
                        assert!(std::ptr::eq(ref_a, Arc::as_ptr(&expected_a)));
                        assert_eq!(ref_a.secret, 42);

                        let arc_a = ctx.parent_downcast_arc::<ParentA>().expect("ParentA arc");
                        assert!(Arc::ptr_eq(&arc_a, &expected_a));

                        let typed = ctx.parent_typed().expect("ParentA typed");
                        assert_eq!(typed.type_name(), "Node");
                        assert_eq!(
                            typed.field("id").map(ObjectField::into_value),
                            Some(Value::from("a1"))
                        );

                        // Parity with `as_resolve_context()`.
                        let rctx = ctx.as_resolve_context();
                        assert!(std::ptr::eq(
                            rctx.parent_downcast::<ParentA>().unwrap(),
                            Arc::as_ptr(&expected_a)
                        ));
                        assert_eq!(rctx.parent_typed().unwrap().type_name(), "Node");

                        format!("{}:{}:{}", ref_a.id, typed.type_name(), ref_a.secret)
                    }
                    "mismatch" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        let typed = ctx.parent_typed().expect("ParentB typed");
                        assert_eq!(typed.type_name(), "Other");
                        format!("mismatch:{}", typed.type_name())
                    }
                    "object" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        assert!(ctx.parent_typed().is_none());
                        "object:none".to_owned()
                    }
                    "null" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        assert!(ctx.parent_typed().is_none());
                        "null:none".to_owned()
                    }
                    other => panic!("unexpected case: {other}"),
                };
                Ok(ResolvedValue::new(Value::String(outcome)))
            }))
        }
    }

    #[tokio::test]
    async fn resolve_context_and_owned_context_parent_downcast_helpers() {
        let parent_a = Arc::new(ParentA {
            id: "a1".to_owned(),
            secret: 42,
        });
        let parent_b = Arc::new(ParentB {
            label: "b1".to_owned(),
        });

        let a_for_query = Arc::clone(&parent_a);
        let b_for_query = Arc::clone(&parent_b);

        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query {
                    typedA: Node!
                    typedB: Node!
                    plainObj: Node!
                    rootBorrowed(case: String!): String!
                    rootOwned(case: String!): String!
                }
                type Node {
                    borrowed(case: String!): String!
                    owned(case: String!): String!
                }
                ",
            )
            .sync_resolver("Query", "typedA", move |_| {
                Ok(Value::Typed(
                    Arc::clone(&a_for_query) as Arc<dyn TypedObject>
                ))
            })
            .sync_resolver("Query", "typedB", move |_| {
                Ok(Value::Typed(
                    Arc::clone(&b_for_query) as Arc<dyn TypedObject>
                ))
            })
            .sync_resolver("Query", "plainObj", |_| {
                Ok(Value::object([("id", Value::from("plain"))]))
            })
            .resolver_impl(
                "Query",
                "rootBorrowed",
                BorrowedParentCheckResolver {
                    expected_a: Arc::clone(&parent_a),
                },
            )
            .resolver_impl(
                "Query",
                "rootOwned",
                OwnedParentCheckResolver {
                    expected_a: Arc::clone(&parent_a),
                },
            )
            .resolver_impl(
                "Node",
                "borrowed",
                BorrowedParentCheckResolver {
                    expected_a: Arc::clone(&parent_a),
                },
            )
            .resolver_impl(
                "Node",
                "owned",
                OwnedParentCheckResolver {
                    expected_a: Arc::clone(&parent_a),
                },
            )
            .build()
            .unwrap();

        let query = r#"{
            typedA {
                borrowed(case: "match")
                owned(case: "match")
            }
            typedB {
                borrowed(case: "mismatch")
                owned(case: "mismatch")
            }
            plainObj {
                borrowed(case: "object")
                owned(case: "object")
            }
            rootBorrowed(case: "null")
            rootOwned(case: "null")
        }"#;
        let resp = execute(&schema, ExecutionRequest::new(query)).await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"typedA":{"borrowed":"a1:Node:42","owned":"a1:Node:42"},"typedB":{"borrowed":"mismatch:Other","owned":"mismatch:Other"},"plainObj":{"borrowed":"object:none","owned":"object:none"},"rootBorrowed":"null:none","rootOwned":"null:none"}}"#
        );
    }
}

#[cfg(test)]
mod sync_field_resolver_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::{ExecutionRequest, SchemaBuilder, execute};

    #[derive(Debug)]
    struct PrefixSyncResolver {
        prefix: String,
        calls: AtomicUsize,
    }

    impl SyncFieldResolver for PrefixSyncResolver {
        fn resolve_sync(&self, ctx: ResolveContext<'_>) -> Result<Value, FieldError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if ctx.field_def.name == "fail" {
                return Err(FieldError::new(format!("{}boom", self.prefix)));
            }
            if let Some(name) = ctx.arg_value("name").and_then(Value::as_str) {
                return Ok(Value::String(format!(
                    "{}{}:{name}",
                    self.prefix, ctx.field_def.name
                )));
            }
            if let Some(id) = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_str)
            {
                return Ok(Value::String(format!(
                    "{}{}:{id}",
                    self.prefix, ctx.field_def.name
                )));
            }
            Ok(Value::String(format!(
                "{}{}",
                self.prefix, ctx.field_def.name
            )))
        }
    }

    #[tokio::test]
    async fn adapter_implements_resolve_and_resolve_detached_with_ready_future() {
        struct VerifyAdapter {
            adapter: SyncFieldResolverAdapter<PrefixSyncResolver>,
            verified: Arc<AtomicUsize>,
        }

        impl FieldResolver for VerifyAdapter {
            fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                // Verify `resolve_detached` returns a ready `ResolveFuture`.
                let detached = self
                    .adapter
                    .resolve_detached(ctx.with_arguments(ctx.arguments));
                assert!(
                    detached.as_ref().is_some_and(ResolveFuture::is_ready),
                    "resolve_detached must return Some(ready ResolveFuture)"
                );

                // Verify `resolve_detached_borrowed` also returns a ready `ResolveFuture`.
                let borrowed = self
                    .adapter
                    .resolve_detached_borrowed(ctx.with_arguments(ctx.arguments));
                assert!(
                    borrowed.as_ref().is_some_and(ResolveFuture::is_ready),
                    "resolve_detached_borrowed must return Some(ready ResolveFuture)"
                );

                // Verify `resolve` returns a ready `ResolveFuture`.
                let fut = self.adapter.resolve(ctx);
                assert!(fut.is_ready(), "resolve must return a ready ResolveFuture");

                self.verified.fetch_add(1, Ordering::SeqCst);
                fut
            }
        }

        let verified = Arc::new(AtomicUsize::new(0));
        let ok_verifier = VerifyAdapter {
            adapter: SyncFieldResolverAdapter(PrefixSyncResolver {
                prefix: "ok:".to_owned(),
                calls: AtomicUsize::new(0),
            }),
            verified: Arc::clone(&verified),
        };
        let err_verifier = VerifyAdapter {
            adapter: SyncFieldResolverAdapter(PrefixSyncResolver {
                prefix: "err:".to_owned(),
                calls: AtomicUsize::new(0),
            }),
            verified: Arc::clone(&verified),
        };

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { greet(name: String!): String! fail: String }")
            .resolver_impl("Query", "greet", ok_verifier)
            .resolver_impl("Query", "fail", err_verifier)
            .build()
            .unwrap();

        let resp = execute(
            &schema,
            ExecutionRequest::new(r#"{ greet(name: "Ada") fail }"#),
        )
        .await;
        assert_eq!(verified.load(Ordering::SeqCst), 2);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"greet":"ok:greet:Ada","fail":null}"#
        );
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(resp.errors[0].message, "err:boom");
    }

    #[tokio::test]
    async fn shared_arc_sync_field_resolver_executes_across_multiple_fields() {
        let shared = Arc::new(PrefixSyncResolver {
            prefix: "p:".to_owned(),
            calls: AtomicUsize::new(0),
        });
        let dyn_shared: Arc<dyn SyncFieldResolver> = Arc::clone(&shared) as _;

        let mut registry = ResolverRegistry::new();
        registry
            .register_sync_resolver_impl("Query", "alpha", Arc::clone(&shared))
            .register_sync_resolver_impl("Query", "fail", Arc::clone(&dyn_shared));

        let schema = SchemaBuilder::new()
            .add_sdl(
                "
                type Query {
                    alpha(name: String!): String!
                    beta: String!
                    items: [Item!]!
                    fail: String
                }
                type Item {
                    id: ID!
                    label: String!
                }
                ",
            )
            .resolvers(registry)
            .sync_resolver_impl("Query", "beta", Arc::clone(&shared))
            .sync_resolver("Query", "items", |_| {
                Ok(Value::List(vec![
                    Value::object([("id", Value::from("1"))]),
                    Value::object([("id", Value::from("2"))]),
                    Value::object([("id", Value::from("3"))]),
                ]))
            })
            .sync_resolver_impl("Item", "label", Arc::clone(&shared))
            .build()
            .unwrap();

        // All four registrations + local `shared` + `dyn_shared` share the same instance.
        assert_eq!(Arc::strong_count(&shared), 6);

        let resp = execute(
            &schema,
            ExecutionRequest::new(r#"{ alpha(name: "x") beta items { id label } fail }"#),
        )
        .await;
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"alpha":"p:alpha:x","beta":"p:beta","items":[{"id":"1","label":"p:label:1"},{"id":"2","label":"p:label:2"},{"id":"3","label":"p:label:3"}],"fail":null}"#
        );
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(resp.errors[0].message, "p:boom");
        // alpha (1) + beta (1) + 3 items (3) + fail (1) = 6 calls on the same shared instance.
        assert_eq!(shared.calls.load(Ordering::SeqCst), 6);
    }
}

#[cfg(test)]
mod detached_core_field_resolver_tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::{ExecutionRequest, SchemaBuilder, execute};

    #[derive(Debug)]
    struct HybridDetachedResolver {
        prefix: String,
        cached: HashMap<String, String>,
        calls: AtomicUsize,
    }

    impl DetachedCoreFieldResolver for HybridDetachedResolver {
        fn resolve_detached<'a>(&'a self, ctx: ResolveContext<'_>) -> ResolveFuture<'a> {
            self.calls.fetch_add(1, Ordering::SeqCst);

            let key = ctx
                .arg_value("key")
                .and_then(Value::as_str)
                .or_else(|| {
                    ctx.parent
                        .as_object()
                        .and_then(|o| o.get("id"))
                        .and_then(Value::as_str)
                })
                .unwrap_or(ctx.field_def.name.as_str())
                .to_owned();

            if key == "sync_err" {
                return ResolveFuture::err(FieldError::new(format!("{}sync-boom", self.prefix)));
            }
            if key == "async_err" {
                return ResolveFuture::pending_value(async move {
                    tokio::task::yield_now().await;
                    Err(FieldError::new(format!("{}async-boom", self.prefix)))
                });
            }
            if let Some(hit) = self.cached.get(&key) {
                return ResolveFuture::ok(Value::String(format!("{}hit:{hit}", self.prefix)));
            }

            // Borrow `&self` across `.await` to prove `resolve_detached_borrowed`
            // does not require `'static` futures or per-call `Arc` clones.
            ResolveFuture::pending_value(async move {
                tokio::task::yield_now().await;
                Ok(Value::String(format!("{}miss:{key}", self.prefix)))
            })
        }
    }

    fn make_hybrid(prefix: &str) -> HybridDetachedResolver {
        let mut cached = HashMap::new();
        cached.insert("1".to_owned(), "one".to_owned());
        cached.insert("3".to_owned(), "three".to_owned());
        cached.insert("hot".to_owned(), "cached".to_owned());
        HybridDetachedResolver {
            prefix: prefix.to_owned(),
            cached,
            calls: AtomicUsize::new(0),
        }
    }

    #[tokio::test]
    async fn adapter_returns_ready_on_sync_hits_and_pending_on_async_loads() {
        struct VerifyAdapter {
            adapter: DetachedCoreFieldResolverAdapter<HybridDetachedResolver>,
            ready_count: Arc<AtomicUsize>,
            pending_count: Arc<AtomicUsize>,
        }

        impl FieldResolver for VerifyAdapter {
            fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                let expect_ready = matches!(
                    ctx.arg_value("key").and_then(Value::as_str),
                    Some("hot" | "sync_err")
                );

                // Verify `resolve_detached_borrowed` returns Some(Ready) or Some(Pending).
                let borrowed = self
                    .adapter
                    .resolve_detached_borrowed(ctx.with_arguments(ctx.arguments));
                if expect_ready {
                    assert!(
                        borrowed.as_ref().is_some_and(ResolveFuture::is_ready),
                        "expected Some(ready ResolveFuture) on sync path"
                    );
                    self.ready_count.fetch_add(1, Ordering::SeqCst);
                } else {
                    assert!(
                        borrowed.as_ref().is_some_and(ResolveFuture::is_pending),
                        "expected Some(pending ResolveFuture) on async path"
                    );
                    self.pending_count.fetch_add(1, Ordering::SeqCst);
                }

                // Also verify `resolve` delegates identically.
                let fut = self.adapter.resolve(ctx);
                if expect_ready {
                    assert!(fut.is_ready());
                } else {
                    assert!(fut.is_pending());
                }
                fut
            }
        }

        let ready_count = Arc::new(AtomicUsize::new(0));
        let pending_count = Arc::new(AtomicUsize::new(0));
        let verifier = VerifyAdapter {
            adapter: DetachedCoreFieldResolverAdapter(make_hybrid("v:")),
            ready_count: Arc::clone(&ready_count),
            pending_count: Arc::clone(&pending_count),
        };

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { lookup(key: String!): String }")
            .resolver_impl("Query", "lookup", verifier)
            .build()
            .unwrap();

        let resp = execute(
            &schema,
            ExecutionRequest::new(
                r#"{
                    a: lookup(key: "hot")
                    b: lookup(key: "cold")
                    c: lookup(key: "sync_err")
                    d: lookup(key: "async_err")
                }"#,
            ),
        )
        .await;
        assert_eq!(ready_count.load(Ordering::SeqCst), 2);
        assert_eq!(pending_count.load(Ordering::SeqCst), 2);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"a":"v:hit:cached","b":"v:miss:cold","c":null,"d":null}"#
        );
        let msgs: Vec<&str> = resp.errors.iter().map(|e| e.message.as_str()).collect();
        assert_eq!(msgs, vec!["v:sync-boom", "v:async-boom"]);
    }

    #[tokio::test]
    async fn shared_arc_detached_core_field_resolver_executes_across_multiple_fields() {
        let shared = Arc::new(make_hybrid("s:"));
        let dyn_shared: Arc<dyn DetachedCoreFieldResolver> = Arc::clone(&shared) as _;

        let mut registry = ResolverRegistry::new();
        registry
            .register_detached_resolver_impl("Query", "hot", Arc::clone(&shared))
            .register_detached_resolver_impl("Query", "fail", Arc::clone(&dyn_shared));

        let schema = SchemaBuilder::new()
            .add_sdl(
                "
                type Query {
                    hot(key: String!): String!
                    cold(key: String!): String!
                    items: [Item!]!
                    fail(key: String!): String
                }
                type Item {
                    id: ID!
                    label: String!
                }
                ",
            )
            .resolvers(registry)
            .detached_resolver_impl("Query", "cold", Arc::clone(&shared))
            .sync_resolver("Query", "items", |_| {
                Ok(Value::List(vec![
                    Value::object([("id", Value::from("1"))]),
                    Value::object([("id", Value::from("2"))]),
                    Value::object([("id", Value::from("3"))]),
                    Value::object([("id", Value::from("4"))]),
                ]))
            })
            .detached_resolver_impl("Item", "label", Arc::clone(&dyn_shared))
            .build()
            .unwrap();

        // 4 registrations + `shared` + `dyn_shared` = 6 handles to one instance.
        assert_eq!(Arc::strong_count(&shared), 6);

        let resp = execute(
            &schema,
            ExecutionRequest::new(
                r#"{
                    hot(key: "hot")
                    cold(key: "remote")
                    items { id label }
                    fail(key: "async_err")
                }"#,
            ),
        )
        .await;
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"hot":"s:hit:cached","cold":"s:miss:remote","items":[{"id":"1","label":"s:hit:one"},{"id":"2","label":"s:miss:2"},{"id":"3","label":"s:hit:three"},{"id":"4","label":"s:miss:4"}],"fail":null}"#
        );
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(resp.errors[0].message, "s:async-boom");
        // hot (1) + cold (1) + 4 list items (4) + fail (1) = 7 calls on one shared instance.
        assert_eq!(shared.calls.load(Ordering::SeqCst), 7);
    }

    #[tokio::test]
    async fn list_execution_hits_detached_borrowed_fast_path_for_sync_and_async_items() {
        struct SpyDetached<R> {
            adapter: DetachedCoreFieldResolverAdapter<R>,
            detached_ready: Arc<AtomicUsize>,
            detached_pending: Arc<AtomicUsize>,
        }

        impl<R: DetachedCoreFieldResolver> FieldResolver for SpyDetached<R> {
            fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                panic!("executor must take resolve_detached_borrowed, not resolve");
            }

            fn resolve_detached_borrowed<'a>(
                &'a self,
                ctx: ResolveContext<'_>,
            ) -> Option<ResolveFuture<'a>> {
                let fut = self.adapter.resolve_detached_borrowed(ctx)?;
                if fut.is_ready() {
                    self.detached_ready.fetch_add(1, Ordering::SeqCst);
                } else {
                    self.detached_pending.fetch_add(1, Ordering::SeqCst);
                }
                Some(fut)
            }
        }

        struct FallbackOnly(HybridDetachedResolver);

        impl FieldResolver for FallbackOnly {
            fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                self.0.resolve_detached(ctx)
            }
        }

        let sdl = "
            type Query { items: [Item!]! }
            type Item { id: ID! label: String! }
        ";
        let make_items = |_: ResolveContext<'_>| {
            Ok(Value::List(vec![
                Value::object([("id", Value::from("1"))]),
                Value::object([("id", Value::from("2"))]),
                Value::object([("id", Value::from("3"))]),
                Value::object([("id", Value::from("4"))]),
            ]))
        };

        let detached_ready = Arc::new(AtomicUsize::new(0));
        let detached_pending = Arc::new(AtomicUsize::new(0));

        let fast_schema = SchemaBuilder::new()
            .add_sdl(sdl)
            .sync_resolver("Query", "items", make_items)
            .resolver_impl(
                "Item",
                "label",
                SpyDetached {
                    adapter: DetachedCoreFieldResolverAdapter(make_hybrid("l:")),
                    detached_ready: Arc::clone(&detached_ready),
                    detached_pending: Arc::clone(&detached_pending),
                },
            )
            .build()
            .unwrap();

        let fallback_schema = SchemaBuilder::new()
            .add_sdl(sdl)
            .sync_resolver("Query", "items", make_items)
            .resolver_impl("Item", "label", FallbackOnly(make_hybrid("l:")))
            .build()
            .unwrap();

        let query = "{ items { id label } }";
        let fast_resp = execute(&fast_schema, ExecutionRequest::new(query)).await;
        let fallback_resp = execute(&fallback_schema, ExecutionRequest::new(query)).await;

        assert!(fast_resp.errors.is_empty(), "{:?}", fast_resp.errors);
        assert_eq!(
            fast_resp.data.as_ref().unwrap().to_json_string(),
            fallback_resp.data.as_ref().unwrap().to_json_string()
        );
        assert_eq!(
            fast_resp.data.as_ref().unwrap().to_json_string(),
            r#"{"items":[{"id":"1","label":"l:hit:one"},{"id":"2","label":"l:miss:2"},{"id":"3","label":"l:hit:three"},{"id":"4","label":"l:miss:4"}]}"#
        );
        // Items 1 and 3 hit Ready; items 2 and 4 hit Pending — all via resolve_detached_borrowed.
        assert_eq!(detached_ready.load(Ordering::SeqCst), 2);
        assert_eq!(detached_pending.load(Ordering::SeqCst), 2);
    }

    struct PassThroughItemLabelWrapper;

    impl crate::FieldWrapper for PassThroughItemLabelWrapper {
        fn wraps_field(
            &self,
            parent_type: &ObjectType,
            field_def: &FieldDef,
            _has_custom_resolver: bool,
            _depth: usize,
        ) -> bool {
            parent_type.name == "Item" && field_def.name == "label"
        }

        fn wrap_field<'a>(
            &'a self,
            ctx: crate::FieldWrapContext<'a>,
            next: crate::NextField<'a>,
        ) -> ResolveFuture<'a> {
            next.resolve(ctx)
        }
    }

    impl crate::Instrumentation for PassThroughItemLabelWrapper {
        fn phases(&self) -> crate::InstrumentationPhases {
            crate::InstrumentationPhases::FIELD
        }

        fn has_field_callbacks(&self) -> bool {
            false
        }

        fn field_wrapper(&self) -> Option<&dyn crate::FieldWrapper> {
            Some(self)
        }
    }

    struct ParentSwapItemLabelWrapper;

    impl crate::FieldWrapper for ParentSwapItemLabelWrapper {
        fn wraps_field(
            &self,
            parent_type: &ObjectType,
            field_def: &FieldDef,
            _has_custom_resolver: bool,
            _depth: usize,
        ) -> bool {
            parent_type.name == "Item" && field_def.name == "label"
        }

        fn wrap_field<'a>(
            &'a self,
            ctx: crate::FieldWrapContext<'a>,
            next: crate::NextField<'a>,
        ) -> ResolveFuture<'a> {
            let swapped_id = match ctx
                .resolve
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_str)
            {
                Some("1") => "3",
                Some("2") => "20",
                other => other.unwrap_or("unknown"),
            };
            let replaced = Value::object([("id", Value::from(swapped_id))]);
            next.resolve_with_parent(ctx, replaced)
        }
    }

    impl crate::Instrumentation for ParentSwapItemLabelWrapper {
        fn phases(&self) -> crate::InstrumentationPhases {
            crate::InstrumentationPhases::FIELD
        }

        fn has_field_callbacks(&self) -> bool {
            false
        }

        fn field_wrapper(&self) -> Option<&dyn crate::FieldWrapper> {
            Some(self)
        }
    }

    struct AssertDetachedBorrowedSpy<R> {
        adapter: DetachedCoreFieldResolverAdapter<R>,
        detached_calls: Arc<AtomicUsize>,
    }

    impl<R: DetachedCoreFieldResolver> FieldResolver for AssertDetachedBorrowedSpy<R> {
        fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            panic!("resolve_with_parent must use resolve_detached_borrowed, not resolve");
        }

        fn resolve_detached_borrowed<'a>(
            &'a self,
            ctx: ResolveContext<'_>,
        ) -> Option<ResolveFuture<'a>> {
            self.detached_calls.fetch_add(1, Ordering::SeqCst);
            self.adapter.resolve_detached_borrowed(ctx)
        }
    }

    #[tokio::test]
    async fn field_wrapper_resolve_and_resolve_with_parent_work_with_detached_core_resolver() {
        let sdl = "
            type Query { items: [Item!]! }
            type Item { id: ID! label: String! }
        ";
        let make_items = |_: ResolveContext<'_>| {
            Ok(Value::List(vec![
                Value::object([("id", Value::from("1"))]),
                Value::object([("id", Value::from("2"))]),
            ]))
        };

        // 1. `next.resolve` exercises `DetachedCoreFieldResolverAdapter::resolve` forwarding
        //    for both Ready (id=1) and Pending (id=2) items.
        let schema_pass = SchemaBuilder::new()
            .add_sdl(sdl)
            .sync_resolver("Query", "items", make_items)
            .detached_resolver_impl("Item", "label", make_hybrid("fw:"))
            .build()
            .unwrap();
        let resp_pass = execute(
            &schema_pass,
            ExecutionRequest::new("{ items { id label } }")
                .instrumentation(Arc::new(PassThroughItemLabelWrapper)),
        )
        .await;
        assert!(resp_pass.errors.is_empty(), "{:?}", resp_pass.errors);
        assert_eq!(
            resp_pass.data.as_ref().unwrap().to_json_string(),
            r#"{"items":[{"id":"1","label":"fw:hit:one"},{"id":"2","label":"fw:miss:2"}]}"#
        );

        // 2. `next.resolve_with_parent` takes the `resolve_detached_borrowed` fast path
        //    on the replaced parent without falling back to `resolve`.
        let detached_calls = Arc::new(AtomicUsize::new(0));
        let schema_swap = SchemaBuilder::new()
            .add_sdl(sdl)
            .sync_resolver("Query", "items", make_items)
            .resolver_impl(
                "Item",
                "label",
                AssertDetachedBorrowedSpy {
                    adapter: DetachedCoreFieldResolverAdapter(make_hybrid("sw:")),
                    detached_calls: Arc::clone(&detached_calls),
                },
            )
            .build()
            .unwrap();
        let resp_swap = execute(
            &schema_swap,
            ExecutionRequest::new("{ items { id label } }")
                .instrumentation(Arc::new(ParentSwapItemLabelWrapper)),
        )
        .await;
        assert!(resp_swap.errors.is_empty(), "{:?}", resp_swap.errors);
        assert_eq!(
            resp_swap.data.as_ref().unwrap().to_json_string(),
            r#"{"items":[{"id":"1","label":"sw:hit:three"},{"id":"2","label":"sw:miss:20"}]}"#
        );
        assert_eq!(detached_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn dropping_pending_detached_core_future_mid_await_drops_cleanly_and_stays_reusable() {
        use std::pin::pin;
        use std::task::{Context, Poll};

        struct DropGuard(Arc<AtomicUsize>);
        impl Drop for DropGuard {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        struct SuspendableDetachedResolver {
            prefix: String,
            started: Arc<AtomicUsize>,
            dropped: Arc<AtomicUsize>,
        }

        impl DetachedCoreFieldResolver for SuspendableDetachedResolver {
            fn resolve_detached<'a>(&'a self, ctx: ResolveContext<'_>) -> ResolveFuture<'a> {
                let suspend = ctx
                    .arg_value("suspend")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if !suspend {
                    return ResolveFuture::pending_value(async move {
                        tokio::task::yield_now().await;
                        Ok(Value::String(format!("{}ok", self.prefix)))
                    });
                }
                let started = Arc::clone(&self.started);
                let dropped = Arc::clone(&self.dropped);
                ResolveFuture::pending_value(async move {
                    let _guard = DropGuard(dropped);
                    started.fetch_add(1, Ordering::SeqCst);
                    // Borrow `&self` across a never-completing `.await` point.
                    std::future::pending::<()>().await;
                    Ok(Value::String(format!("{}unreachable", self.prefix)))
                })
            }
        }

        let started = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let resolver = Arc::new(SuspendableDetachedResolver {
            prefix: "cancel:".to_owned(),
            started: Arc::clone(&started),
            dropped: Arc::clone(&dropped),
        });

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { run(suspend: Boolean!): String! }")
            .detached_resolver_impl("Query", "run", Arc::clone(&resolver))
            .build()
            .unwrap();

        {
            let mut exec_fut = pin!(execute(
                &schema,
                ExecutionRequest::new("{ a: run(suspend: true) b: run(suspend: true) }"),
            ));
            let waker = std::task::Waker::noop();
            let mut cx = Context::from_waker(waker);
            assert!(matches!(exec_fut.as_mut().poll(&mut cx), Poll::Pending));
            assert_eq!(started.load(Ordering::SeqCst), 2);
            assert_eq!(dropped.load(Ordering::SeqCst), 0);
        }

        // Dropping the execution future mid-`.await` drops both suspended futures cleanly.
        assert_eq!(dropped.load(Ordering::SeqCst), 2);

        // The shared resolver remains completely usable for subsequent executions.
        let resp = execute(&schema, ExecutionRequest::new("{ run(suspend: false) }")).await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"run":"cancel:ok"}"#
        );
    }
}

#[cfg(test)]
mod default_type_resolver_tests {
    use super::*;
    use crate::{ExecutionRequest, SchemaBuilder, execute};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct BorrowingKindResolver {
        field: &'static str,
        cow_calls: AtomicUsize,
        owned_calls: AtomicUsize,
    }

    impl BorrowingKindResolver {
        fn new(field: &'static str) -> Self {
            Self {
                field,
                cow_calls: AtomicUsize::new(0),
                owned_calls: AtomicUsize::new(0),
            }
        }
    }

    impl TypeResolver for BorrowingKindResolver {
        fn resolve_type(
            &self,
            _value: &Value,
            _abstract_type: &str,
            _data: &RequestData,
        ) -> Option<String> {
            self.owned_calls.fetch_add(1, Ordering::SeqCst);
            panic!("resolve_type must not be called when resolve_type_cow is overridden");
        }

        fn resolve_type_cow<'v>(
            &self,
            value: &'v Value,
            _abstract_type: &str,
            _data: &RequestData,
        ) -> Option<Cow<'v, str>> {
            self.cow_calls.fetch_add(1, Ordering::SeqCst);
            value
                .as_object()
                .and_then(|o| o.get(self.field))
                .and_then(Value::as_str)
                .map(Cow::Borrowed)
        }
    }

    struct TypedArticle {
        id: &'static str,
        title: &'static str,
    }

    impl TypedObject for TypedArticle {
        fn type_name(&self) -> &'static str {
            "Article"
        }

        fn field(&self, name: &str) -> Option<ObjectField<'_>> {
            match name {
                "id" => Some(ObjectField::Str(self.id)),
                "title" => Some(ObjectField::Str(self.title)),
                _ => None,
            }
        }

        fn to_value_object(&self) -> OrderedMap<String, Value> {
            let mut map = OrderedMap::with_capacity(2);
            map.insert("id".to_owned(), Value::from(self.id));
            map.insert("title".to_owned(), Value::from(self.title));
            map
        }

        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }

        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    #[test]
    fn registry_default_type_resolver_is_empty_and_debug() {
        let mut reg = ResolverRegistry::new();
        assert!(reg.is_empty());
        assert!(reg.default_type_resolver().is_none());
        assert!(format!("{reg:?}").contains("has_default_type_resolver: false"));

        reg.register_default_type_resolver(|_, _, _| Some("Article".to_owned()));
        assert!(!reg.is_empty());
        assert!(reg.default_type_resolver().is_some());
        assert!(format!("{reg:?}").contains("has_default_type_resolver: true"));
    }

    #[test]
    fn resolve_type_cow_borrows_without_alloc_including_through_arc() {
        let concrete = Arc::new(BorrowingKindResolver::new("kind"));
        let dyn_arc: Arc<dyn TypeResolver> = Arc::clone(&concrete) as _;
        let val = Value::object([("kind", Value::from("Article"))]);
        let data = RequestData::new();

        // Direct call
        let direct = concrete.resolve_type_cow(&val, "Node", &data);
        assert!(matches!(direct, Some(Cow::Borrowed("Article"))));

        // Through Arc<Concrete>
        let via_arc = TypeResolver::resolve_type_cow(&concrete, &val, "Node", &data);
        assert!(matches!(via_arc, Some(Cow::Borrowed("Article"))));

        // Through Arc<dyn TypeResolver>
        let via_dyn = TypeResolver::resolve_type_cow(&dyn_arc, &val, "Node", &data);
        assert!(matches!(via_dyn, Some(Cow::Borrowed("Article"))));

        assert_eq!(concrete.cow_calls.load(Ordering::SeqCst), 3);
        assert_eq!(concrete.owned_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn single_default_type_resolver_serves_multiple_interfaces_and_unions() {
        let resolver = Arc::new(BorrowingKindResolver::new("kind"));
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query {
                    node: Node
                    media: Media
                    search: [SearchResult!]!
                }
                interface Node { id: ID! }
                interface Media { title: String! }
                union SearchResult = Article | Video | Author
                type Article implements Node & Media { id: ID! title: String! }
                type Video implements Node & Media { id: ID! title: String! duration: Int! }
                type Author implements Node { id: ID! name: String! }
                ",
            )
            .sync_resolver("Query", "node", |_| {
                Ok(Value::object([
                    ("kind", Value::from("Author")),
                    ("id", Value::from("u1")),
                    ("name", Value::from("Ada")),
                ]))
            })
            .sync_resolver("Query", "media", |_| {
                Ok(Value::object([
                    ("kind", Value::from("Video")),
                    ("id", Value::from("v1")),
                    ("title", Value::from("Demo")),
                    ("duration", Value::Int(90)),
                ]))
            })
            .sync_resolver("Query", "search", |_| {
                Ok(Value::List(vec![
                    Value::object([
                        ("kind", Value::from("Article")),
                        ("id", Value::from("a1")),
                        ("title", Value::from("News")),
                    ]),
                    Value::object([
                        ("kind", Value::from("Video")),
                        ("id", Value::from("v2")),
                        ("title", Value::from("Clip")),
                        ("duration", Value::Int(12)),
                    ]),
                ]))
            })
            .default_type_resolver_impl(Arc::clone(&resolver))
            .build()
            .unwrap();

        let query = r"{
            node { __typename id ... on Author { name } }
            media { __typename title ... on Video { duration } }
            search {
                __typename
                ... on Article { title }
                ... on Video { duration }
            }
        }";
        let resp = execute(&schema, ExecutionRequest::new(query)).await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"node":{"__typename":"Author","id":"u1","name":"Ada"},"media":{"__typename":"Video","title":"Demo","duration":90},"search":[{"__typename":"Article","title":"News"},{"__typename":"Video","duration":12}]}"#
        );
        // 4 abstract values resolved via borrowing `resolve_type_cow`, 0 calls to `resolve_type`.
        assert_eq!(resolver.cow_calls.load(Ordering::SeqCst), 4);
        assert_eq!(resolver.owned_calls.load(Ordering::SeqCst), 0);
    }

    fn field_str_resolver(
        key: &'static str,
    ) -> impl Fn(&Value, &str, &RequestData) -> Option<String> + Send + Sync + 'static {
        move |v: &Value, _: &str, _: &RequestData| {
            v.as_object()
                .and_then(|o| o.get(key))
                .and_then(Value::as_str)
                .map(str::to_owned)
        }
    }

    #[tokio::test]
    async fn abstract_type_resolution_five_step_precedence_and_none_fallback() {
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query {
                    items: [Item!]!
                    unionItems: [Choice!]!
                }
                interface Item { id: ID! }
                union Choice = Article | Video
                type Article implements Item { id: ID! title: String }
                type Video implements Item { id: ID! duration: Int }
                ",
            )
            .sync_resolver("Query", "items", |_| {
                Ok(Value::List(vec![
                    // Step 1: request per-type
                    Value::object([
                        ("req_type", Value::from("Article")),
                        ("schema_type", Value::from("Video")),
                        ("id", Value::from("1")),
                    ]),
                    // Step 2: schema per-type (request per-type returns None)
                    Value::object([
                        ("schema_type", Value::from("Video")),
                        ("req_default", Value::from("Article")),
                        ("id", Value::from("2")),
                    ]),
                    // Step 3: request default (per-type resolvers return None)
                    Value::object([
                        ("req_default", Value::from("Article")),
                        ("schema_default", Value::from("Video")),
                        ("id", Value::from("3")),
                    ]),
                    // Step 4: schema default (request default returns None)
                    Value::object([
                        ("schema_default", Value::from("Video")),
                        ("__typename", Value::from("Article")),
                        ("id", Value::from("4")),
                    ]),
                    // Step 5a: built-in __typename
                    Value::object([
                        ("__typename", Value::from("Article")),
                        ("id", Value::from("5")),
                    ]),
                    // Step 5b: built-in TypedObject::type_name
                    Value::Typed(Arc::new(TypedArticle {
                        id: "6",
                        title: "Typed",
                    })),
                ]))
            })
            .sync_resolver("Query", "unionItems", |_| {
                Ok(Value::List(vec![
                    Value::object([
                        ("req_default", Value::from("Article")),
                        ("schema_default", Value::from("Video")),
                        ("id", Value::from("u1")),
                    ]),
                    Value::object([
                        ("schema_default", Value::from("Video")),
                        ("id", Value::from("u2")),
                    ]),
                    Value::object([
                        ("__typename", Value::from("Article")),
                        ("id", Value::from("u3")),
                    ]),
                ]))
            })
            .type_resolver_impl("Item", FnTypeResolver(field_str_resolver("schema_type")))
            .default_type_resolver(field_str_resolver("schema_default"))
            .build()
            .unwrap();

        let mut req_resolvers = ResolverRegistry::new();
        req_resolvers
            .register_type_resolver_impl("Item", FnTypeResolver(field_str_resolver("req_type")))
            .register_default_type_resolver(field_str_resolver("req_default"));

        let resp = execute(
            &schema,
            ExecutionRequest::new(
                "{ items { __typename id ... on Article { title } } unionItems { __typename } }",
            )
            .resolvers(Arc::new(req_resolvers)),
        )
        .await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"items":[{"__typename":"Article","id":"1","title":null},{"__typename":"Video","id":"2"},{"__typename":"Article","id":"3","title":null},{"__typename":"Video","id":"4"},{"__typename":"Article","id":"5","title":null},{"__typename":"Article","id":"6","title":"Typed"}],"unionItems":[{"__typename":"Article"},{"__typename":"Video"},{"__typename":"Article"}]}"#
        );
    }
}

#[cfg(test)]
mod resolve_future_state_tests {
    use super::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    struct CountingFuture {
        polls: Arc<AtomicUsize>,
        dropped: Arc<AtomicBool>,
        mode: CountingMode,
    }

    enum CountingMode {
        ReadyOnPoll(usize),
        PanicOnFirstPoll,
    }

    impl Drop for CountingFuture {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    impl Future for CountingFuture {
        type Output = Result<ResolvedValue, FieldError>;

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            let n = self.polls.fetch_add(1, Ordering::SeqCst) + 1;
            match self.mode {
                CountingMode::ReadyOnPoll(target) => {
                    if n >= target {
                        Poll::Ready(Ok(ResolvedValue::new(Value::Int(42))))
                    } else {
                        Poll::Pending
                    }
                }
                CountingMode::PanicOnFirstPoll => panic!("boom inside inner future"),
            }
        }
    }

    #[test]
    fn resolve_future_size_matches_two_variant_resolve_step() {
        assert_eq!(
            std::mem::size_of::<ResolveFuture<'_>>(),
            std::mem::size_of::<ResolveStep<'_>>(),
            "adding private Done variant must not bloat ResolveFuture beyond 2-variant ResolveStep"
        );
        #[cfg(target_pointer_width = "64")]
        assert_eq!(std::mem::size_of::<ResolveFuture<'_>>(), 56);
    }

    #[test]
    fn resolve_future_and_step_debug_is_phase_only() {
        let mut cx = Context::from_waker(Waker::noop());

        // Ready (Ok and Err) must print only the phase, never payload secrets.
        let mut ready_ok = ResolveFuture::ok(Value::from("secret-value"));
        assert_eq!(format!("{ready_ok:?}"), "ResolveFuture(Ready)");
        let _ = Pin::new(&mut ready_ok).poll(&mut cx);
        assert_eq!(format!("{ready_ok:?}"), "ResolveFuture(Done)");

        let ready_err = ResolveFuture::err(FieldError::new("secret-error"));
        assert_eq!(format!("{ready_err:?}"), "ResolveFuture(Ready)");
        assert_eq!(format!("{:?}", ready_err.into_step()), "Ready(..)");

        // Pending before poll, after Pending yield, and after completion.
        let mut pending = ResolveFuture::pending(CountingFuture {
            polls: Arc::new(AtomicUsize::new(0)),
            dropped: Arc::new(AtomicBool::new(false)),
            mode: CountingMode::ReadyOnPoll(2),
        });
        assert_eq!(format!("{pending:?}"), "ResolveFuture(Pending)");
        assert!(Pin::new(&mut pending).poll(&mut cx).is_pending());
        assert_eq!(format!("{pending:?}"), "ResolveFuture(Pending)");
        assert!(Pin::new(&mut pending).poll(&mut cx).is_ready());
        assert_eq!(format!("{pending:?}"), "ResolveFuture(Done)");

        // Pending after inner panic transitions to Done.
        let mut panicking = panicking_pending();
        assert_eq!(format!("{panicking:?}"), "ResolveFuture(Pending)");
        assert!(catch_unwind(AssertUnwindSafe(|| Pin::new(&mut panicking).poll(&mut cx))).is_err());
        assert_eq!(format!("{panicking:?}"), "ResolveFuture(Done)");

        // ResolveStep::Pending prints phase-only placeholder.
        let step_pending = ResolveFuture::pending(CountingFuture {
            polls: Arc::new(AtomicUsize::new(0)),
            dropped: Arc::new(AtomicBool::new(false)),
            mode: CountingMode::ReadyOnPoll(1),
        })
        .into_step();
        assert_eq!(format!("{step_pending:?}"), "Pending(..)");
    }

    #[test]
    fn resolve_future_transition_agrees_with_spec_on_every_pair() {
        use ResolveFutureAction as A;
        use ResolveFutureEvent as E;
        use ResolveFuturePhase as P;

        let expected: &[(P, E, P, A)] = &[
            // Ready (7)
            (P::Ready, E::PollEntered, P::Done, A::ReturnReady),
            (P::Ready, E::InnerPending, P::Ready, A::Invalid),
            (P::Ready, E::InnerReady, P::Ready, A::Invalid),
            (P::Ready, E::InnerPanic, P::Ready, A::Invalid),
            (P::Ready, E::Map, P::Ready, A::MapReady),
            (P::Ready, E::IntoStep, P::Done, A::UnpackReady),
            (P::Ready, E::Drop, P::Done, A::DropPayload),
            // Pending (7)
            (P::Pending, E::PollEntered, P::Pending, A::PollInner),
            (P::Pending, E::InnerPending, P::Pending, A::RestorePending),
            (P::Pending, E::InnerReady, P::Done, A::DropInnerReturnReady),
            (P::Pending, E::InnerPanic, P::Done, A::DisposeOnUnwind),
            (P::Pending, E::Map, P::Pending, A::MapPending),
            (P::Pending, E::IntoStep, P::Done, A::UnpackPending),
            (P::Pending, E::Drop, P::Done, A::DropPayload),
            // Done (7)
            (P::Done, E::PollEntered, P::Done, A::PanicDone),
            (P::Done, E::InnerPending, P::Done, A::Invalid),
            (P::Done, E::InnerReady, P::Done, A::Invalid),
            (P::Done, E::InnerPanic, P::Done, A::Invalid),
            (P::Done, E::Map, P::Done, A::PanicDone),
            (P::Done, E::IntoStep, P::Done, A::PanicDone),
            (P::Done, E::Drop, P::Done, A::Noop),
        ];

        assert_eq!(expected.len(), 3 * 7);
        for &(phase, event, next_phase, action) in expected {
            assert_eq!(
                resolve_future_transition(phase, event),
                (next_phase, action),
                "mismatch for ({phase:?}, {event:?})"
            );
        }
    }

    #[test]
    fn repolling_ready_resolve_future_panics_instead_of_fabricating_null() {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut fut = ResolveFuture::ok(Value::Int(7));
        assert!(fut.is_ready());
        assert!(!fut.is_pending());
        assert!(!fut.is_done());

        let first = Pin::new(&mut fut).poll(&mut cx);
        assert!(matches!(
            first,
            Poll::Ready(Ok(ResolvedValue {
                value: Value::Int(7),
                ..
            }))
        ));
        assert!(fut.is_done());
        assert!(!fut.is_ready());
        assert!(!fut.is_pending());

        let second = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        assert!(
            second.is_err(),
            "re-polling completed Ready ResolveFuture must panic, got: {second:?}"
        );
        assert!(fut.is_done());
    }

    #[test]
    fn pending_inner_future_drops_immediately_on_ready_while_resolve_future_alive() {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));

        let mut fut = ResolveFuture::pending(CountingFuture {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
            mode: CountingMode::ReadyOnPoll(1),
        });
        assert!(fut.is_pending());
        assert!(!dropped.load(Ordering::SeqCst));

        let poll = Pin::new(&mut fut).poll(&mut cx);
        assert!(matches!(
            poll,
            Poll::Ready(Ok(ResolvedValue {
                value: Value::Int(42),
                ..
            }))
        ));
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert!(fut.is_done());
        // `fut` is still alive here, yet its inner boxed future must already be dropped.
        assert!(
            dropped.load(Ordering::SeqCst),
            "inner boxed future must be dropped immediately upon Poll::Ready"
        );
        drop(fut);
    }

    #[test]
    fn repolling_pending_resolve_future_after_completion_panics_without_polling_inner() {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));

        let mut fut = ResolveFuture::pending(CountingFuture {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
            mode: CountingMode::ReadyOnPoll(2),
        });

        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert!(!dropped.load(Ordering::SeqCst));
        assert!(fut.is_pending());

        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(Ok(ResolvedValue {
                value: Value::Int(42),
                ..
            }))
        ));
        assert_eq!(polls.load(Ordering::SeqCst), 2);
        assert!(dropped.load(Ordering::SeqCst));
        assert!(fut.is_done());

        let repoll = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        assert!(
            repoll.is_err(),
            "re-polling completed Pending ResolveFuture must panic"
        );
        assert_eq!(
            polls.load(Ordering::SeqCst),
            2,
            "inner future must never be polled again after completion"
        );
    }

    #[test]
    fn panic_inside_pending_drops_inner_immediately_and_traps_repoll() {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));

        let mut fut = ResolveFuture::pending(CountingFuture {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
            mode: CountingMode::PanicOnFirstPoll,
        });

        let first = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        assert!(first.is_err(), "first poll must propagate inner panic");
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert!(fut.is_done());
        assert!(
            dropped.load(Ordering::SeqCst),
            "inner boxed future must be dropped immediately when poll unwinds"
        );

        let second = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        assert!(
            second.is_err(),
            "re-polling panicked ResolveFuture must panic in Done"
        );
        assert_eq!(
            polls.load(Ordering::SeqCst),
            1,
            "panicked inner future must never be polled again"
        );
    }

    #[test]
    fn dropping_pending_resolve_future_mid_flight_drops_inner() {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let dropped = Arc::new(AtomicBool::new(false));
        let guard = DropFlag(Arc::clone(&dropped));

        let mut fut = ResolveFuture::pending(async move {
            let _guard = guard;
            std::future::pending::<Result<ResolvedValue, FieldError>>().await
        });

        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));
        assert!(!dropped.load(Ordering::SeqCst));
        drop(fut);
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn constructors_into_step_map_and_done_panics() {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        // `ok` and `err` constructors produce Ready without boxing.
        assert!(matches!(
            ResolveFuture::ok(Value::Int(1)).into_step(),
            ResolveStep::Ready(Ok(ResolvedValue {
                value: Value::Int(1),
                ..
            }))
        ));
        assert!(matches!(
            ResolveFuture::err(FieldError::new("nope")).into_step(),
            ResolveStep::Ready(Err(ref e)) if e.message == "nope"
        ));

        // `From<ResolveStep>` and `pending_boxed` round-trip.
        let step = ResolveFuture::ok(Value::Int(2)).into_step();
        let back = ResolveFuture::from(step);
        assert!(back.is_ready());
        assert!(matches!(
            back.map_value(|res| res.map(|_| Value::Int(3))).into_step(),
            ResolveStep::Ready(Ok(ResolvedValue {
                value: Value::Int(3),
                ..
            }))
        ));

        let boxed: BoxFuture<'_, Result<ResolvedValue, FieldError>> =
            Box::pin(async { Ok(ResolvedValue::new(Value::Int(5))) });
        let mut pending = ResolveFuture::pending_boxed(boxed).map(|res| {
            res.map(|rv| match rv.value {
                Value::Int(n) => ResolvedValue::new(Value::Int(n + 1)),
                other => ResolvedValue::new(other),
            })
        });
        assert!(pending.is_pending());
        assert!(matches!(
            Pin::new(&mut pending).poll(&mut cx),
            Poll::Ready(Ok(ResolvedValue {
                value: Value::Int(6),
                ..
            }))
        ));
        assert!(pending.is_done());

        // `into_step` and `map` on a Done `ResolveFuture` must panic.
        assert!(
            catch_unwind(AssertUnwindSafe(move || {
                let _ = pending.into_step();
            }))
            .is_err(),
            "into_step on Done must panic"
        );

        let mut ready_done = ResolveFuture::ok(Value::Int(9));
        let _ = Pin::new(&mut ready_done).poll(&mut cx);
        assert!(ready_done.is_done());
        assert!(
            catch_unwind(AssertUnwindSafe(move || {
                drop(ready_done.map(|r| r));
            }))
            .is_err(),
            "map on Done must panic"
        );
    }

    fn panicking_pending() -> ResolveFuture<'static> {
        ResolveFuture::pending(CountingFuture {
            polls: Arc::new(AtomicUsize::new(0)),
            dropped: Arc::new(AtomicBool::new(false)),
            mode: CountingMode::PanicOnFirstPoll,
        })
    }

    #[test]
    fn into_step_and_map_are_trapped_after_inner_panic_and_repeated_repolls() {
        let mut cx = Context::from_waker(Waker::noop());

        for consume in [
            (|fut| drop(fut.into_step())) as fn(ResolveFuture<'static>),
            |fut| drop(fut.map(|res| res)),
        ] {
            let mut fut = panicking_pending();
            // The inner panic, then two trapped re-polls.
            for _ in 0..3 {
                assert!(
                    catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx))).is_err()
                );
                assert!(fut.is_done());
            }
            assert!(
                catch_unwind(AssertUnwindSafe(move || consume(fut))).is_err(),
                "consuming a panicked ResolveFuture must panic"
            );
        }
    }

    #[test]
    fn map_closure_panic_drops_payload_and_leaves_done() {
        let mut cx = Context::from_waker(Waker::noop());

        // Ready: `f` runs inside `map`, so the panic consumes the future.
        let ready_captures = Arc::new(AtomicBool::new(false));
        let guard = DropFlag(Arc::clone(&ready_captures));
        let ready = ResolveFuture::ok(Value::Int(1));
        assert!(
            catch_unwind(AssertUnwindSafe(move || {
                drop(ready.map(move |_| {
                    let _guard = guard;
                    panic!("boom inside ready map closure")
                }));
            }))
            .is_err()
        );
        assert!(ready_captures.load(Ordering::SeqCst));

        // Pending: `f` runs inside the boxed future, so the panic is an
        // `InnerPanic` and the mapped future must trap in `Done`.
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut pending = ResolveFuture::pending(CountingFuture {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
            mode: CountingMode::ReadyOnPoll(1),
        })
        .map(|_| panic!("boom inside pending map closure"));
        assert!(pending.is_pending());
        assert_eq!(polls.load(Ordering::SeqCst), 0, "`map` must stay lazy");
        for _ in 0..2 {
            assert!(
                catch_unwind(AssertUnwindSafe(|| Pin::new(&mut pending).poll(&mut cx))).is_err()
            );
            assert!(pending.is_done());
            assert!(dropped.load(Ordering::SeqCst));
            assert_eq!(polls.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn into_step_after_partial_poll_transfers_live_inner() {
        let mut cx = Context::from_waker(Waker::noop());
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut fut = ResolveFuture::pending(CountingFuture {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
            mode: CountingMode::ReadyOnPoll(2),
        });
        assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());

        let ResolveStep::Pending(mut inner) = fut.into_step() else {
            panic!("a suspended ResolveFuture must unpack as Pending");
        };
        assert!(!dropped.load(Ordering::SeqCst));
        assert!(inner.as_mut().poll(&mut cx).is_ready());
        assert_eq!(polls.load(Ordering::SeqCst), 2);
        drop(inner);
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn boxed_constructors_and_steps_reuse_the_same_allocation() {
        fn addr(fut: &BoxFuture<'_, Result<ResolvedValue, FieldError>>) -> *const () {
            std::ptr::from_ref(&**fut).cast()
        }

        let boxed: BoxFuture<'_, Result<ResolvedValue, FieldError>> = Box::pin(CountingFuture {
            polls: Arc::new(AtomicUsize::new(0)),
            dropped: Arc::new(AtomicBool::new(false)),
            mode: CountingMode::ReadyOnPoll(1),
        });
        let original = addr(&boxed);
        let step = ResolveFuture::pending_boxed(boxed).into_step();
        let ResolveStep::Pending(unpacked) = ResolveFuture::from(step).into_step() else {
            panic!("pending_boxed must unpack as Pending");
        };
        assert_eq!(addr(&unpacked), original);
    }
}
