use std::any::type_name;
use std::borrow::Cow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use artemis_core::{
    CacheHint, Cancellation, FieldDef, LocalContext, ObjectType, OrderedMap, OwnedResolveContext,
    PathSegment, RequestData, ResolveContext, ResponseHeadersHandle, Schema, SelectionSetLookahead,
    Value,
};
use artemis_dataloader::{BatchLoader, DataLoader, TryBatchLoader, TryLoader};

use super::app_data::{ContextData, lookup, lookup_arc, missing_data, missing_local};
use super::extract::FromCtx;
use super::shared::{Shared, loader_of, named_loader_of};
use crate::error::Error;
use crate::value::{FromValue, FromValueRef};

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
pub(crate) fn bad_arg_value(name: &str, e: Error) -> Error {
    if e.is_internal() {
        return e;
    }
    Error::new(format!("argument \"{name}\": {e}")).with_code(crate::error::codes::BAD_USER_INPUT)
}

#[cold]
#[inline(never)]
pub(crate) fn missing_arg(name: &str) -> Error {
    Error::new(format!("missing argument \"{name}\""))
        .with_code(crate::error::codes::BAD_USER_INPUT)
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
/// Every lookup on `Ctx` and [`super::EntityCtx`] follows one rule:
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
    ///
    /// Public conversion errors (such as built-in type mismatches or
    /// [`Error::new`]) are wrapped with the argument name and
    /// `BAD_USER_INPUT`. Internal errors returned via `?` (where
    /// [`Error::is_internal`] is `true`) pass through unchanged so they flow
    /// through [`crate::ErrorPolicy`].
    #[inline]
    pub fn arg<T: FromValue>(&self, name: &str) -> Result<T, Error> {
        match self.inner.arg(name) {
            Some(v) => T::from_value(v).map_err(|e| bad_arg_value(name, e)),
            None => T::absent().ok_or_else(|| missing_arg(name)),
        }
    }

    /// A coerced argument borrowed as `T` without allocating.
    ///
    /// Like [`Ctx::arg`], public conversion errors are wrapped with the
    /// argument name and `BAD_USER_INPUT`, while internal errors
    /// ([`Error::is_internal`]) pass through unchanged to [`crate::ErrorPolicy`].
    #[inline]
    pub fn arg_ref<T: FromValueRef<'a>>(&self, name: &str) -> Result<T, Error> {
        match self.inner.arg(name) {
            Some(v) => T::from_value_ref(v).map_err(|e| bad_arg_value(name, e)),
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
        ContextData::snapshot(self.inner.data(), &self.shared.app, self.inner.extensions())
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
    /// [`artemis_dataloader::LoaderRegistry`] in [`crate::Request::data`] (as
    /// attached by [`crate::Request::loader_registry`]). When the same loader
    /// type `L` is registered on both [`crate::ServerBuilder`] and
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
    /// `name`, falls back to [`artemis_dataloader::LoaderRegistry::get_named`]
    /// on a per-request [`artemis_dataloader::LoaderRegistry`] in
    /// [`crate::Request::data`] (as attached by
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
