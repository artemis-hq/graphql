use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use artemis_core::{
    CacheHint, Cancellation, LocalContext, OrderedMap, ResponseHeadersHandle, Schema,
    SelectionSetLookahead, Value,
};
use artemis_dataloader::{BatchLoader, DataLoader, TryBatchLoader, TryLoader};
use artemis_federation::EntityContext;
use artemis_parser as ast;

use super::app_data::{ContextData, lookup, lookup_arc, missing_data, missing_local};
use super::extract::FromEntityCtx;
use super::shared::{Shared, loader_of, named_loader_of};
use crate::error::Error;

/// The context an entity resolver registered on [`crate::ServerBuilder`]
/// receives: `artemis-federation`'s [`EntityContext`] plus dependency
/// injection and dataloaders, as for [`super::Ctx`].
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
        ContextData::snapshot(self.inner.data, &self.shared.app, self.inner.extensions)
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
    /// data; server-registered loaders take precedence. See
    /// [`super::Ctx::loader`].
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
    /// [`super::Ctx::loader_named`].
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
