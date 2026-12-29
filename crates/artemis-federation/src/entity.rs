//! Entity resolution: the `_Any` scalar, the [`EntityResolver`] batch
//! interface, the per-type registry, and the `Query._entities` resolver that
//! routes representations by `__typename`, batches them per type, and
//! returns results in the original representation order.

use std::borrow::Cow;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use artemis_core::cache_control::record_entity_cache_hint_for;
use artemis_core::{
    BoxFuture, CacheHint, FieldError, FieldResolver, LocalContext, LocalContextTree, OrderedMap,
    PathSegment, RequestData, ResolveContext, ResolveFuture, ResolvedListBuilder, ResolvedValue,
    ResponseHeaderSink, ResponseHeadersHandle, ScalarCoercer, Schema, SelectionSetLookahead, Value,
};
use artemis_parser as ast;

use crate::metadata::{EntityKind, SubgraphMetadata};

/// Fast lookup for `"__typename"`, which is almost always the first key in
/// federation representations and resolved entity objects.
#[inline]
fn get_typename(map: &OrderedMap<String, Value>) -> Option<&Value> {
    if let Some((k, v)) = map.get_index(0)
        && k.as_bytes() == b"__typename"
    {
        return Some(v);
    }
    map.get("__typename")
}

/// One entity representation from `_entities(representations:)`: an object
/// with a `__typename` and the fields of a key (plus any `@requires` fields).
#[derive(Debug, Clone, PartialEq)]
pub struct Representation {
    fields: OrderedMap<String, Value>,
}

impl Representation {
    /// Wrap a representation object. Returns `None` unless `value` is an
    /// object with a string `__typename`.
    pub fn new(value: Value) -> Option<Self> {
        match value {
            Value::Object(fields) if get_typename(&fields).and_then(Value::as_str).is_some() => {
                Some(Self { fields })
            }
            _ => None,
        }
    }

    /// The representation's `__typename`.
    pub fn type_name(&self) -> &str {
        get_typename(&self.fields)
            .and_then(Value::as_str)
            .unwrap_or_default()
    }

    /// A field of the representation.
    pub fn get(&self, name: &str) -> Option<&Value> {
        self.fields.get(name)
    }

    /// Project the representation onto `key` (see [`crate::FieldSet::select`]),
    /// e.g. to build a dataloader key from the `@key` fields.
    pub fn key(&self, key: &crate::FieldSet) -> Option<Value> {
        key.select_fields(&self.fields)
    }

    /// All fields, including `__typename`.
    pub fn fields(&self) -> &OrderedMap<String, Value> {
        &self.fields
    }

    /// Consume into the field map.
    pub fn into_fields(self) -> OrderedMap<String, Value> {
        self.fields
    }

    /// Consume into a [`Value::Object`] (handy for resolvers that return
    /// the representation itself, decorated with extra fields).
    pub fn into_value(self) -> Value {
        Value::Object(self.fields)
    }
}

/// Context passed to an [`EntityResolver`] batch.
#[derive(Clone, Copy)]
pub struct EntityContext<'a> {
    /// The executable schema.
    pub schema: &'a Schema,
    /// The `__typename` shared by every representation in the batch.
    pub type_name: &'a str,
    /// The primary `_entities` AST field node (first in source order).
    ///
    /// The `field_node`, `field_nodes` and `fragments` AST is the document
    /// exactly as written: one `_entities` selection set covers every entity
    /// type in the request, so a resolver that projects fields must keep only
    /// inline fragments and fragment spreads whose type condition applies to
    /// [`type_name`](Self::type_name). `@skip`/`@include` directives are not
    /// evaluated, and variable references are not substituted (see
    /// [`variables`](Self::variables)).
    pub field_node: &'a ast::Field,
    /// All merged `_entities` AST field nodes contributing to this response field.
    pub field_nodes: &'a [&'a ast::Field],
    /// The operation definition being executed.
    pub operation: &'a ast::OperationDefinition,
    /// Named fragment definitions in the document.
    pub fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    /// Request-scoped data (auth, a dataloader registry, ...).
    pub data: &'a RequestData,
    /// Subtree-scoped local context inherited by `_entities`.
    pub local_context: &'a LocalContext,
    /// Coerced operation variables.
    pub variables: &'a OrderedMap<String, Value>,
    /// Request-scoped `extensions` map (including any mutations made by
    /// `REQUEST`-phase [`artemis_core::Instrumentation::on_request_start`]
    /// hooks via [`artemis_core::RequestContext::extensions_mut`]).
    pub extensions: &'a OrderedMap<String, Value>,
    /// Execution-scoped collector for outgoing HTTP response headers.
    pub response_headers: &'a ResponseHeaderSink,
}

impl<'a> EntityContext<'a> {
    #[inline]
    const fn from_resolve(ctx: &ResolveContext<'a>, type_name: &'a str) -> Self {
        Self {
            schema: ctx.schema,
            type_name,
            field_node: ctx.field_node,
            field_nodes: ctx.field_nodes,
            operation: ctx.operation,
            fragments: ctx.fragments,
            data: ctx.data,
            local_context: ctx.local_context,
            variables: ctx.variables,
            extensions: ctx.extensions,
            response_headers: ctx.response_headers,
        }
    }

    /// Request-scoped `extensions` map, including any mutations made by
    /// `REQUEST`-phase [`artemis_core::Instrumentation::on_request_start`]
    /// hooks via [`artemis_core::RequestContext::extensions_mut`].
    #[inline]
    pub const fn extensions(&self) -> &'a OrderedMap<String, Value> {
        self.extensions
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

    /// Set a dynamic cache control hint for this batch's entities, mirroring
    /// Apollo Server's `info.cacheControl.setCacheHint({ maxAge, scope })`.
    ///
    /// The hint applies to every `_entities` item whose representation has
    /// this batch's `__typename` ([`type_name`](Self::type_name)) under this
    /// `_entities` response key: each `Some` component (`max_age`, `scope`)
    /// *replaces* the entity type's static `@cacheControl` (or default)
    /// component, while `None` leaves it intact. Because one batch serves all
    /// of its type's representations, repeated calls within a batch combine
    /// conservatively (`min` `max_age`, `PRIVATE` wins over `PUBLIC`) rather
    /// than last-write-wins, so one representation's stricter hint is never
    /// relaxed by another's. Entities of other types in the same request keep
    /// their own policies.
    ///
    /// A no-op when [`artemis_core::CacheControlInstrumentation`] is not
    /// installed (a single request-data lookup) and on mutations and
    /// subscriptions.
    #[inline]
    pub fn set_cache_hint(&self, hint: CacheHint) {
        let response_name = self
            .field_node
            .alias
            .as_ref()
            .unwrap_or(&self.field_node.name)
            .as_str();
        record_entity_cache_hint_for(
            self.data,
            self.response_headers,
            response_name,
            self.type_name,
            hint,
        );
    }

    /// Look up request-scoped data by type.
    pub fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.data.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from request-scoped data.
    pub fn data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.data.get_arc::<T>()
    }

    /// Look up a subtree-scoped local context value by type.
    pub fn local_opt<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.local_context.get::<T>()
    }

    /// Look up a cloned `Arc<T>` from subtree-scoped local context.
    pub fn local_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.local_context.get_arc::<T>()
    }

    /// Lazy lookahead view over the `_entities` selection set scoped to this
    /// batch's entity type (`self.type_name`).
    ///
    /// Because `_entities` returns `[_Entity]` in the schema while this batch
    /// resolves a single entity type (`self.type_name`, either an object entity
    /// or an entity interface), scoping the lookahead to `self.type_name` lets
    /// callers inspect selections applicable to this entity naturally via
    /// [`SelectionSetLookahead::contains`] and
    /// [`SelectionSetLookahead::immediate_fields`] (including inline/named
    /// fragments on `self.type_name`, implemented interfaces, or `_Entity`),
    /// while excluding fragments targeting sibling entity types.
    #[inline]
    pub const fn selection_set(&self) -> SelectionSetLookahead<'a> {
        SelectionSetLookahead::new(
            self.schema,
            self.field_nodes,
            self.type_name,
            self.fragments,
            self.variables,
        )
    }
}

/// Result of one entity batch: one [`ResolvedValue`] (value plus optional
/// per-entity local context) per representation, in order, or an error that
/// fails the whole batch.
///
/// `Ok(ResolvedValue::new(Value::Null))` means "not found": the entity is
/// `null` without an error.
pub type EntityBatchResult = Result<Vec<Result<ResolvedValue, FieldError>>, FieldError>;

/// Resolves batches of representations of one entity type (the federation
/// "reference resolver", batched).
///
/// The `_entities` resolver calls `resolve_entities` once per distinct
/// `__typename` in a request, with every representation of that type in
/// request order; batches of different types run concurrently. The returned
/// vector must have one entry per representation, in the same order.
///
/// This is shaped to be backed directly by an `artemis-dataloader` batch
/// loader (`load_many` over keys projected with
/// [`crate::FieldSet::select`]); `artemis-server` wires that up.
///
/// Returned objects should carry `__typename` for interface entities; for
/// object entities it is filled in when missing.
pub trait EntityResolver: Send + Sync {
    /// Resolve a batch of representations of `ctx.type_name`.
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult>;

    /// Whether [`Self::resolve_entity_sync`] should be attempted per
    /// representation before falling back to [`Self::resolve_entities_sync`] /
    /// [`Self::resolve_entities`].
    ///
    /// Returning `true` lets `_entities` skip allocating a batch buffer when
    /// `resolve_entity_sync` returns `Ok`. If `resolve_entity_sync` returns
    /// `Err(representation)` for any item, `_entities` safely falls back to
    /// [`Self::resolve_entities_sync`] and then [`Self::resolve_entities`] for
    /// that item and any remaining items in the batch.
    #[inline]
    fn is_sync_per_item(&self) -> bool {
        false
    }

    /// Optional zero-allocation synchronous fast path for per-representation
    /// resolvers (such as [`SyncEntityResolver`], [`SyncScopedEntityResolver`],
    /// and [`RepresentationEntityResolver`]).
    ///
    /// Returning `Ok(item)` resolves the representation directly without
    /// allocating an intermediate batch result vector or boxing a future;
    /// returning `Err(representation)` hands it back.
    #[inline]
    fn resolve_entity_sync(
        &self,
        _ctx: EntityContext<'_>,
        representation: Representation,
    ) -> Result<Result<ResolvedValue, FieldError>, Representation> {
        Err(representation)
    }

    /// Optional synchronous fast path for batch resolvers that complete
    /// without awaiting.
    ///
    /// Returning `Ok(result)` avoids boxing a ready future; returning
    /// `Err(representations)` falls back to [`Self::resolve_entities`].
    #[inline]
    fn resolve_entities_sync(
        &self,
        _ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> Result<EntityBatchResult, Vec<Representation>> {
        Err(representations)
    }

    /// Convert into a shared trait object without double-wrapping an existing
    /// [`Arc`].
    #[doc(hidden)]
    #[inline]
    fn into_shared(self) -> Arc<dyn EntityResolver>
    where
        Self: Sized + 'static,
    {
        Arc::new(self)
    }
}

macro_rules! forward_entity_resolver_arc {
    () => {
        #[inline]
        fn resolve_entities<'a>(
            &'a self,
            ctx: EntityContext<'a>,
            representations: Vec<Representation>,
        ) -> BoxFuture<'a, EntityBatchResult> {
            (**self).resolve_entities(ctx, representations)
        }

        #[inline]
        fn is_sync_per_item(&self) -> bool {
            (**self).is_sync_per_item()
        }

        #[inline]
        fn resolve_entity_sync(
            &self,
            ctx: EntityContext<'_>,
            representation: Representation,
        ) -> Result<Result<ResolvedValue, FieldError>, Representation> {
            (**self).resolve_entity_sync(ctx, representation)
        }

        #[inline]
        fn resolve_entities_sync(
            &self,
            ctx: EntityContext<'_>,
            representations: Vec<Representation>,
        ) -> Result<EntityBatchResult, Vec<Representation>> {
            (**self).resolve_entities_sync(ctx, representations)
        }

        #[inline]
        fn into_shared(self) -> Arc<dyn EntityResolver>
        where
            Self: Sized + 'static,
        {
            self
        }
    };
}

impl<T: EntityResolver> EntityResolver for Arc<T> {
    forward_entity_resolver_arc!();
}

impl EntityResolver for Arc<dyn EntityResolver> {
    forward_entity_resolver_arc!();
}

/// Adapter: a synchronous per-representation closure as an [`EntityResolver`].
pub struct SyncEntityResolver<F>(pub F);

impl<F> EntityResolver for SyncEntityResolver<F>
where
    F: Fn(EntityContext<'_>, Representation) -> Result<Value, FieldError> + Send + Sync,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let out = representations
            .into_iter()
            .map(|r| (self.0)(ctx, r).map(ResolvedValue::new))
            .collect();
        Box::pin(std::future::ready(Ok(out)))
    }

    #[inline]
    fn is_sync_per_item(&self) -> bool {
        true
    }

    #[inline]
    fn resolve_entity_sync(
        &self,
        ctx: EntityContext<'_>,
        representation: Representation,
    ) -> Result<Result<ResolvedValue, FieldError>, Representation> {
        Ok((self.0)(ctx, representation).map(ResolvedValue::new))
    }

    #[inline]
    fn resolve_entities_sync(
        &self,
        ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> Result<EntityBatchResult, Vec<Representation>> {
        let out = representations
            .into_iter()
            .map(|r| (self.0)(ctx, r).map(ResolvedValue::new))
            .collect();
        Ok(Ok(out))
    }
}

/// Adapter: a synchronous per-representation closure returning
/// [`ResolvedValue`] (with optional per-entity local context) as an
/// [`EntityResolver`].
pub struct SyncScopedEntityResolver<F>(pub F);

impl<F> EntityResolver for SyncScopedEntityResolver<F>
where
    F: Fn(EntityContext<'_>, Representation) -> Result<ResolvedValue, FieldError> + Send + Sync,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let out = representations
            .into_iter()
            .map(|r| (self.0)(ctx, r))
            .collect();
        Box::pin(std::future::ready(Ok(out)))
    }

    #[inline]
    fn is_sync_per_item(&self) -> bool {
        true
    }

    #[inline]
    fn resolve_entity_sync(
        &self,
        ctx: EntityContext<'_>,
        representation: Representation,
    ) -> Result<Result<ResolvedValue, FieldError>, Representation> {
        Ok((self.0)(ctx, representation))
    }

    #[inline]
    fn resolve_entities_sync(
        &self,
        ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> Result<EntityBatchResult, Vec<Representation>> {
        let out = representations
            .into_iter()
            .map(|r| (self.0)(ctx, r))
            .collect();
        Ok(Ok(out))
    }
}

/// Adapter: an async batch closure as an [`EntityResolver`].
pub struct AsyncBatchEntityResolver<F>(pub F);

impl<F, Fut> EntityResolver for AsyncBatchEntityResolver<F>
where
    F: Fn(EntityContext<'_>, Vec<Representation>) -> Fut + Send + Sync,
    Fut: Future<Output = EntityBatchResult> + Send + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        Box::pin((self.0)(ctx, representations))
    }
}

/// Resolves every representation to itself. Useful for entities whose
/// fields all come from the representation or from field resolvers on the
/// entity type (which receive the representation as their parent).
#[derive(Debug, Clone, Copy, Default)]
pub struct RepresentationEntityResolver;

impl EntityResolver for RepresentationEntityResolver {
    fn resolve_entities<'a>(
        &'a self,
        _ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let out = representations
            .into_iter()
            .map(|r| Ok(ResolvedValue::new(r.into_value())))
            .collect();
        Box::pin(std::future::ready(Ok(out)))
    }

    #[inline]
    fn is_sync_per_item(&self) -> bool {
        true
    }

    #[inline]
    fn resolve_entity_sync(
        &self,
        _ctx: EntityContext<'_>,
        representation: Representation,
    ) -> Result<Result<ResolvedValue, FieldError>, Representation> {
        Ok(Ok(ResolvedValue::new(representation.into_value())))
    }

    #[inline]
    fn resolve_entities_sync(
        &self,
        _ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> Result<EntityBatchResult, Vec<Representation>> {
        let out = representations
            .into_iter()
            .map(|r| Ok(ResolvedValue::new(r.into_value())))
            .collect();
        Ok(Ok(out))
    }
}

/// Map from entity type name to its [`EntityResolver`], with an optional
/// fallback default resolver for entity types without an explicit entry.
#[derive(Default, Clone)]
pub struct EntityResolverRegistry {
    resolvers: OrderedMap<String, Arc<dyn EntityResolver>>,
    default_resolver: Option<Arc<dyn EntityResolver>>,
}

impl std::fmt::Debug for EntityResolverRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EntityResolverRegistry")
            .field("types", &self.resolvers.keys().collect::<Vec<_>>())
            .field("has_default", &self.default_resolver.is_some())
            .finish()
    }
}

impl EntityResolverRegistry {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register `resolver` (owned, `Arc<R>`, or `Arc<dyn EntityResolver>`) for
    /// entity type `type_name` (replacing any previous one).
    pub fn register_impl(
        &mut self,
        type_name: impl Into<String>,
        resolver: impl EntityResolver + 'static,
    ) -> &mut Self {
        self.resolvers
            .insert(type_name.into(), resolver.into_shared());
        self
    }

    /// Register one shared `resolver` (owned, `Arc<R>`, or
    /// `Arc<dyn EntityResolver>`) for every entity type in `types` (replacing
    /// any previous registration for those types).
    pub fn register_for_types<I, S>(
        &mut self,
        types: I,
        resolver: impl EntityResolver + 'static,
    ) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let shared = resolver.into_shared();
        for type_name in types {
            self.resolvers.insert(type_name.into(), Arc::clone(&shared));
        }
        self
    }

    /// Set a fallback default [`EntityResolver`] used for any resolvable entity
    /// type without an explicit per-type registration.
    ///
    /// Explicit registrations always take precedence over the default resolver.
    pub fn set_default(&mut self, resolver: impl EntityResolver + 'static) -> &mut Self {
        self.default_resolver = Some(resolver.into_shared());
        self
    }

    /// Return the configured fallback default [`EntityResolver`], if any.
    pub fn default_resolver(&self) -> Option<&Arc<dyn EntityResolver>> {
        self.default_resolver.as_ref()
    }

    /// Register a synchronous per-representation closure.
    pub fn register_sync<F>(&mut self, type_name: impl Into<String>, f: F) -> &mut Self
    where
        F: Fn(EntityContext<'_>, Representation) -> Result<Value, FieldError>
            + Send
            + Sync
            + 'static,
    {
        self.register_impl(type_name, SyncEntityResolver(f))
    }

    /// Register an async batch closure.
    pub fn register_async_batch<F, Fut>(&mut self, type_name: impl Into<String>, f: F) -> &mut Self
    where
        F: Fn(EntityContext<'_>, Vec<Representation>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = EntityBatchResult> + Send + 'static,
    {
        self.register_impl(type_name, AsyncBatchEntityResolver(f))
    }

    /// The resolver for `type_name`, checking explicit per-type registrations
    /// first and falling back to [`Self::default_resolver`].
    pub fn get(&self, type_name: &str) -> Option<&Arc<dyn EntityResolver>> {
        self.resolvers
            .get(type_name)
            .or(self.default_resolver.as_ref())
    }

    /// Explicitly registered per-type names (does not include the fallback
    /// default resolver).
    pub fn type_names(&self) -> impl Iterator<Item = &str> {
        self.resolvers.keys().map(String::as_str)
    }

    /// Number of explicitly registered per-type resolvers.
    pub fn len(&self) -> usize {
        self.resolvers.len()
    }

    /// `true` if no per-type resolvers and no default resolver are registered.
    pub fn is_empty(&self) -> bool {
        self.resolvers.is_empty() && self.default_resolver.is_none()
    }
}

/// [`ScalarCoercer`] for `_Any`: accepts objects with a string `__typename`
/// and passes them through unchanged.
#[derive(Debug, Clone, Copy, Default)]
pub struct AnyCoercer;

impl ScalarCoercer for AnyCoercer {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        Ok(value.clone())
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        coerce_any(value).map(|()| value.clone())
    }

    fn parse_literal(&self, literal: &artemis_parser::Value) -> Result<Value, FieldError> {
        let Some(val) = Value::from_const_ast(literal) else {
            return Err(FieldError::new("expected constant scalar literal"));
        };
        coerce_any(&val)?;
        Ok(val)
    }
}

/// Check that `value` is a valid `_Any` representation.
pub fn coerce_any(value: &Value) -> Result<(), FieldError> {
    let Value::Object(map) = value else {
        return Err(FieldError::new(
            "_Any must be an object with a string \"__typename\"",
        ));
    };
    match get_typename(map) {
        Some(Value::String(_) | Value::SharedStr(_)) => Ok(()),
        Some(_) => Err(FieldError::new("_Any \"__typename\" must be a string")),
        None => Err(FieldError::new(
            "_Any representation is missing \"__typename\"",
        )),
    }
}

/// The `Query._entities` field resolver.
pub(crate) struct EntitiesResolver {
    pub(crate) registry: Arc<EntityResolverRegistry>,
    pub(crate) metadata: Arc<SubgraphMetadata>,
}

/// The entity type a batch resolves: what its slots must be filled with.
#[derive(Clone, Copy)]
struct BatchEntity<'r> {
    type_name: &'r str,
    kind: EntityKind,
}

/// Slot indices belonging to one entity batch.
///
/// When every representation up to `len` routed into this single batch without
/// gaps, `Contiguous(len)` represents `0..len` without allocating a `Vec<usize>`.
enum BatchIndices {
    Contiguous(usize),
    Sparse(Vec<usize>),
}

impl BatchIndices {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Contiguous(len) => *len,
            Self::Sparse(v) => v.len(),
        }
    }

    #[inline]
    fn push(&mut self, index: usize, total_reps: usize) {
        match self {
            Self::Contiguous(len) if index == *len => {
                *len += 1;
            }
            Self::Contiguous(len) => {
                let est = (*len + (total_reps - index).div_ceil(2)).max(*len + 1);
                let mut v = Vec::with_capacity(est);
                v.extend(0..*len);
                v.push(index);
                *self = Self::Sparse(v);
            }
            Self::Sparse(v) => v.push(index),
        }
    }
}

struct Batch<'r> {
    entity: BatchEntity<'r>,
    resolver: &'r Arc<dyn EntityResolver>,
    indices: BatchIndices,
}

/// Inline storage for 0, 1, or many entity batches so single-type requests
/// avoid allocating `Vec<Batch>` and sync per-item requests avoid allocating
/// `Vec<Representation>`.
enum Batches<'r> {
    Empty,
    One(Batch<'r>),
    Many(Vec<Batch<'r>>),
}

impl<'r> Batches<'r> {
    fn push_new(
        &mut self,
        entity: BatchEntity<'r>,
        resolver: &'r Arc<dyn EntityResolver>,
        index: usize,
        total_reps: usize,
        last_pos: &mut usize,
    ) {
        let indices = if index == 0 {
            BatchIndices::Contiguous(1)
        } else {
            let est = (total_reps - index).div_ceil(4).max(1);
            let mut v = Vec::with_capacity(est);
            v.push(index);
            BatchIndices::Sparse(v)
        };
        let batch = Batch {
            entity,
            resolver,
            indices,
        };
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => {
                *last_pos = 0;
                *self = Self::One(batch);
            }
            Self::One(first) => {
                *last_pos = 1;
                let mut v = Vec::with_capacity(4);
                v.push(first);
                v.push(batch);
                *self = Self::Many(v);
            }
            Self::Many(mut v) => {
                *last_pos = v.len();
                v.push(batch);
                *self = Self::Many(v);
            }
        }
    }
}

/// Extract a batch's [`Representation`]s from `reps`, replacing each taken
/// slot with [`Value::Null`].
fn take_representations(reps: &mut [Value], indices: &BatchIndices) -> Vec<Representation> {
    match indices {
        BatchIndices::Contiguous(len) => {
            let mut out = Vec::with_capacity(*len);
            for slot in &mut reps[..*len] {
                let Value::Object(fields) = std::mem::replace(slot, Value::Null) else {
                    unreachable!("routed slot must hold Value::Object");
                };
                out.push(Representation { fields });
            }
            out
        }
        BatchIndices::Sparse(idxs) => {
            let mut out = Vec::with_capacity(idxs.len());
            for &idx in idxs {
                let Value::Object(fields) = std::mem::replace(&mut reps[idx], Value::Null) else {
                    unreachable!("routed slot must hold Value::Object");
                };
                out.push(Representation { fields });
            }
            out
        }
    }
}

/// What a batch's result means for one of its representation slots: the
/// events of the slot machine (`SlotEvent` in `spec/Entities.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SlotEvent {
    /// The resolver failed the whole batch.
    BatchFailed,
    /// The resolver returned a different number of results than it was given
    /// representations.
    WrongCount,
    /// `Ok(Value::Null)`: not found.
    Null,
    /// `Err(..)` for this representation.
    ItemError,
    /// `Ok` with something other than an object or null.
    NotAnObject,
    /// An object without `__typename`.
    NoTypename,
    /// An object whose `__typename` is a possible type of the representation's
    /// type (the type itself for an object entity, an implementation for an
    /// entity interface).
    PossibleType,
    /// An object whose `__typename` is anything else.
    ImpossibleType,
}

/// Where a representation slot ends up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SlotOutcome {
    /// The returned object, as is.
    Entity,
    /// The returned object, with `__typename` set to the entity type.
    EntityFillTypename,
    /// `null` without an error.
    NotFound,
    /// `null`, with exactly one error at the slot's index.
    Failed,
}

/// The slot transition table: every `(EntityKind, SlotEvent)` pair is decided
/// here (`SlotTable` in `spec/Entities.tla`). A slot is settled exactly once,
/// after its batch completes; slots that fail routing are `Failed` before any
/// batch starts.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn settle(kind: EntityKind, event: SlotEvent) -> SlotOutcome {
    match kind {
        EntityKind::Object => match event {
            SlotEvent::PossibleType => SlotOutcome::Entity,
            SlotEvent::NoTypename => SlotOutcome::EntityFillTypename,
            SlotEvent::Null => SlotOutcome::NotFound,
            SlotEvent::BatchFailed
            | SlotEvent::WrongCount
            | SlotEvent::ItemError
            | SlotEvent::NotAnObject
            | SlotEvent::ImpossibleType => SlotOutcome::Failed,
        },
        EntityKind::Interface => match event {
            SlotEvent::PossibleType => SlotOutcome::Entity,
            SlotEvent::Null => SlotOutcome::NotFound,
            SlotEvent::NoTypename
            | SlotEvent::BatchFailed
            | SlotEvent::WrongCount
            | SlotEvent::ItemError
            | SlotEvent::NotAnObject
            | SlotEvent::ImpossibleType => SlotOutcome::Failed,
        },
    }
}

impl BatchEntity<'_> {
    /// Classify one item of a batch result that has the right length.
    fn classify(self, schema: &Schema, item: &Result<Value, FieldError>) -> SlotEvent {
        match item {
            Err(_) => SlotEvent::ItemError,
            Ok(Value::Null) => SlotEvent::Null,
            Ok(Value::Object(map)) => match get_typename(map) {
                None => SlotEvent::NoTypename,
                Some(Value::String(t)) if self.admits(schema, t) => SlotEvent::PossibleType,
                Some(Value::SharedStr(t)) if self.admits(schema, t) => SlotEvent::PossibleType,
                Some(_) => SlotEvent::ImpossibleType,
            },
            Ok(Value::Typed(obj)) => {
                if self.admits(schema, obj.type_name()) {
                    SlotEvent::PossibleType
                } else {
                    SlotEvent::ImpossibleType
                }
            }
            Ok(_) => SlotEvent::NotAnObject,
        }
    }

    fn admits(self, schema: &Schema, type_name: &str) -> bool {
        match self.kind {
            EntityKind::Object => type_name == self.type_name,
            EntityKind::Interface => schema.is_possible_type(self.type_name, type_name),
        }
    }

    /// The error of a slot that settles as [`SlotOutcome::Failed`] on an item.
    #[cold]
    fn item_error(self, event: SlotEvent, item: Result<Value, FieldError>) -> FieldError {
        let type_name = self.type_name;
        match (event, item) {
            (_, Err(e)) => e,
            (SlotEvent::NoTypename, _) => FieldError::new(format!(
                "Entity resolver for interface \"{type_name}\" must return objects with a \"__typename\""
            )),
            (SlotEvent::ImpossibleType, Ok(Value::Object(map))) => {
                let returned = map
                    .get("__typename")
                    .map(Value::to_json_string)
                    .unwrap_or_default();
                let expected = match self.kind {
                    EntityKind::Object => format!("\"{type_name}\""),
                    EntityKind::Interface => format!("an implementation of \"{type_name}\""),
                };
                FieldError::new(format!(
                    "Entity resolver for \"{type_name}\" returned an object with __typename \
                     {returned}, but a representation of \"{type_name}\" must resolve to {expected}"
                ))
            }
            (SlotEvent::ImpossibleType, Ok(Value::Typed(obj))) => {
                let returned = Value::String(obj.type_name().to_owned()).to_json_string();
                let expected = match self.kind {
                    EntityKind::Object => format!("\"{type_name}\""),
                    EntityKind::Interface => format!("an implementation of \"{type_name}\""),
                };
                FieldError::new(format!(
                    "Entity resolver for \"{type_name}\" returned an object with __typename \
                     {returned}, but a representation of \"{type_name}\" must resolve to {expected}"
                ))
            }
            _ => FieldError::new(format!(
                "Entity resolver for \"{type_name}\" must return an object or null"
            )),
        }
    }
}

/// Explicit dispatch state for one entity batch (`BatchDispatch` in
/// `spec/Entities.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DispatchState {
    /// Batch has been grouped and not yet dispatched.
    Init,
    /// Attempting `resolve_entity_sync` per representation.
    SyncPerItem,
    /// Attempting `resolve_entities_sync` on the remaining representations.
    TryBatchSync,
    /// Awaiting the async `resolve_entities` future.
    Pending,
    /// Batch has completed synchronously or asynchronously and is ready to settle.
    Ready,
}

/// Events of the per-batch dispatch state machine (`DispatchEvent` in
/// `spec/Entities.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DispatchEvent {
    /// Start dispatching a batch whose resolver has `is_sync_per_item() == true`.
    StartSyncPerItem,
    /// Start dispatching a batch whose resolver has `is_sync_per_item() == false`.
    StartBatch,
    /// Every representation in the batch returned `Ok` from `resolve_entity_sync`.
    AllItemsSyncOk,
    /// An item returned `Err(representation)` from `resolve_entity_sync`.
    ItemSyncFallback,
    /// `resolve_entities_sync` returned `Ok(result)`.
    BatchSyncOk,
    /// `resolve_entities_sync` returned `Err(representations)`.
    BatchSyncFallback,
    /// The async `resolve_entities` future completed.
    AsyncComplete,
}

/// Pure transition function for one entity batch's dispatch lifecycle
/// (`DispatchTable` in `spec/Entities.tla`). Returns `None` for events that
/// are not enabled in `state`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn dispatch_step(
    state: DispatchState,
    event: DispatchEvent,
) -> Option<DispatchState> {
    use DispatchEvent as E;
    use DispatchState as S;
    Some(match state {
        S::Init => match event {
            E::StartSyncPerItem => S::SyncPerItem,
            E::StartBatch => S::TryBatchSync,
            E::AllItemsSyncOk
            | E::ItemSyncFallback
            | E::BatchSyncOk
            | E::BatchSyncFallback
            | E::AsyncComplete => return None,
        },
        S::SyncPerItem => match event {
            E::AllItemsSyncOk => S::Ready,
            E::ItemSyncFallback => S::TryBatchSync,
            E::StartSyncPerItem
            | E::StartBatch
            | E::BatchSyncOk
            | E::BatchSyncFallback
            | E::AsyncComplete => return None,
        },
        S::TryBatchSync => match event {
            E::BatchSyncOk => S::Ready,
            E::BatchSyncFallback => S::Pending,
            E::StartSyncPerItem
            | E::StartBatch
            | E::AllItemsSyncOk
            | E::ItemSyncFallback
            | E::AsyncComplete => return None,
        },
        S::Pending => match event {
            E::AsyncComplete => S::Ready,
            E::StartSyncPerItem
            | E::StartBatch
            | E::AllItemsSyncOk
            | E::ItemSyncFallback
            | E::BatchSyncOk
            | E::BatchSyncFallback => return None,
        },
        S::Ready => match event {
            E::StartSyncPerItem
            | E::StartBatch
            | E::AllItemsSyncOk
            | E::ItemSyncFallback
            | E::BatchSyncOk
            | E::BatchSyncFallback
            | E::AsyncComplete => return None,
        },
    })
}

/// Result of applying [`settle`] to a single item before storing it in either
/// [`AppendSlots`] or [`IndexedSlots`].
struct SettledItem {
    value: Value,
    local_context: Option<Box<LocalContextTree>>,
    error: Option<FieldError>,
}

impl BatchEntity<'_> {
    /// Classify, validate, fill `__typename` if required, and build any item
    /// error for one resolved item. Shared by [`AppendSlots`] and
    /// [`IndexedSlots`] so both modes obey the exact same [`settle`] table.
    #[inline]
    fn settle_value(self, schema: &Schema, item: Result<ResolvedValue, FieldError>) -> SettledItem {
        let (item_val, local_tree) = match item {
            Ok(ResolvedValue {
                value,
                local_updates,
            }) => (Ok(value), local_updates),
            Err(err) => (Err(err), None),
        };
        let event = self.classify(schema, &item_val);
        match (settle(self.kind, event), item_val) {
            (SlotOutcome::Entity, Ok(value)) => SettledItem {
                value,
                local_context: local_tree,
                error: None,
            },
            (SlotOutcome::EntityFillTypename, Ok(Value::Object(mut map))) => {
                map.insert(
                    "__typename".to_owned(),
                    Value::String(self.type_name.to_owned()),
                );
                SettledItem {
                    value: Value::Object(map),
                    local_context: local_tree,
                    error: None,
                }
            }
            (SlotOutcome::NotFound, _) => SettledItem {
                value: Value::Null,
                local_context: None,
                error: None,
            },
            (SlotOutcome::Failed, item) => SettledItem {
                value: Value::Null,
                local_context: None,
                error: Some(self.item_error(event, item)),
            },
            (outcome, _) => unreachable!("{event:?} cannot settle as {outcome:?}"),
        }
    }
}

/// Sequential, append-only writer for a single contiguous batch that covers
/// every representation `0..expected_len`.
///
/// The slot index is always `self.list.len()`, so it is impossible for an
/// error's `PathSegment::Index` to disagree with the pushed element's position
/// or for random-access writes to panic on an under-sized buffer. If a
/// mid-stream sync-per-item fallback occurs, [`Self::into_indexed`] pads the
/// remaining slots with `null` and transitions cleanly into [`IndexedSlots`].
struct AppendSlots<'c, 'a> {
    list: ResolvedListBuilder,
    expected_len: usize,
    ctx: &'c ResolveContext<'a>,
}

impl<'c, 'a> AppendSlots<'c, 'a> {
    fn with_len(expected_len: usize, ctx: &'c ResolveContext<'a>) -> Self {
        Self {
            list: ResolvedListBuilder::with_capacity(expected_len),
            expected_len,
            ctx,
        }
    }

    #[inline]
    fn push_item(&mut self, entity: BatchEntity<'_>, item: Result<ResolvedValue, FieldError>) {
        let idx = self.list.len();
        debug_assert!(
            idx < self.expected_len,
            "AppendSlots overflow: pushed {idx} into expected_len {}",
            self.expected_len
        );
        let settled = entity.settle_value(self.ctx.schema, item);
        self.list.push_parts(settled.value, settled.local_context);
        if let Some(err) = settled.error {
            self.ctx.report_error_at(&[PathSegment::Index(idx)], err);
        }
    }

    /// Pad any remaining slots with `Value::Null` and switch to random-access
    /// [`IndexedSlots`].
    #[cold]
    fn into_indexed(mut self) -> IndexedSlots<'c, 'a> {
        while self.list.len() < self.expected_len {
            self.list.push_parts(Value::Null, None);
        }
        IndexedSlots {
            list: self.list,
            ctx: self.ctx,
        }
    }

    fn into_resolved(self) -> ResolvedValue {
        debug_assert_eq!(self.list.len(), self.expected_len);
        self.list.into_resolved()
    }
}

/// Pre-sized random-access writer for the response list of one `_entities` call.
///
/// Every slot starts `null`; [`IndexedSlots::settle_item`] and
/// [`IndexedSlots::settle_batch`] apply the [`settle`] table, so a slot is
/// either filled with an entity, left `null` (not found), or left `null` with
/// exactly one error.
struct IndexedSlots<'c, 'a> {
    list: ResolvedListBuilder,
    ctx: &'c ResolveContext<'a>,
}

impl<'c, 'a> IndexedSlots<'c, 'a> {
    fn new(len: usize, ctx: &'c ResolveContext<'a>) -> Self {
        Self {
            list: ResolvedListBuilder::with_len(len),
            ctx,
        }
    }

    fn from_list(list: ResolvedListBuilder, ctx: &'c ResolveContext<'a>) -> Self {
        Self { list, ctx }
    }

    fn into_list(self) -> ResolvedListBuilder {
        self.list
    }

    #[inline]
    fn settle_item(
        &mut self,
        idx: usize,
        entity: BatchEntity<'_>,
        item: Result<ResolvedValue, FieldError>,
    ) {
        let settled = entity.settle_value(self.ctx.schema, item);
        self.list
            .set_parts(idx, settled.value, settled.local_context);
        if let Some(err) = settled.error {
            self.fail(idx, err);
        }
    }

    fn into_resolved(self) -> ResolvedValue {
        self.list.into_resolved()
    }

    fn fail(&self, idx: usize, error: FieldError) {
        self.ctx.report_error_at(&[PathSegment::Index(idx)], error);
    }

    fn settle_batch(
        &mut self,
        entity: BatchEntity<'_>,
        indices: BatchIndices,
        result: EntityBatchResult,
    ) {
        match result {
            Ok(values) if values.len() == indices.len() => match indices {
                BatchIndices::Contiguous(_) => {
                    for (idx, item) in values.into_iter().enumerate() {
                        self.settle_item(idx, entity, item);
                    }
                }
                BatchIndices::Sparse(idxs) => {
                    for (idx, item) in idxs.into_iter().zip(values) {
                        self.settle_item(idx, entity, item);
                    }
                }
            },
            Ok(values) => {
                let err = FieldError::new(format!(
                    "Entity resolver for \"{}\" returned {} results for {} representations",
                    entity.type_name,
                    values.len(),
                    indices.len()
                ));
                debug_assert_eq!(
                    settle(entity.kind, SlotEvent::WrongCount),
                    SlotOutcome::Failed
                );
                match indices {
                    BatchIndices::Contiguous(len) => {
                        for idx in 0..len {
                            self.fail(idx, err.clone());
                        }
                    }
                    BatchIndices::Sparse(idxs) => {
                        for idx in idxs {
                            self.fail(idx, err.clone());
                        }
                    }
                }
            }
            Err(err) => {
                debug_assert_eq!(
                    settle(entity.kind, SlotEvent::BatchFailed),
                    SlotOutcome::Failed
                );
                match indices {
                    BatchIndices::Contiguous(len) => {
                        for idx in 0..len {
                            self.fail(idx, err.clone());
                        }
                    }
                    BatchIndices::Sparse(idxs) => {
                        for idx in idxs {
                            self.fail(idx, err.clone());
                        }
                    }
                }
            }
        }
    }
}

impl FieldResolver for EntitiesResolver {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let Some(Value::List(reps)) = ctx.arg_value("representations") else {
            return ResolveFuture::Ready(Err(FieldError::new(
                "_entities requires a list of representations",
            )));
        };
        self.resolve_reps(ctx, reps.clone())
    }

    fn resolve_taking_args<'a>(
        &'a self,
        ctx: ResolveContext<'a>,
        mut arguments: OrderedMap<String, Value>,
    ) -> Result<ResolveFuture<'a>, OrderedMap<String, Value>> {
        let Some(Value::List(reps)) = arguments.shift_remove("representations") else {
            return Ok(ResolveFuture::Ready(Err(FieldError::new(
                "_entities requires a list of representations",
            ))));
        };
        Ok(self.resolve_reps(ctx, reps))
    }
}

impl EntitiesResolver {
    fn group_batches<'a>(&'a self, ctx: &ResolveContext<'a>, reps: &[Value]) -> Batches<'a> {
        let n = reps.len();
        let mut batches = Batches::Empty;
        let mut last_pos = 0usize;
        for (i, rep) in reps.iter().enumerate() {
            let Value::Object(fields) = rep else {
                ctx.report_error_at(
                    &[PathSegment::Index(i)],
                    FieldError::new("_Any must be an object with a string \"__typename\""),
                );
                continue;
            };
            let typename = match get_typename(fields) {
                Some(Value::String(s)) => s.as_str(),
                Some(Value::SharedStr(s)) => s.as_ref(),
                Some(_) => {
                    ctx.report_error_at(
                        &[PathSegment::Index(i)],
                        FieldError::new("_Any \"__typename\" must be a string"),
                    );
                    continue;
                }
                None => {
                    ctx.report_error_at(
                        &[PathSegment::Index(i)],
                        FieldError::new("_Any representation is missing \"__typename\""),
                    );
                    continue;
                }
            };
            // Fast path: if this typename already has a validated batch, append directly.
            let existing_pos = match &batches {
                Batches::One(b) if b.entity.type_name == typename => Some(0),
                Batches::Empty | Batches::One(_) => None,
                Batches::Many(v) => {
                    if v.get(last_pos)
                        .is_some_and(|b| b.entity.type_name == typename)
                    {
                        Some(last_pos)
                    } else {
                        v.iter().position(|b| b.entity.type_name == typename)
                    }
                }
            };
            if let Some(pos) = existing_pos {
                last_pos = pos;
                match &mut batches {
                    Batches::One(b) => b.indices.push(i, n),
                    Batches::Many(v) => v[pos].indices.push(i, n),
                    Batches::Empty => unreachable!(),
                }
                continue;
            }

            match self.route_typename(typename) {
                Ok((entity, resolver)) => {
                    batches.push_new(entity, resolver, i, n, &mut last_pos);
                }
                // Routing failure: the slot is Failed before any batch starts.
                Err(err) => ctx.report_error_at(&[PathSegment::Index(i)], err),
            }
        }
        batches
    }

    fn resolve_reps<'a>(
        &'a self,
        ctx: ResolveContext<'a>,
        mut reps: Vec<Value>,
    ) -> ResolveFuture<'a> {
        let batches = self.group_batches(&ctx, &reps);
        match batches {
            Batches::Empty => {
                reps.fill(Value::Null);
                ResolveFuture::ready_value(Ok(Value::List(reps)))
            }
            Batches::One(batch) => Self::resolve_one_batch(ctx, reps, batch),
            Batches::Many(batches) => Self::resolve_many_batches(ctx, reps, batches),
        }
    }

    fn resolve_one_batch<'a>(
        ctx: ResolveContext<'a>,
        mut reps: Vec<Value>,
        batch: Batch<'a>,
    ) -> ResolveFuture<'a> {
        let n = reps.len();
        let ectx = EntityContext::from_resolve(&ctx, batch.entity.type_name);
        if batch.resolver.is_sync_per_item() {
            return Self::resolve_one_sync_per_item(ctx, reps, batch, ectx);
        }
        debug_assert_eq!(
            dispatch_step(DispatchState::Init, DispatchEvent::StartBatch),
            Some(DispatchState::TryBatchSync)
        );
        let representations = take_representations(&mut reps, &batch.indices);
        drop(reps);
        Self::finish_one_batch_sync_or_async(
            ctx,
            ResolvedListBuilder::with_len(n),
            batch.entity,
            batch.resolver,
            ectx,
            batch.indices,
            representations,
        )
    }

    fn resolve_one_sync_append<'a>(
        ctx: ResolveContext<'a>,
        reps: Vec<Value>,
        entity: BatchEntity<'a>,
        resolver: &'a Arc<dyn EntityResolver>,
        ectx: EntityContext<'a>,
    ) -> ResolveFuture<'a> {
        let n = reps.len();
        let mut slots = AppendSlots::with_len(n, &ctx);
        let mut iter = reps.into_iter().enumerate();
        while let Some((idx, rep_val)) = iter.next() {
            let Value::Object(fields) = rep_val else {
                unreachable!("routed slot must hold Value::Object");
            };
            match resolver.resolve_entity_sync(ectx, Representation { fields }) {
                Ok(item) => slots.push_item(entity, item),
                Err(first_rep) => {
                    let list = slots.into_indexed().into_list();
                    let (rem_indices, rem_reps) =
                        collect_remaining_contiguous(idx, n, first_rep, iter);
                    return Self::finish_one_batch_fallback(
                        ctx,
                        list,
                        entity,
                        resolver,
                        ectx,
                        rem_indices,
                        rem_reps,
                    );
                }
            }
        }
        debug_assert_eq!(
            dispatch_step(DispatchState::SyncPerItem, DispatchEvent::AllItemsSyncOk),
            Some(DispatchState::Ready)
        );
        ResolveFuture::Ready(Ok(slots.into_resolved()))
    }

    fn resolve_one_sync_per_item<'a>(
        ctx: ResolveContext<'a>,
        mut reps: Vec<Value>,
        batch: Batch<'a>,
        ectx: EntityContext<'a>,
    ) -> ResolveFuture<'a> {
        let n = reps.len();
        let entity = batch.entity;
        debug_assert_eq!(
            dispatch_step(DispatchState::Init, DispatchEvent::StartSyncPerItem),
            Some(DispatchState::SyncPerItem)
        );
        match batch.indices {
            BatchIndices::Contiguous(len) if len == n => {
                Self::resolve_one_sync_append(ctx, reps, entity, batch.resolver, ectx)
            }
            BatchIndices::Contiguous(len) => {
                let mut slots = IndexedSlots::new(n, &ctx);
                let mut iter = reps.into_iter().take(len).enumerate();
                while let Some((idx, rep_val)) = iter.next() {
                    let Value::Object(fields) = rep_val else {
                        unreachable!("routed slot must hold Value::Object");
                    };
                    match batch
                        .resolver
                        .resolve_entity_sync(ectx, Representation { fields })
                    {
                        Ok(item) => slots.settle_item(idx, entity, item),
                        Err(first_rep) => {
                            let list = slots.into_list();
                            let (rem_indices, rem_reps) =
                                collect_remaining_contiguous(idx, len, first_rep, iter);
                            return Self::finish_one_batch_fallback(
                                ctx,
                                list,
                                entity,
                                batch.resolver,
                                ectx,
                                rem_indices,
                                rem_reps,
                            );
                        }
                    }
                }
                debug_assert_eq!(
                    dispatch_step(DispatchState::SyncPerItem, DispatchEvent::AllItemsSyncOk),
                    Some(DispatchState::Ready)
                );
                ResolveFuture::Ready(Ok(slots.into_resolved()))
            }
            BatchIndices::Sparse(idxs) => {
                let mut slots = IndexedSlots::new(n, &ctx);
                let mut iter = idxs.into_iter();
                while let Some(idx) = iter.next() {
                    let Value::Object(fields) = std::mem::replace(&mut reps[idx], Value::Null)
                    else {
                        unreachable!("routed slot must hold Value::Object");
                    };
                    match batch
                        .resolver
                        .resolve_entity_sync(ectx, Representation { fields })
                    {
                        Ok(item) => slots.settle_item(idx, entity, item),
                        Err(first_rep) => {
                            let list = slots.into_list();
                            let (rem_indices, rem_reps) =
                                collect_remaining_sparse(idx, first_rep, iter, &mut reps);
                            drop(reps);
                            return Self::finish_one_batch_fallback(
                                ctx,
                                list,
                                entity,
                                batch.resolver,
                                ectx,
                                rem_indices,
                                rem_reps,
                            );
                        }
                    }
                }
                debug_assert_eq!(
                    dispatch_step(DispatchState::SyncPerItem, DispatchEvent::AllItemsSyncOk),
                    Some(DispatchState::Ready)
                );
                ResolveFuture::Ready(Ok(slots.into_resolved()))
            }
        }
    }

    #[cold]
    fn finish_one_batch_fallback<'a>(
        ctx: ResolveContext<'a>,
        list: ResolvedListBuilder,
        entity: BatchEntity<'a>,
        resolver: &'a Arc<dyn EntityResolver>,
        ectx: EntityContext<'a>,
        indices: BatchIndices,
        representations: Vec<Representation>,
    ) -> ResolveFuture<'a> {
        debug_assert_eq!(
            dispatch_step(DispatchState::SyncPerItem, DispatchEvent::ItemSyncFallback),
            Some(DispatchState::TryBatchSync)
        );
        Self::finish_one_batch_sync_or_async(
            ctx,
            list,
            entity,
            resolver,
            ectx,
            indices,
            representations,
        )
    }

    fn finish_one_batch_sync_or_async<'a>(
        ctx: ResolveContext<'a>,
        list: ResolvedListBuilder,
        entity: BatchEntity<'a>,
        resolver: &'a Arc<dyn EntityResolver>,
        ectx: EntityContext<'a>,
        indices: BatchIndices,
        representations: Vec<Representation>,
    ) -> ResolveFuture<'a> {
        match resolver.resolve_entities_sync(ectx, representations) {
            Ok(result) => {
                debug_assert_eq!(
                    dispatch_step(DispatchState::TryBatchSync, DispatchEvent::BatchSyncOk),
                    Some(DispatchState::Ready)
                );
                let mut slots = IndexedSlots::from_list(list, &ctx);
                slots.settle_batch(entity, indices, result);
                ResolveFuture::Ready(Ok(slots.into_resolved()))
            }
            Err(representations) => {
                debug_assert_eq!(
                    dispatch_step(
                        DispatchState::TryBatchSync,
                        DispatchEvent::BatchSyncFallback
                    ),
                    Some(DispatchState::Pending)
                );
                let join = JoinOne::new(resolver.resolve_entities(ectx, representations));
                ResolveFuture::pending(async move {
                    let result = join.await;
                    let mut slots = IndexedSlots::from_list(list, &ctx);
                    slots.settle_batch(entity, indices, result);
                    Ok(slots.into_resolved())
                })
            }
        }
    }

    fn resolve_many_batches<'a>(
        ctx: ResolveContext<'a>,
        reps: Vec<Value>,
        batches: Vec<Batch<'a>>,
    ) -> ResolveFuture<'a> {
        if batches.iter().all(|b| b.resolver.is_sync_per_item()) {
            return Self::resolve_many_all_sync_per_item(ctx, reps, batches);
        }
        Self::resolve_many_mixed_batches(ctx, reps, batches)
    }

    #[inline(never)]
    fn resolve_many_mixed_batches<'a>(
        ctx: ResolveContext<'a>,
        mut reps: Vec<Value>,
        batches: Vec<Batch<'a>>,
    ) -> ResolveFuture<'a> {
        let n = reps.len();
        let mut slots = IndexedSlots::new(n, &ctx);
        let mut pending = Vec::with_capacity(batches.len());
        for batch in batches {
            let ectx = EntityContext::from_resolve(&ctx, batch.entity.type_name);
            dispatch_batch_into_pending(&mut reps, batch, ectx, &mut slots, &mut pending);
        }
        drop(reps);
        let list = slots.into_list();
        if pending.is_empty() {
            return ResolveFuture::Ready(Ok(list.into_resolved()));
        }
        Self::finish_many_batches(ctx, list, pending)
    }

    fn resolve_many_all_sync_per_item<'a>(
        ctx: ResolveContext<'a>,
        mut reps: Vec<Value>,
        batches: Vec<Batch<'a>>,
    ) -> ResolveFuture<'a> {
        let mut slots = IndexedSlots::new(reps.len(), &ctx);
        let mut batch_iter = batches.into_iter();
        while let Some(batch) = batch_iter.next() {
            debug_assert_eq!(
                dispatch_step(DispatchState::Init, DispatchEvent::StartSyncPerItem),
                Some(DispatchState::SyncPerItem)
            );
            let ectx = EntityContext::from_resolve(&ctx, batch.entity.type_name);
            let entity = batch.entity;
            match batch.indices {
                BatchIndices::Contiguous(len) => {
                    for idx in 0..len {
                        let Value::Object(fields) = std::mem::replace(&mut reps[idx], Value::Null)
                        else {
                            unreachable!("routed slot must hold Value::Object");
                        };
                        match batch
                            .resolver
                            .resolve_entity_sync(ectx, Representation { fields })
                        {
                            Ok(item) => slots.settle_item(idx, entity, item),
                            Err(first_rep) => {
                                let list = slots.into_list();
                                let (rem_indices, rem_reps) = collect_remaining_contiguous_slice(
                                    idx, len, first_rep, &mut reps,
                                );
                                return Self::finish_many_batches_after_fallback(
                                    ctx,
                                    list,
                                    &mut reps,
                                    entity,
                                    batch.resolver,
                                    ectx,
                                    rem_indices,
                                    rem_reps,
                                    batch_iter,
                                );
                            }
                        }
                    }
                }
                BatchIndices::Sparse(idxs) => {
                    let mut iter = idxs.into_iter();
                    while let Some(idx) = iter.next() {
                        let Value::Object(fields) = std::mem::replace(&mut reps[idx], Value::Null)
                        else {
                            unreachable!("routed slot must hold Value::Object");
                        };
                        match batch
                            .resolver
                            .resolve_entity_sync(ectx, Representation { fields })
                        {
                            Ok(item) => slots.settle_item(idx, entity, item),
                            Err(first_rep) => {
                                let list = slots.into_list();
                                let (rem_indices, rem_reps) =
                                    collect_remaining_sparse(idx, first_rep, iter, &mut reps);
                                return Self::finish_many_batches_after_fallback(
                                    ctx,
                                    list,
                                    &mut reps,
                                    entity,
                                    batch.resolver,
                                    ectx,
                                    rem_indices,
                                    rem_reps,
                                    batch_iter,
                                );
                            }
                        }
                    }
                }
            }
            debug_assert_eq!(
                dispatch_step(DispatchState::SyncPerItem, DispatchEvent::AllItemsSyncOk),
                Some(DispatchState::Ready)
            );
        }
        ResolveFuture::Ready(Ok(slots.into_resolved()))
    }

    #[cold]
    #[allow(clippy::too_many_arguments)]
    fn finish_many_batches_after_fallback<'a>(
        ctx: ResolveContext<'a>,
        list: ResolvedListBuilder,
        reps: &mut [Value],
        entity: BatchEntity<'a>,
        resolver: &'a Arc<dyn EntityResolver>,
        ectx: EntityContext<'a>,
        rem_indices: BatchIndices,
        rem_reps: Vec<Representation>,
        remaining_batches: std::vec::IntoIter<Batch<'a>>,
    ) -> ResolveFuture<'a> {
        let mut slots = IndexedSlots::from_list(list, &ctx);
        let mut pending = Vec::with_capacity(remaining_batches.len() + 1);
        debug_assert_eq!(
            dispatch_step(DispatchState::SyncPerItem, DispatchEvent::ItemSyncFallback),
            Some(DispatchState::TryBatchSync)
        );
        pending.push(dispatch_try_batch_sync(
            entity,
            resolver,
            ectx,
            rem_indices,
            rem_reps,
        ));
        for batch in remaining_batches {
            let batch_ectx = EntityContext::from_resolve(&ctx, batch.entity.type_name);
            dispatch_batch_into_pending(reps, batch, batch_ectx, &mut slots, &mut pending);
        }
        let list = slots.into_list();
        Self::finish_many_batches(ctx, list, pending)
    }

    fn finish_many_batches<'a>(
        ctx: ResolveContext<'a>,
        list: ResolvedListBuilder,
        pending: Vec<PendingBatch<'a>>,
    ) -> ResolveFuture<'a> {
        match JoinBatches::start(pending) {
            JoinStart::AllReady(ready) => {
                let mut slots = IndexedSlots::from_list(list, &ctx);
                for batch in ready {
                    settle_finished_batch(&mut slots, batch);
                }
                ResolveFuture::Ready(Ok(slots.into_resolved()))
            }
            JoinStart::Pending(join) => ResolveFuture::pending(async move {
                let finished = join.await;
                let mut slots = IndexedSlots::from_list(list, &ctx);
                for batch in finished {
                    settle_finished_batch(&mut slots, batch);
                }
                Ok(slots.into_resolved())
            }),
        }
    }

    fn route_typename(
        &self,
        typename: &str,
    ) -> Result<(BatchEntity<'_>, &Arc<dyn EntityResolver>), FieldError> {
        let Some(entity) = self.metadata.entities.get(typename) else {
            return Err(FieldError::new(format!(
                "Type \"{typename}\" is not an entity type in this subgraph"
            ))
            .with_extension("code", Value::from("UNKNOWN_ENTITY_TYPE")));
        };
        if !entity.is_resolvable() {
            return Err(FieldError::new(format!(
                "Entity \"{typename}\" is not resolvable by this subgraph (all its keys are resolvable: false)"
            ))
            .with_extension("code", Value::from("ENTITY_NOT_RESOLVABLE")));
        }
        let Some(resolver) = self.registry.get(typename) else {
            return Err(FieldError::new(format!(
                "No entity resolver is registered for type \"{typename}\""
            ))
            .with_extension("code", Value::from("MISSING_ENTITY_RESOLVER")));
        };
        Ok((
            BatchEntity {
                type_name: entity.name.as_str(),
                kind: entity.kind,
            },
            resolver,
        ))
    }
}

/// Collect the failed-over representation and the remaining contiguous items
/// from an owned iterator `(first_idx..len)`.
#[cold]
fn collect_remaining_contiguous(
    first_idx: usize,
    len: usize,
    first_rep: Representation,
    rest: impl Iterator<Item = (usize, Value)>,
) -> (BatchIndices, Vec<Representation>) {
    let mut rem_reps = Vec::with_capacity(len - first_idx);
    rem_reps.push(first_rep);
    for (_, rep_val) in rest {
        let Value::Object(fields) = rep_val else {
            unreachable!("routed slot must hold Value::Object");
        };
        rem_reps.push(Representation { fields });
    }
    let rem_indices = if first_idx == 0 {
        BatchIndices::Contiguous(len)
    } else {
        BatchIndices::Sparse((first_idx..len).collect())
    };
    (rem_indices, rem_reps)
}

/// Collect the failed-over representation and remaining `first_idx + 1..len`
/// items from a mutable `reps` slice.
#[cold]
fn collect_remaining_contiguous_slice(
    first_idx: usize,
    len: usize,
    first_rep: Representation,
    reps: &mut [Value],
) -> (BatchIndices, Vec<Representation>) {
    let mut rem_reps = Vec::with_capacity(len - first_idx);
    rem_reps.push(first_rep);
    for slot in &mut reps[(first_idx + 1)..len] {
        let Value::Object(fields) = std::mem::replace(slot, Value::Null) else {
            unreachable!("routed slot must hold Value::Object");
        };
        rem_reps.push(Representation { fields });
    }
    let rem_indices = if first_idx == 0 {
        BatchIndices::Contiguous(len)
    } else {
        BatchIndices::Sparse((first_idx..len).collect())
    };
    (rem_indices, rem_reps)
}

/// Collect the failed-over representation and remaining sparse indices from
/// `reps`.
#[cold]
fn collect_remaining_sparse(
    first_idx: usize,
    first_rep: Representation,
    rest: impl Iterator<Item = usize>,
    reps: &mut [Value],
) -> (BatchIndices, Vec<Representation>) {
    let (lo, _) = rest.size_hint();
    let mut rem_idxs = Vec::with_capacity(lo + 1);
    let mut rem_reps = Vec::with_capacity(lo + 1);
    rem_idxs.push(first_idx);
    rem_reps.push(first_rep);
    for idx in rest {
        let Value::Object(fields) = std::mem::replace(&mut reps[idx], Value::Null) else {
            unreachable!("routed slot must hold Value::Object");
        };
        rem_idxs.push(idx);
        rem_reps.push(Representation { fields });
    }
    (BatchIndices::Sparse(rem_idxs), rem_reps)
}

/// Execute the `TryBatchSync` -> (`Ready` | `Pending`) transition for one batch.
fn dispatch_try_batch_sync<'a>(
    entity: BatchEntity<'a>,
    resolver: &'a Arc<dyn EntityResolver>,
    ectx: EntityContext<'a>,
    indices: BatchIndices,
    representations: Vec<Representation>,
) -> PendingBatch<'a> {
    let slot = match resolver.resolve_entities_sync(ectx, representations) {
        Ok(result) => {
            debug_assert_eq!(
                dispatch_step(DispatchState::TryBatchSync, DispatchEvent::BatchSyncOk),
                Some(DispatchState::Ready)
            );
            JoinSlot::Ready(result)
        }
        Err(representations) => {
            debug_assert_eq!(
                dispatch_step(
                    DispatchState::TryBatchSync,
                    DispatchEvent::BatchSyncFallback
                ),
                Some(DispatchState::Pending)
            );
            JoinSlot::Pending(resolver.resolve_entities(ectx, representations))
        }
    };
    PendingBatch {
        entity,
        indices,
        slot,
    }
}

/// Settle one finished [`PendingBatch`] into `slots`.
#[inline]
fn settle_finished_batch(slots: &mut IndexedSlots<'_, '_>, batch: PendingBatch<'_>) {
    match batch.slot {
        JoinSlot::Ready(result) => slots.settle_batch(batch.entity, batch.indices, result),
        JoinSlot::DeferredErrors(errors) => {
            for (idx, err) in errors {
                slots.fail(idx, err);
            }
        }
        JoinSlot::Pending(_) => {
            unreachable!("JoinBatches completes only when every slot is Ready");
        }
    }
}

/// Dispatch one batch in a multi-batch request following [`dispatch_step`]:
/// `is_sync_per_item` resolvers always attempt `resolve_entity_sync` first
/// (even in mixed sync+async requests), settling values directly into `slots`
/// without allocating an intermediate result `Vec`, deferring any item errors
/// until all batches finish so batch error order and mid-await cancellation
/// semantics stay identical, and falling back cleanly to
/// `resolve_entities_sync` -> `resolve_entities` if any item returns `Err`.
fn dispatch_batch_into_pending<'a>(
    reps: &mut [Value],
    batch: Batch<'a>,
    ectx: EntityContext<'a>,
    slots: &mut IndexedSlots<'_, 'a>,
    out: &mut Vec<PendingBatch<'a>>,
) {
    if !batch.resolver.is_sync_per_item() {
        debug_assert_eq!(
            dispatch_step(DispatchState::Init, DispatchEvent::StartBatch),
            Some(DispatchState::TryBatchSync)
        );
        let representations = take_representations(reps, &batch.indices);
        out.push(dispatch_try_batch_sync(
            batch.entity,
            batch.resolver,
            ectx,
            batch.indices,
            representations,
        ));
        return;
    }

    debug_assert_eq!(
        dispatch_step(DispatchState::Init, DispatchEvent::StartSyncPerItem),
        Some(DispatchState::SyncPerItem)
    );
    match batch.indices {
        BatchIndices::Contiguous(len) => {
            dispatch_sync_per_item_contiguous(
                reps,
                batch.entity,
                batch.resolver,
                ectx,
                len,
                slots,
                out,
            );
        }
        BatchIndices::Sparse(idxs) => {
            dispatch_sync_per_item_sparse(
                reps,
                batch.entity,
                batch.resolver,
                ectx,
                idxs,
                slots,
                out,
            );
        }
    }
}

#[inline]
fn settle_sync_item_in_mixed(
    slots: &mut IndexedSlots<'_, '_>,
    idx: usize,
    entity: BatchEntity<'_>,
    item: Result<ResolvedValue, FieldError>,
    deferred_errors: &mut Vec<(usize, FieldError)>,
) {
    let settled = entity.settle_value(slots.ctx.schema, item);
    slots
        .list
        .set_parts(idx, settled.value, settled.local_context);
    if let Some(err) = settled.error {
        deferred_errors.push((idx, err));
    }
}

fn dispatch_sync_per_item_contiguous<'a>(
    reps: &mut [Value],
    entity: BatchEntity<'a>,
    resolver: &'a Arc<dyn EntityResolver>,
    ectx: EntityContext<'a>,
    len: usize,
    slots: &mut IndexedSlots<'_, 'a>,
    out: &mut Vec<PendingBatch<'a>>,
) {
    let mut deferred_errors = Vec::new();
    for idx in 0..len {
        let Value::Object(fields) = std::mem::replace(&mut reps[idx], Value::Null) else {
            unreachable!("routed slot must hold Value::Object");
        };
        match resolver.resolve_entity_sync(ectx, Representation { fields }) {
            Ok(item) => {
                settle_sync_item_in_mixed(slots, idx, entity, item, &mut deferred_errors);
            }
            Err(first_rep) => {
                debug_assert_eq!(
                    dispatch_step(DispatchState::SyncPerItem, DispatchEvent::ItemSyncFallback),
                    Some(DispatchState::TryBatchSync)
                );
                if !deferred_errors.is_empty() {
                    out.push(PendingBatch {
                        entity,
                        indices: BatchIndices::Contiguous(0),
                        slot: JoinSlot::DeferredErrors(deferred_errors),
                    });
                }
                let (rem_indices, rem_reps) =
                    collect_remaining_contiguous_slice(idx, len, first_rep, reps);
                out.push(dispatch_try_batch_sync(
                    entity,
                    resolver,
                    ectx,
                    rem_indices,
                    rem_reps,
                ));
                return;
            }
        }
    }
    debug_assert_eq!(
        dispatch_step(DispatchState::SyncPerItem, DispatchEvent::AllItemsSyncOk),
        Some(DispatchState::Ready)
    );
    if !deferred_errors.is_empty() {
        out.push(PendingBatch {
            entity,
            indices: BatchIndices::Contiguous(0),
            slot: JoinSlot::DeferredErrors(deferred_errors),
        });
    }
}

fn dispatch_sync_per_item_sparse<'a>(
    reps: &mut [Value],
    entity: BatchEntity<'a>,
    resolver: &'a Arc<dyn EntityResolver>,
    ectx: EntityContext<'a>,
    idxs: Vec<usize>,
    slots: &mut IndexedSlots<'_, 'a>,
    out: &mut Vec<PendingBatch<'a>>,
) {
    let mut deferred_errors = Vec::new();
    let mut iter = idxs.into_iter();
    while let Some(idx) = iter.next() {
        let Value::Object(fields) = std::mem::replace(&mut reps[idx], Value::Null) else {
            unreachable!("routed slot must hold Value::Object");
        };
        match resolver.resolve_entity_sync(ectx, Representation { fields }) {
            Ok(item) => {
                settle_sync_item_in_mixed(slots, idx, entity, item, &mut deferred_errors);
            }
            Err(first_rep) => {
                debug_assert_eq!(
                    dispatch_step(DispatchState::SyncPerItem, DispatchEvent::ItemSyncFallback),
                    Some(DispatchState::TryBatchSync)
                );
                if !deferred_errors.is_empty() {
                    out.push(PendingBatch {
                        entity,
                        indices: BatchIndices::Contiguous(0),
                        slot: JoinSlot::DeferredErrors(deferred_errors),
                    });
                }
                let (rem_indices, rem_reps) = collect_remaining_sparse(idx, first_rep, iter, reps);
                out.push(dispatch_try_batch_sync(
                    entity,
                    resolver,
                    ectx,
                    rem_indices,
                    rem_reps,
                ));
                return;
            }
        }
    }
    debug_assert_eq!(
        dispatch_step(DispatchState::SyncPerItem, DispatchEvent::AllItemsSyncOk),
        Some(DispatchState::Ready)
    );
    if !deferred_errors.is_empty() {
        out.push(PendingBatch {
            entity,
            indices: BatchIndices::Contiguous(0),
            slot: JoinSlot::DeferredErrors(deferred_errors),
        });
    }
}

/// Explicit single-batch join (`Polling` -> `Done`), avoiding `Vec<JoinSlot>`
/// and `Vec<T>` allocations when a request routes to one entity type.
struct JoinOne<'a, T> {
    state: JoinOneState<'a, T>,
}

enum JoinOneState<'a, T> {
    Polling(BoxFuture<'a, T>),
    Done,
}

impl<'a, T> JoinOne<'a, T> {
    fn new(fut: BoxFuture<'a, T>) -> Self {
        Self {
            state: JoinOneState::Polling(fut),
        }
    }
}

impl<T> Unpin for JoinOne<'_, T> {}

impl<T> Future for JoinOne<'_, T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let JoinOneState::Polling(fut) = &mut self.state else {
            panic!("JoinOne polled after completion");
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(v) => {
                debug_assert_eq!(
                    dispatch_step(DispatchState::Pending, DispatchEvent::AsyncComplete),
                    Some(DispatchState::Ready)
                );
                self.state = JoinOneState::Done;
                Poll::Ready(v)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

struct PendingBatch<'a> {
    entity: BatchEntity<'a>,
    indices: BatchIndices,
    slot: JoinSlot<'a, EntityBatchResult>,
}

/// Runtime-agnostic join over batched entity futures, preserving input order
/// and keeping metadata inline so async multi-type requests allocate one
/// vector instead of four.
///
/// Each child is one [`JoinSlot`]; the join itself is `Polling` until every
/// slot is `Ready`, then `Done` (polling it again is a contract violation).
struct JoinBatches<'a> {
    state: JoinState<'a>,
}

enum JoinState<'a> {
    Polling {
        slots: Vec<PendingBatch<'a>>,
        /// Number of `Pending` slots.
        remaining: usize,
    },
    Done,
}

enum JoinSlot<'a, T> {
    Pending(BoxFuture<'a, T>),
    Ready(T),
    DeferredErrors(Vec<(usize, FieldError)>),
}

/// Outcome of [`JoinBatches::start`]: either every batch is already `Ready`
/// (avoiding a boxed future) or at least one batch is `Pending`.
enum JoinStart<'a> {
    AllReady(Vec<PendingBatch<'a>>),
    Pending(JoinBatches<'a>),
}

impl<'a> JoinBatches<'a> {
    /// Derive `remaining` directly from the count of [`JoinSlot::Pending`]
    /// entries in `slots`, making counter divergence impossible by construction.
    fn start(slots: Vec<PendingBatch<'a>>) -> JoinStart<'a> {
        let remaining = slots
            .iter()
            .filter(|b| matches!(b.slot, JoinSlot::Pending(_)))
            .count();
        if remaining == 0 {
            JoinStart::AllReady(slots)
        } else {
            JoinStart::Pending(Self {
                state: JoinState::Polling { slots, remaining },
            })
        }
    }
}

impl Unpin for JoinBatches<'_> {}

impl<'a> Future for JoinBatches<'a> {
    type Output = Vec<PendingBatch<'a>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let JoinState::Polling { slots, remaining } = &mut self.state else {
            panic!("JoinBatches polled after completion");
        };
        for batch in slots.iter_mut() {
            if let JoinSlot::Pending(fut) = &mut batch.slot
                && let Poll::Ready(v) = fut.as_mut().poll(cx)
            {
                debug_assert_eq!(
                    dispatch_step(DispatchState::Pending, DispatchEvent::AsyncComplete),
                    Some(DispatchState::Ready)
                );
                batch.slot = JoinSlot::Ready(v);
                *remaining -= 1;
            }
        }
        if *remaining > 0 {
            return Poll::Pending;
        }
        let JoinState::Polling { slots, .. } = std::mem::replace(&mut self.state, JoinState::Done)
        else {
            unreachable!("checked above");
        };
        Poll::Ready(slots)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use artemis_core::{
        ExecutionRequest, LocalContextTree, LocalContextUpdate, SchemaBuilder, execute,
    };

    fn noop_tree() -> LocalContextTree {
        LocalContextTree::Scoped {
            update: LocalContextUpdate::ExtendMany(OrderedMap::new()),
            items: None,
        }
    }

    fn with_test_ctx(f: impl Fn(&ResolveContext<'_>) + Send + Sync + 'static) {
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: Boolean } type A { id: ID! }")
            .sync_resolver("Query", "ok", move |ctx| {
                f(&ctx);
                Ok(Value::Boolean(true))
            })
            .build()
            .expect("schema");
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let resp = rt.block_on(execute(&schema, ExecutionRequest::new("{ ok }")));
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    }

    #[test]
    fn slots_settle_item_noop_tree_does_not_allocate_locals() {
        with_test_ctx(|ctx| {
            let entity = BatchEntity {
                type_name: "A",
                kind: EntityKind::Object,
            };
            let mut slots = IndexedSlots::new(2, ctx);
            slots.settle_item(
                1,
                entity,
                Ok(ResolvedValue::with_local_updates(
                    Value::object([("id", Value::from("1"))]),
                    Some(Box::new(noop_tree())),
                )),
            );
            assert!(
                !slots.list.has_locals(),
                "no-op tree must not allocate locals"
            );
        });
    }

    #[test]
    fn slots_settle_item_overwrite_clears_stale_local_context() {
        with_test_ctx(|ctx| {
            let entity = BatchEntity {
                type_name: "A",
                kind: EntityKind::Object,
            };
            // Overwrite with plain entity clears local context.
            let mut slots = IndexedSlots::new(2, ctx);
            slots.settle_item(
                0,
                entity,
                Ok(ResolvedValue::new(Value::object([("id", Value::from("0"))])).with_local(42u32)),
            );
            slots.settle_item(
                0,
                entity,
                Ok(ResolvedValue::new(Value::object([(
                    "id",
                    Value::from("0-plain"),
                )]))),
            );
            assert!(!slots.list.has_locals());
            let resolved = slots.into_resolved();
            assert!(
                resolved.local_updates.is_none(),
                "overwriting the only scoped slot with a plain value must clear its local context"
            );

            // Overwrite with NotFound (Null) clears both value and local context.
            let mut slots = IndexedSlots::new(2, ctx);
            slots.settle_item(
                1,
                entity,
                Ok(ResolvedValue::new(Value::object([("id", Value::from("1"))])).with_local(99u32)),
            );
            slots.settle_item(1, entity, Ok(ResolvedValue::new(Value::Null)));
            assert!(!slots.list.has_locals());
            let resolved = slots.into_resolved();
            assert_eq!(resolved.value, Value::List(vec![Value::Null, Value::Null]));
            assert!(resolved.local_updates.is_none());
        });
    }

    #[test]
    fn slots_settle_item_out_of_order_preserves_alignment() {
        with_test_ctx(|ctx| {
            let entity = BatchEntity {
                type_name: "A",
                kind: EntityKind::Object,
            };
            let mut slots = IndexedSlots::new(3, ctx);
            // Settle slot 2 first (scoped), slot 0 second (plain), slot 1 third (NotFound).
            slots.settle_item(
                2,
                entity,
                Ok(ResolvedValue::new(Value::object([("id", Value::from("2"))])).with_local(22u32)),
            );
            slots.settle_item(
                0,
                entity,
                Ok(ResolvedValue::new(Value::object([(
                    "id",
                    Value::from("0"),
                )]))),
            );
            slots.settle_item(
                1,
                entity,
                Ok(ResolvedValue::new(Value::Null).with_local(11u32)),
            );
            let resolved = slots.into_resolved();
            let tree = resolved.local_updates.expect("slot 2 has local context");
            let (_, items) = tree.split_for_value(&LocalContext::new());
            let items = items.expect("list items");
            assert_eq!(items.len(), 3);
            assert!(items[0].is_none());
            assert!(items[1].is_none(), "NotFound must not attach local context");
            assert_eq!(
                items[2]
                    .as_ref()
                    .unwrap()
                    .split_for_value_ref(&LocalContext::new())
                    .0
                    .get::<u32>(),
                Some(&22)
            );
        });
    }

    #[test]
    fn register_unwraps_arc_without_double_wrapping() {
        let mut reg = EntityResolverRegistry::new();
        let concrete = Arc::new(RepresentationEntityResolver);
        let dyn_arc: Arc<dyn EntityResolver> = Arc::new(RepresentationEntityResolver);
        let concrete_ptr = Arc::as_ptr(&concrete).cast::<()>();
        let dyn_ptr = Arc::as_ptr(&dyn_arc).cast::<()>();

        reg.register_impl("Owned", RepresentationEntityResolver)
            .register_impl("Concrete", Arc::clone(&concrete))
            .register_impl("Dyn", Arc::clone(&dyn_arc));

        assert_eq!(
            Arc::as_ptr(reg.get("Concrete").unwrap()).cast::<()>(),
            concrete_ptr
        );
        assert_eq!(Arc::as_ptr(reg.get("Dyn").unwrap()).cast::<()>(), dyn_ptr);
        assert_eq!(Arc::strong_count(&concrete), 2);
        assert_eq!(Arc::strong_count(&dyn_arc), 2);
    }

    #[test]
    fn append_slots_derives_index_and_transitions_to_indexed() {
        with_test_ctx(|ctx| {
            let entity = BatchEntity {
                type_name: "A",
                kind: EntityKind::Object,
            };
            let mut append = AppendSlots::with_len(3, ctx);
            append.push_item(
                entity,
                Ok(ResolvedValue::new(Value::object([("id", Value::from("0"))])).with_local(10u32)),
            );
            let mut indexed = append.into_indexed();
            indexed.settle_item(
                2,
                entity,
                Ok(ResolvedValue::new(Value::object([(
                    "id",
                    Value::from("2"),
                )]))),
            );
            let resolved = indexed.into_resolved();
            assert_eq!(
                resolved.value,
                Value::List(vec![
                    Value::object([("id", Value::from("0")), ("__typename", Value::from("A"))]),
                    Value::Null,
                    Value::object([("id", Value::from("2")), ("__typename", Value::from("A"))]),
                ])
            );
            let tree = resolved.local_updates.expect("slot 0 preserved local");
            let (_, items) = tree.split_for_value(&LocalContext::new());
            let items = items.expect("list items");
            assert_eq!(items.len(), 3);
            assert!(items[0].is_some());
            assert!(items[1].is_none());
            assert!(items[2].is_none());
        });
    }

    #[test]
    fn join_batches_start_derives_remaining_from_slots() {
        let entity = BatchEntity {
            type_name: "A",
            kind: EntityKind::Object,
        };
        let ready = || PendingBatch {
            entity,
            indices: BatchIndices::Contiguous(1),
            slot: JoinSlot::Ready(Ok(vec![Ok(ResolvedValue::new(Value::Null))])),
        };
        let pending = || PendingBatch {
            entity,
            indices: BatchIndices::Sparse(vec![1]),
            slot: JoinSlot::Pending(Box::pin(std::future::ready(Ok(vec![Ok(
                ResolvedValue::new(Value::Null),
            )])))),
        };

        // All Ready -> JoinStart::AllReady without allocating a JoinBatches future.
        assert!(matches!(
            JoinBatches::start(vec![ready(), ready()]),
            JoinStart::AllReady(v) if v.len() == 2
        ));

        // Mixed Ready + Pending -> remaining == 1.
        let JoinStart::Pending(join) = JoinBatches::start(vec![ready(), pending()]) else {
            panic!("expected JoinStart::Pending");
        };
        assert!(matches!(
            join.state,
            JoinState::Polling { remaining: 1, .. }
        ));
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let finished = rt.block_on(join);
        assert_eq!(finished.len(), 2);
        assert!(
            finished
                .iter()
                .all(|b| matches!(b.slot, JoinSlot::Ready(_)))
        );

        // All Pending -> remaining == 2.
        let JoinStart::Pending(join) = JoinBatches::start(vec![pending(), pending()]) else {
            panic!("expected JoinStart::Pending");
        };
        assert!(matches!(
            join.state,
            JoinState::Polling { remaining: 2, .. }
        ));
        let finished = rt.block_on(join);
        assert!(
            finished
                .iter()
                .all(|b| matches!(b.slot, JoinSlot::Ready(_)))
        );
    }

    #[tokio::test]
    async fn shared_str_representations_key_extraction_and_entity_resolution() {
        use crate::{FieldSet, SubgraphBuilder};

        let product_ty: Arc<str> = Arc::from("Product");
        let sku_arc: Arc<str> = Arc::from("sku-1");
        let name_arc: Arc<str> = Arc::from("Widget");
        let wrong_ty: Arc<str> = Arc::from("Other");

        // coerce_any accepts Value::SharedStr __typename and rejects Enum.
        let rep_val = Value::object([
            ("__typename", Value::SharedStr(Arc::clone(&product_ty))),
            ("sku", Value::SharedStr(Arc::clone(&sku_arc))),
        ]);
        assert!(coerce_any(&rep_val).is_ok());
        assert!(
            coerce_any(&Value::object([(
                "__typename",
                Value::Enum("Product".into()),
            )]))
            .is_err()
        );

        // Representation::new + FieldSet::select (including inline fragment) preserve SharedStr
        // and match Value::String keys via symmetric PartialEq.
        let rep = Representation::new(rep_val.clone()).expect("valid representation");
        assert_eq!(rep.type_name(), "Product");
        let key_fs = FieldSet::parse("... on Product { sku }").expect("valid fieldset");
        let extracted = rep.key(&key_fs).expect("extracted key");
        assert!(
            matches!(extracted.as_object().and_then(|m| m.get("sku")), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &sku_arc))
        );
        assert_eq!(extracted, Value::object([("sku", Value::from("sku-1"))]));

        // Full _entities execution with SharedStr representation fields and SharedStr __typename.
        let (ok_ty, ok_name, bad_ty) = (
            Arc::clone(&product_ty),
            Arc::clone(&name_arc),
            Arc::clone(&wrong_ty),
        );
        let subgraph = SubgraphBuilder::new()
            .add_sdl(
                r#"
                extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
                type Product @key(fields: "sku") { sku: ID! name: String! }
                type Other @key(fields: "id") { id: ID! }
                "#,
            )
            .sync_entity_resolver("Product", move |_ctx, rep| {
                let sku = rep.get("sku").cloned().unwrap_or(Value::Null);
                if sku.as_str() == Some("bad") {
                    return Ok(Value::object([
                        ("__typename", Value::SharedStr(Arc::clone(&bad_ty))),
                        ("sku", sku),
                    ]));
                }
                Ok(Value::object([
                    ("__typename", Value::SharedStr(Arc::clone(&ok_ty))),
                    ("sku", sku),
                    ("name", Value::SharedStr(Arc::clone(&ok_name))),
                ]))
            })
            .sync_entity_resolver("Other", |_ctx, rep| Ok(rep.into_value()))
            .build()
            .expect("valid subgraph");

        let mut vars = OrderedMap::from_iter([("reps".to_owned(), Value::List(vec![rep_val]))]);
        let q = "query($reps: [_Any!]!) { _entities(representations: $reps) { __typename ... on Product { sku name } } }";
        let ok_response =
            execute(subgraph.schema(), ExecutionRequest::new(q).variables(vars)).await;
        assert!(ok_response.errors.is_empty(), "{:?}", ok_response.errors);
        let prod = ok_response
            .data
            .as_ref()
            .unwrap()
            .as_object()
            .unwrap()
            .get("_entities")
            .unwrap()
            .as_list()
            .unwrap()[0]
            .as_object()
            .unwrap();
        assert!(
            matches!(prod.get("__typename"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &product_ty))
        );
        assert!(matches!(prod.get("sku"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &sku_arc)));
        assert!(matches!(prod.get("name"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &name_arc)));
        assert_eq!(
            ok_response.to_json_string(),
            r#"{"data":{"_entities":[{"__typename":"Product","sku":"sku-1","name":"Widget"}]}}"#
        );

        // Impossible type returned with Value::SharedStr __typename is caught and reported.
        vars = OrderedMap::from_iter([(
            "reps".to_owned(),
            Value::List(vec![Value::object([
                ("__typename", Value::SharedStr(Arc::clone(&product_ty))),
                ("sku", Value::shared_str("bad")),
            ])]),
        )]);
        let bad_resp = execute(subgraph.schema(), ExecutionRequest::new(q).variables(vars)).await;
        assert_eq!(bad_resp.errors.len(), 1);
        assert!(
            bad_resp.errors[0].message.contains("\"Other\""),
            "{:?}",
            bad_resp.errors
        );
    }
}
