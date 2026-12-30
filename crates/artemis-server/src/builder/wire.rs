//! Schema-aware programmatic wiring ([`SchemaWiringContext`]) invoked via
//! [`crate::ServerBuilder::wire_schema`] and
//! [`crate::ServerBuilder::try_wire_schema`].
//!
//! Callbacks run once during [`crate::ServerBuilder::build`] right after the
//! merged, validated [`Schema`] (and optional [`SubgraphMetadata`]) is built,
//! before missing-registration [`crate::Requirements`] /
//! [`crate::FilteredRequirements`] diagnostics are finalized and before
//! [`crate::DirectiveWiring`] wraps field resolvers.

use std::fmt::Write as _;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::{Arc, OnceLock};

use artemis_core::{
    DetachedCoreFieldResolver, DetachedCoreFieldResolverAdapter, FnTypeResolver, RequestData,
    ResolverRegistry, Schema, Stream, SyncFieldResolver, SyncFieldResolverAdapter, TypeDef,
    TypeResolver, Value, is_introspection_type,
};
#[cfg(doc)]
use artemis_core::{
    FieldError, FieldResolver, ResolveContext, SubscriptionResolver,
    incremental::ListStreamResolver,
};
use artemis_dataloader::BatchLoader;
use artemis_federation::{
    EntityResolver, EntityResolverRegistry, Representation, RepresentationEntityResolver,
    SubgraphMetadata,
};
use artemis_parser::OperationType;

use crate::context::{Ctx, EntityCtx, Shared};
use crate::diagnostics::{Diagnostic, DiagnosticCode, hint};
use crate::entity::{
    BorrowingEntityBatchAsyncFn, BorrowingEntityBatchTypedAsyncFn, EntityBatchFn,
    EntityBatchTypedFn, FieldKey, TryKeyFn, TypedKey,
};
use crate::error::Error;
use crate::handler::{
    AsyncCtxFn, AsyncEntityBatchCtxFn, AsyncEntityCtxFn, AsyncTypedEntityBatchCtxFn,
    AsyncTypedEntityCtxFn, EntityOutput, EventOutput, FieldItem, FieldOutput, IntoEntityResolver,
    IntoFieldResolver, IntoListStreamResolver, IntoSubscriptionResolver, SubscriptionOutput,
    TypedEntityOutput, build_entity_async_fn, build_entity_typed_async_fn,
    build_subscription_async_fn, build_subscription_event_async_fn, marker,
};
use crate::local::IntoResolvedValue;
use crate::representation::FromRepresentation;
use crate::sdl::FnvBuildHasher;
use crate::server::BuiltSchema;
use crate::subscription::IntoEvent;
use crate::value::FromValue;

use super::verify::{check_entity_key_against_metadata, check_entity_loader, is_federation_field};
use super::{
    EntityFactory, EntityMake, EntityRegistration, FastHashMap, FastHashSet, FieldKind,
    FieldRegistration, InstallTypeResolver, LoaderEntityFactory, Make, MultiEntityRegistration,
    PlainEntity, SubscribeRegistration, SubscribeResolverMake, Target,
};

/// Zero-allocation-on-lookup set of `(type_name, field_name)` schema
/// coordinates.
#[derive(Default)]
pub(super) struct CoordSet {
    by_type: FastHashMap<String, FastHashSet<String>>,
}

impl CoordSet {
    pub(super) fn insert(&mut self, type_name: String, field_name: String) -> bool {
        self.by_type
            .entry(type_name)
            .or_insert_with(|| FastHashSet::with_hasher(FnvBuildHasher))
            .insert(field_name)
    }

    pub(super) fn contains(&self, type_name: &str, field_name: &str) -> bool {
        self.by_type
            .get(type_name)
            .is_some_and(|fields| fields.contains(field_name))
    }
}

/// Snapshot of static registrations verified in Stage 3, built only when at
/// least one `wire_schema` / `try_wire_schema` callback is registered.
#[derive(Default)]
pub(super) struct StaticWiringState {
    pub(super) fields: CoordSet,
    pub(super) subscribes: CoordSet,
    pub(super) defaults: CoordSet,
    pub(super) type_resolvers: FastHashSet<String>,
    pub(super) has_default_type_resolver: bool,
    pub(super) entities: FastHashSet<String>,
    pub(super) has_default_entity_resolver: bool,
}

/// Schema elements satisfied by `wire_schema` / `try_wire_schema` callbacks,
/// used by `report_held` to filter out missing-registration diagnostics.
#[derive(Default)]
pub(super) struct WiredCoverage {
    pub(super) fields: CoordSet,
    pub(super) subscribes: CoordSet,
    pub(super) defaults: CoordSet,
    pub(super) ignored_fields: CoordSet,
    pub(super) entities: FastHashSet<String>,
    pub(super) ignored_entities: FastHashSet<String>,
    pub(super) has_default_entity: bool,
}

/// Context passed to [`crate::ServerBuilder::wire_schema`] and
/// [`crate::ServerBuilder::try_wire_schema`] callbacks.
///
/// Inspects the merged, validated [`Schema`] (and optional federation
/// [`SubgraphMetadata`], plus application data registered via
/// [`crate::ServerBuilder::app_data`] / [`crate::ServerBuilder::app_data_arc`])
/// and registers field, subscription, type, and entity resolvers in a single
/// build pass.
///
/// All read-only inspection methods return references tied to `'a` rather than
/// `&self`, so callers can iterate [`Self::schema`] (for example
/// `for obj in ctx.schema().object_types()`) and call registration methods on
/// `ctx` directly inside the loop without collecting intermediate buffers.
pub struct SchemaWiringContext<'a> {
    schema: &'a Schema,
    metadata: Option<&'a SubgraphMetadata>,
    shared: &'a Arc<Shared>,
    static_state: &'a StaticWiringState,
    fields: Vec<FieldRegistration>,
    subscribe_resolvers: Vec<SubscribeRegistration>,
    defaults: Vec<(Target, String)>,
    ignored_fields: Vec<(String, String)>,
    type_resolvers: Vec<(String, InstallTypeResolver)>,
    default_type_resolvers: Vec<InstallTypeResolver>,
    entities: Vec<EntityRegistration>,
    multi_entities: Vec<MultiEntityRegistration>,
    default_entities: Vec<EntityMake>,
    ignored_entities: Vec<String>,
    errors: Vec<Diagnostic>,
    // Live indexes of registrations pushed through this context so `has_*`
    // queries reflect earlier calls in the same callback and earlier
    // `wire_schema` callbacks immediately.
    live_fields: CoordSet,
    live_subscribes: CoordSet,
    live_defaults: CoordSet,
    live_type_resolvers: FastHashSet<String>,
    live_entities: FastHashSet<String>,
}

impl<'a> SchemaWiringContext<'a> {
    fn new(
        schema: &'a Schema,
        metadata: Option<&'a SubgraphMetadata>,
        shared: &'a Arc<Shared>,
        static_state: &'a StaticWiringState,
    ) -> Self {
        Self {
            schema,
            metadata,
            shared,
            static_state,
            fields: Vec::new(),
            subscribe_resolvers: Vec::new(),
            defaults: Vec::new(),
            ignored_fields: Vec::new(),
            type_resolvers: Vec::new(),
            default_type_resolvers: Vec::new(),
            entities: Vec::new(),
            multi_entities: Vec::new(),
            default_entities: Vec::new(),
            ignored_entities: Vec::new(),
            errors: Vec::new(),
            live_fields: CoordSet::default(),
            live_subscribes: CoordSet::default(),
            live_defaults: CoordSet::default(),
            live_type_resolvers: FastHashSet::with_hasher(FnvBuildHasher),
            live_entities: FastHashSet::with_hasher(FnvBuildHasher),
        }
    }

    // ------------------------------------------------------------------
    // Read-only schema & application data inspection
    // ------------------------------------------------------------------

    /// The merged, validated executable [`Schema`].
    #[inline]
    pub const fn schema(&self) -> &'a Schema {
        self.schema
    }

    /// Federation subgraph metadata (`Some` for federation subgraphs, `None`
    /// for plain GraphQL schemas).
    #[inline]
    pub const fn federation_metadata(&self) -> Option<&'a SubgraphMetadata> {
        self.metadata
    }

    /// `true` if this server is building a federation subgraph.
    #[inline]
    pub const fn is_federated(&self) -> bool {
        self.metadata.is_some()
    }

    /// Look up application data registered on [`crate::ServerBuilder`] via
    /// [`crate::ServerBuilder::app_data`] or [`crate::ServerBuilder::app_data_arc`].
    #[inline]
    pub fn app_data<T: Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.shared.app.get::<T>()
    }

    /// Look up an `Arc<T>` handle to application data registered on
    /// [`crate::ServerBuilder`] via [`crate::ServerBuilder::app_data`] or
    /// [`crate::ServerBuilder::app_data_arc`].
    #[inline]
    pub fn app_data_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.shared.app.get_arc::<T>()
    }

    /// `true` if `type_name.field_name` already has a field resolver,
    /// list-stream resolver, subscription event resolver, or
    /// [`property_field`](Self::property_field) /
    /// [`default_resolver`](Self::default_resolver) declaration (from static
    /// registrations, an earlier `wire_schema` callback, or federation's
    /// built-in `Query._service`, `Query._entities`, and `_Service.sdl` fields).
    #[inline]
    pub fn has_resolver(&self, type_name: &str, field_name: &str) -> bool {
        if self.is_federated()
            && is_federation_field(Some(self.schema.query_type_name()), type_name, field_name)
        {
            return true;
        }
        self.static_state.fields.contains(type_name, field_name)
            || self.static_state.defaults.contains(type_name, field_name)
            || self.live_fields.contains(type_name, field_name)
            || self.live_defaults.contains(type_name, field_name)
    }

    /// `true` if `type_name.field_name` already has a subscribe resolver
    /// registered statically or in an earlier/current wiring call.
    #[inline]
    pub fn has_subscribe_resolver(&self, type_name: &str, field_name: &str) -> bool {
        self.static_state.subscribes.contains(type_name, field_name)
            || self.live_subscribes.contains(type_name, field_name)
    }

    /// `true` if `abstract_type` already has a per-type [`TypeResolver`]
    /// registered statically or in an earlier/current wiring call.
    #[inline]
    pub fn has_type_resolver(&self, abstract_type: &str) -> bool {
        self.static_state.type_resolvers.contains(abstract_type)
            || self.live_type_resolvers.contains(abstract_type)
    }

    /// `true` if a fallback default [`TypeResolver`] is already registered
    /// statically or in an earlier/current wiring call.
    #[inline]
    pub fn has_default_type_resolver(&self) -> bool {
        self.static_state.has_default_type_resolver || !self.default_type_resolvers.is_empty()
    }

    /// `true` if `type_name` already has an explicit per-type
    /// [`EntityResolver`] registered statically or in an earlier/current
    /// wiring call.
    #[inline]
    pub fn has_entity_resolver(&self, type_name: &str) -> bool {
        self.static_state.entities.contains(type_name) || self.live_entities.contains(type_name)
    }

    /// `true` if a fallback default [`EntityResolver`] is already registered
    /// statically or in an earlier/current wiring call.
    #[inline]
    pub fn has_default_entity_resolver(&self) -> bool {
        self.static_state.has_default_entity_resolver || !self.default_entities.is_empty()
    }

    // ------------------------------------------------------------------
    // Error reporting
    // ------------------------------------------------------------------

    /// Record a [`DiagnosticCode::SchemaWiringFailed`] error to be included in
    /// the build's [`crate::BuildError`].
    pub fn report_error(&mut self, message: impl Into<String>) -> &mut Self {
        self.errors
            .push(Diagnostic::new(DiagnosticCode::SchemaWiringFailed, message));
        self
    }

    /// Record a [`DiagnosticCode::SchemaWiringFailed`] error at `coordinate`
    /// (for example `"User.nickname"` or `"User"`) to be included in the
    /// build's [`crate::BuildError`].
    pub fn report_error_at(
        &mut self,
        coordinate: impl Into<String>,
        message: impl Into<String>,
    ) -> &mut Self {
        self.errors
            .push(Diagnostic::new(DiagnosticCode::SchemaWiringFailed, message).at(coordinate));
        self
    }

    // ------------------------------------------------------------------
    // Field resolvers
    // ------------------------------------------------------------------

    fn resolve_target_name<'b>(&'b self, target: &'b Target) -> Option<&'b str> {
        match target {
            Target::Type(t) => Some(t.as_str()),
            Target::Root(OperationType::Query) => Some(self.schema.query_type_name()),
            Target::Root(OperationType::Mutation) => self.schema.mutation_type_name(),
            Target::Root(OperationType::Subscription) => self.schema.subscription_type_name(),
        }
    }

    fn push_built_field(
        &mut self,
        target: Target,
        field: impl Into<String>,
        built: marker::BuiltField,
    ) -> &mut Self {
        let field = field.into();
        if let Some(type_name) = self.resolve_target_name(&target) {
            self.live_fields.insert(type_name.to_owned(), field.clone());
        }
        self.fields.push(FieldRegistration {
            target,
            field,
            kind: built.kind,
            make: built.make,
        });
        self
    }

    fn push_built_subscribe_resolver(
        &mut self,
        target: Target,
        field: impl Into<String>,
        built: marker::BuiltSubscribeResolver,
    ) -> &mut Self {
        let field = field.into();
        if let Some(type_name) = self.resolve_target_name(&target) {
            self.live_subscribes
                .insert(type_name.to_owned(), field.clone());
        }
        self.subscribe_resolvers.push(SubscribeRegistration {
            target,
            field,
            make: built.make,
        });
        self
    }

    /// Register a field resolver closure for `type_name.field_name` (sync,
    /// async, fallible-setup async, or list stream; mirrors
    /// [`crate::ServerBuilder::resolver`]).
    pub fn resolver<F, Out, M>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: Fn(Ctx<'_>) -> Out + Send + Sync + 'static,
        M: marker::Sealed,
        Out: FieldOutput<M>,
    {
        self.push_built_field(
            Target::Type(type_name.into()),
            field_name,
            Out::into_built(f, marker::Token(())),
        )
    }

    /// Register a named `async fn(&Ctx<'_>) -> Result<T, Error>` for
    /// `type_name.field_name` (mirrors
    /// [`crate::ServerBuilder::resolver_async_fn`]).
    pub fn resolver_async_fn<F, T, M>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: for<'c> AsyncCtxFn<'c>,
        for<'c> <F as AsyncCtxFn<'c>>::Fut: Future<Output = Result<T, Error>> + Send,
        M: marker::Sealed,
        T: FieldItem<M>,
    {
        self.push_built_field(
            Target::Type(type_name.into()),
            field_name,
            T::build_borrowing_async(f, marker::Token(())),
        )
    }

    /// Register a trait-based field resolver for `type_name.field_name`: any
    /// `artemis-core` [`FieldResolver`], [`crate::AsyncFieldResolver`], or
    /// [`crate::DetachedFieldResolver`] (mirrors
    /// [`crate::ServerBuilder::resolver_impl`]).
    pub fn resolver_impl<R, M>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: R,
    ) -> &mut Self
    where
        M: marker::Sealed,
        R: IntoFieldResolver<M>,
    {
        self.push_built_field(
            Target::Type(type_name.into()),
            field_name,
            resolver.into_built(false, marker::Token(())),
        )
    }

    /// Register a synchronous field resolver closure for `type_name.field_name`
    /// (mirrors [`crate::ServerBuilder::sync_resolver`]).
    pub fn sync_resolver<F, T>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: Fn(Ctx<'_>) -> Result<T, Error> + Send + Sync + 'static,
        T: IntoResolvedValue + 'static,
    {
        self.push_built_field(
            Target::Type(type_name.into()),
            field_name,
            <T as FieldItem<marker::Value>>::build_sync(f, marker::Token(())),
        )
    }

    /// Register a synchronous trait-based field resolver ([`SyncFieldResolver`],
    /// owned, `Arc<R>`, or `Arc<dyn SyncFieldResolver>`) for
    /// `type_name.field_name` (mirrors
    /// [`crate::ServerBuilder::sync_resolver_impl`]).
    pub fn sync_resolver_impl(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl SyncFieldResolver + 'static,
    ) -> &mut Self {
        self.push_built_field(
            Target::Type(type_name.into()),
            field_name,
            marker::BuiltField {
                kind: FieldKind::Resolver,
                make: Make::FieldReady(Arc::new(SyncFieldResolverAdapter(resolver))),
            },
        )
    }

    /// Register a detached core field resolver ([`DetachedCoreFieldResolver`],
    /// owned, `Arc<R>`, or `Arc<dyn DetachedCoreFieldResolver>`) for
    /// `type_name.field_name` (mirrors
    /// [`crate::ServerBuilder::detached_resolver_impl`]).
    pub fn detached_resolver_impl(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl DetachedCoreFieldResolver + 'static,
    ) -> &mut Self {
        self.push_built_field(
            Target::Type(type_name.into()),
            field_name,
            marker::BuiltField {
                kind: FieldKind::Resolver,
                make: Make::FieldReady(Arc::new(DetachedCoreFieldResolverAdapter(resolver))),
            },
        )
    }

    /// Register a trait-based list-stream resolver for the list field
    /// `type_name.field_name`: any `artemis-core` [`ListStreamResolver`] or
    /// [`crate::AsyncStreamResolver`] (mirrors
    /// [`crate::ServerBuilder::list_stream_impl`]).
    pub fn list_stream_impl<R, M>(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: R,
    ) -> &mut Self
    where
        M: marker::Sealed,
        R: IntoListStreamResolver<M>,
    {
        self.push_built_field(
            Target::Type(type_name.into()),
            field_name,
            resolver.into_built(marker::Token(())),
        )
    }

    /// Register a resolver on the query root type (mirrors
    /// [`crate::ServerBuilder::query`]).
    pub fn query<F, Out, M>(&mut self, field_name: impl Into<String>, f: F) -> &mut Self
    where
        F: Fn(Ctx<'_>) -> Out + Send + Sync + 'static,
        M: marker::Sealed,
        Out: FieldOutput<M>,
    {
        self.push_built_field(
            Target::Root(OperationType::Query),
            field_name,
            Out::into_built(f, marker::Token(())),
        )
    }

    /// Register a named `async fn(&Ctx<'_>) -> Result<T, Error>` on the query
    /// root type (mirrors [`crate::ServerBuilder::query_async_fn`]).
    pub fn query_async_fn<F, T, M>(&mut self, field_name: impl Into<String>, f: F) -> &mut Self
    where
        F: for<'c> AsyncCtxFn<'c>,
        for<'c> <F as AsyncCtxFn<'c>>::Fut: Future<Output = Result<T, Error>> + Send,
        M: marker::Sealed,
        T: FieldItem<M>,
    {
        self.push_built_field(
            Target::Root(OperationType::Query),
            field_name,
            T::build_borrowing_async(f, marker::Token(())),
        )
    }

    /// Register a trait-based field resolver on the query root type (mirrors
    /// [`crate::ServerBuilder::query_impl`]).
    pub fn query_impl<R, M>(&mut self, field_name: impl Into<String>, resolver: R) -> &mut Self
    where
        M: marker::Sealed,
        R: IntoFieldResolver<M>,
    {
        self.push_built_field(
            Target::Root(OperationType::Query),
            field_name,
            resolver.into_built(false, marker::Token(())),
        )
    }

    /// Register a resolver on the mutation root type (mirrors
    /// [`crate::ServerBuilder::mutation`]).
    pub fn mutation<F, Out, M>(&mut self, field_name: impl Into<String>, f: F) -> &mut Self
    where
        F: Fn(Ctx<'_>) -> Out + Send + Sync + 'static,
        M: marker::Sealed,
        Out: FieldOutput<M>,
    {
        self.push_built_field(
            Target::Root(OperationType::Mutation),
            field_name,
            Out::into_built(f, marker::Token(())),
        )
    }

    /// Register a named `async fn(&Ctx<'_>) -> Result<T, Error>` on the
    /// mutation root type (mirrors [`crate::ServerBuilder::mutation_async_fn`]).
    pub fn mutation_async_fn<F, T, M>(&mut self, field_name: impl Into<String>, f: F) -> &mut Self
    where
        F: for<'c> AsyncCtxFn<'c>,
        for<'c> <F as AsyncCtxFn<'c>>::Fut: Future<Output = Result<T, Error>> + Send,
        M: marker::Sealed,
        T: FieldItem<M>,
    {
        self.push_built_field(
            Target::Root(OperationType::Mutation),
            field_name,
            T::build_borrowing_async(f, marker::Token(())),
        )
    }

    /// Register a trait-based field resolver on the mutation root type (mirrors
    /// [`crate::ServerBuilder::mutation_impl`]).
    pub fn mutation_impl<R, M>(&mut self, field_name: impl Into<String>, resolver: R) -> &mut Self
    where
        M: marker::Sealed,
        R: IntoFieldResolver<M>,
    {
        self.push_built_field(
            Target::Root(OperationType::Mutation),
            field_name,
            resolver.into_built(false, marker::Token(())),
        )
    }

    // ------------------------------------------------------------------
    // Subscriptions
    // ------------------------------------------------------------------

    /// Register the subscribe resolver of root subscription field `field_name`
    /// (mirrors [`crate::ServerBuilder::subscription`]).
    pub fn subscription<F, Out, M>(&mut self, field_name: impl Into<String>, f: F) -> &mut Self
    where
        F: Fn(Ctx<'_>) -> Out + Send + Sync + 'static,
        M: marker::Sealed,
        Out: SubscriptionOutput<M>,
    {
        self.push_built_subscribe_resolver(
            Target::Root(OperationType::Subscription),
            field_name,
            Out::into_built(f, marker::Token(())),
        )
    }

    /// Register a named `async fn(&Ctx<'_>) -> Result<S, Error>` as the
    /// subscribe resolver of root subscription field `field_name` (mirrors
    /// [`crate::ServerBuilder::subscription_async_fn`]).
    pub fn subscription_async_fn<F, S>(&mut self, field_name: impl Into<String>, f: F) -> &mut Self
    where
        F: for<'c> AsyncCtxFn<'c>,
        for<'c> <F as AsyncCtxFn<'c>>::Fut: Future<Output = Result<S, Error>> + Send,
        S: Stream + Send + 'static,
        S::Item: IntoEvent,
    {
        self.push_built_subscribe_resolver(
            Target::Root(OperationType::Subscription),
            field_name,
            build_subscription_async_fn(f),
        )
    }

    /// Register a trait-based subscribe resolver on the subscription root type:
    /// any `artemis-core` [`SubscriptionResolver`] or
    /// [`crate::AsyncStreamResolver`] (mirrors
    /// [`crate::ServerBuilder::subscription_impl`]).
    pub fn subscription_impl<R, M>(
        &mut self,
        field_name: impl Into<String>,
        resolver: R,
    ) -> &mut Self
    where
        M: marker::Sealed,
        R: IntoSubscriptionResolver<M>,
    {
        self.push_built_subscribe_resolver(
            Target::Root(OperationType::Subscription),
            field_name,
            resolver.into_built(marker::Token(())),
        )
    }

    /// Register the optional event resolver of root subscription field
    /// `field_name` (mirrors [`crate::ServerBuilder::subscription_event`]).
    pub fn subscription_event<F, Out, M>(
        &mut self,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: Fn(Ctx<'_>) -> Out + Send + Sync + 'static,
        M: marker::Sealed,
        Out: EventOutput<M>,
    {
        self.push_built_field(
            Target::Root(OperationType::Subscription),
            field_name,
            Out::into_built(f, marker::Token(())),
        )
    }

    /// Register a named `async fn(&Ctx<'_>) -> Result<T, Error>` as the
    /// optional event resolver of root subscription field `field_name` (mirrors
    /// [`crate::ServerBuilder::subscription_event_async_fn`]).
    pub fn subscription_event_async_fn<F, T>(
        &mut self,
        field_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        F: for<'c> AsyncCtxFn<'c>,
        for<'c> <F as AsyncCtxFn<'c>>::Fut: Future<Output = Result<T, Error>> + Send,
        T: IntoResolvedValue + 'static,
    {
        self.push_built_field(
            Target::Root(OperationType::Subscription),
            field_name,
            build_subscription_event_async_fn(f),
        )
    }

    /// Register a trait-based event resolver for root subscription field
    /// `field_name` (mirrors [`crate::ServerBuilder::subscription_event_impl`]).
    pub fn subscription_event_impl<R, M>(
        &mut self,
        field_name: impl Into<String>,
        resolver: R,
    ) -> &mut Self
    where
        M: marker::Sealed,
        R: IntoFieldResolver<M>,
    {
        self.push_built_field(
            Target::Root(OperationType::Subscription),
            field_name,
            resolver.into_built(true, marker::Token(())),
        )
    }

    /// Declare that `type_name.field_name` is served by the default property
    /// resolver, satisfying [`crate::Requirements`] for it (mirrors
    /// [`crate::ServerBuilder::property_field`]).
    pub fn property_field(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
    ) -> &mut Self {
        let type_name = type_name.into();
        let field_name = field_name.into();
        self.live_defaults
            .insert(type_name.clone(), field_name.clone());
        self.defaults.push((Target::Type(type_name), field_name));
        self
    }

    /// Alias for [`Self::property_field`]: marks `type_name.field_name` as
    /// intentionally served by the default property resolver, satisfying
    /// [`crate::Requirements`] for it.
    pub fn default_resolver(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
    ) -> &mut Self {
        self.property_field(type_name, field_name)
    }

    // ------------------------------------------------------------------
    // Requirement opt-outs
    // ------------------------------------------------------------------

    /// Mark `type_name.field_name` as ignored for startup [`crate::Requirements`]
    /// validation without registering a resolver.
    ///
    /// Unlike [`Self::property_field`], this is a pure requirement opt-out: it
    /// suppresses missing-resolver diagnostics for regular and root
    /// subscription fields without registering a resolver or conflicting with
    /// an explicit resolver registration. Unknown types, non-object types,
    /// unknown fields, and reserved federation fields still emit build
    /// diagnostics so typos are caught at startup.
    pub fn ignore_field(
        &mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
    ) -> &mut Self {
        self.ignored_fields
            .push((type_name.into(), field_name.into()));
        self
    }

    /// Mark entity `type_name` as ignored for startup [`crate::Requirements`]
    /// validation without registering an entity resolver.
    ///
    /// Unknown types and types without `@key` emit
    /// [`DiagnosticCode::NotAnEntityType`], and calling this on a non-federated
    /// schema emits [`DiagnosticCode::FederationDisabled`].
    pub fn ignore_entity(&mut self, type_name: impl Into<String>) -> &mut Self {
        self.ignored_entities.push(type_name.into());
        self
    }

    // ------------------------------------------------------------------
    // Type resolvers
    // ------------------------------------------------------------------

    /// Register a closure `(value, abstract_type, request_data) ->
    /// Option<concrete type name>` as a type resolver for an interface or union
    /// (mirrors [`crate::ServerBuilder::type_resolver`]).
    pub fn type_resolver<F>(&mut self, abstract_type: impl Into<String>, f: F) -> &mut Self
    where
        F: Fn(&Value, &str, &RequestData) -> Option<String> + Send + Sync + 'static,
    {
        self.type_resolver_impl(abstract_type, FnTypeResolver(f))
    }

    /// Register a [`TypeResolver`] implementation for an interface or union
    /// (mirrors [`crate::ServerBuilder::type_resolver_impl`]).
    pub fn type_resolver_impl(
        &mut self,
        abstract_type: impl Into<String>,
        resolver: impl TypeResolver + 'static,
    ) -> &mut Self {
        let name = abstract_type.into();
        let registered = name.clone();
        self.live_type_resolvers.insert(name.clone());
        self.type_resolvers.push((
            name,
            Box::new(move |registry: &mut ResolverRegistry| {
                registry.register_type_resolver_impl(registered, resolver);
            }),
        ));
        self
    }

    /// Register a fallback closure `(value, abstract_type, request_data) ->
    /// Option<concrete type name>` used for any interface or union without an
    /// explicit per-type resolver (mirrors
    /// [`crate::ServerBuilder::default_type_resolver`]).
    pub fn default_type_resolver<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn(&Value, &str, &RequestData) -> Option<String> + Send + Sync + 'static,
    {
        self.default_type_resolver_impl(FnTypeResolver(f))
    }

    /// Register a fallback [`TypeResolver`] implementation used for any
    /// interface or union without an explicit per-type resolver (mirrors
    /// [`crate::ServerBuilder::default_type_resolver_impl`]).
    pub fn default_type_resolver_impl(
        &mut self,
        resolver: impl TypeResolver + 'static,
    ) -> &mut Self {
        self.default_type_resolvers
            .push(Box::new(move |registry: &mut ResolverRegistry| {
                registry.register_default_type_resolver_impl(resolver);
            }));
        self
    }

    // ------------------------------------------------------------------
    // Federation entity resolvers
    // ------------------------------------------------------------------

    fn push_entity(
        &mut self,
        type_name: impl Into<String>,
        make: Box<dyn EntityFactory>,
    ) -> &mut Self {
        let type_name = type_name.into();
        self.live_entities.insert(type_name.clone());
        self.entities.push(EntityRegistration {
            type_name,
            make: EntityMake::Factory(make),
        });
        self
    }

    fn push_plain_entity(
        &mut self,
        type_name: impl Into<String>,
        make: impl FnOnce(&Arc<Shared>) -> Arc<dyn EntityResolver> + 'static,
    ) -> &mut Self {
        self.push_entity(type_name, Box::new(PlainEntity(make)))
    }

    fn push_built_entity(
        &mut self,
        type_name: impl Into<String>,
        built: marker::BuiltEntity,
    ) -> &mut Self {
        let type_name = type_name.into();
        self.live_entities.insert(type_name.clone());
        self.entities.push(EntityRegistration {
            type_name,
            make: built.make,
        });
        self
    }

    /// Register a per-representation entity resolver for entity type
    /// `type_name` (mirrors [`crate::ServerBuilder::entity`]).
    pub fn entity<F, Out, M>(&mut self, type_name: impl Into<String>, f: F) -> &mut Self
    where
        F: Fn(EntityCtx<'_>, Representation) -> Out + Send + Sync + 'static,
        M: marker::Sealed,
        Out: EntityOutput<M>,
    {
        self.push_built_entity(type_name, Out::into_built(f, marker::Token(())))
    }

    /// Register a named
    /// `async fn(&EntityCtx<'_>, Representation) -> Result<T, Error>` as a
    /// per-representation entity resolver for entity type `type_name` (mirrors
    /// [`crate::ServerBuilder::entity_async_fn`]).
    pub fn entity_async_fn<F, T>(&mut self, type_name: impl Into<String>, f: F) -> &mut Self
    where
        F: for<'c> AsyncEntityCtxFn<'c>,
        for<'c> <F as AsyncEntityCtxFn<'c>>::Fut: Future<Output = Result<T, Error>> + Send,
        T: IntoResolvedValue + Send + 'static,
    {
        self.push_built_entity(type_name, build_entity_async_fn(f))
    }

    /// Register a typed per-representation entity resolver for entity type
    /// `type_name` (mirrors [`crate::ServerBuilder::entity_typed`]).
    pub fn entity_typed<K, F, Out, M>(&mut self, type_name: impl Into<String>, f: F) -> &mut Self
    where
        K: FromRepresentation + 'static,
        F: Fn(EntityCtx<'_>, K) -> Out + Send + Sync + 'static,
        M: marker::Sealed,
        Out: TypedEntityOutput<K, M>,
    {
        self.push_built_entity(type_name, Out::into_built(f, marker::Token(())))
    }

    /// Register a named `async fn(&EntityCtx<'_>, K) -> Result<T, Error>` as a
    /// typed per-representation entity resolver (mirrors
    /// [`crate::ServerBuilder::entity_typed_async_fn`]).
    pub fn entity_typed_async_fn<K, F, T>(
        &mut self,
        type_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        K: FromRepresentation + Send + 'static,
        F: for<'c> AsyncTypedEntityCtxFn<'c, K>,
        for<'c> <F as AsyncTypedEntityCtxFn<'c, K>>::Fut: Future<Output = Result<T, Error>> + Send,
        T: IntoResolvedValue + Send + 'static,
    {
        self.push_built_entity(type_name, build_entity_typed_async_fn(f))
    }

    /// Register a trait-based entity resolver for entity type `type_name`: any
    /// `artemis-federation` [`EntityResolver`] or
    /// [`crate::AsyncEntityResolver`] (mirrors
    /// [`crate::ServerBuilder::entity_impl`]).
    pub fn entity_impl<R, M>(&mut self, type_name: impl Into<String>, resolver: R) -> &mut Self
    where
        M: marker::Sealed,
        R: IntoEntityResolver<M>,
    {
        self.push_built_entity(type_name, resolver.into_built(marker::Token(())))
    }

    /// Register one shared trait-based entity resolver for every entity type in
    /// `types` (mirrors [`crate::ServerBuilder::entity_resolver_for_types`]).
    pub fn entity_resolver_for_types<I, S, R, M>(&mut self, types: I, resolver: R) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
        M: marker::Sealed,
        R: IntoEntityResolver<M>,
    {
        let type_names: Vec<String> = types.into_iter().map(Into::into).collect();
        if type_names.is_empty() {
            return self;
        }
        for name in &type_names {
            self.live_entities.insert(name.clone());
        }
        self.multi_entities.push(MultiEntityRegistration {
            type_names,
            make: resolver.into_built(marker::Token(())).make,
        });
        self
    }

    /// Register a fallback default entity resolver used for any resolvable
    /// entity type without an explicit per-type registration (mirrors
    /// [`crate::ServerBuilder::default_entity_resolver`]).
    pub fn default_entity_resolver<R, M>(&mut self, resolver: R) -> &mut Self
    where
        M: marker::Sealed,
        R: IntoEntityResolver<M>,
    {
        self.default_entities
            .push(resolver.into_built(marker::Token(())).make);
        self
    }

    /// Register an async batch entity resolver for entity type `type_name`
    /// (mirrors [`crate::ServerBuilder::entity_batch`]).
    pub fn entity_batch<F, Fut, T>(&mut self, type_name: impl Into<String>, f: F) -> &mut Self
    where
        F: Fn(EntityCtx<'_>, Vec<Representation>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<Result<T, Error>>, Error>> + Send + 'static,
        T: IntoResolvedValue + 'static,
    {
        self.push_plain_entity(type_name, move |shared| {
            Arc::new(EntityBatchFn {
                f,
                shared: Arc::clone(shared),
            })
        })
    }

    /// Register a named
    /// `async fn(&EntityCtx<'_>, Vec<Representation>) -> Result<Vec<Result<T, Error>>, Error>`
    /// as an async batch entity resolver (mirrors
    /// [`crate::ServerBuilder::entity_batch_async_fn`]).
    pub fn entity_batch_async_fn<F, T>(&mut self, type_name: impl Into<String>, f: F) -> &mut Self
    where
        F: for<'c> AsyncEntityBatchCtxFn<'c>,
        for<'c> <F as AsyncEntityBatchCtxFn<'c>>::Fut:
            Future<Output = Result<Vec<Result<T, Error>>, Error>> + Send,
        T: IntoResolvedValue + 'static,
    {
        self.push_plain_entity(type_name, move |shared| {
            Arc::new(BorrowingEntityBatchAsyncFn {
                f,
                shared: Arc::clone(shared),
                _out: PhantomData::<fn() -> T>,
            })
        })
    }

    /// Register a typed async batch entity resolver for entity type `type_name`
    /// (mirrors [`crate::ServerBuilder::entity_batch_typed`]).
    pub fn entity_batch_typed<K, F, Fut, T>(
        &mut self,
        type_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        K: FromRepresentation + 'static,
        F: Fn(EntityCtx<'_>, Vec<K>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<Result<T, Error>>, Error>> + Send + 'static,
        T: IntoResolvedValue + 'static,
    {
        self.push_plain_entity(type_name, move |shared| {
            Arc::new(EntityBatchTypedFn {
                f,
                shared: Arc::clone(shared),
                _key: PhantomData::<fn() -> K>,
            })
        })
    }

    /// Register a named
    /// `async fn(&EntityCtx<'_>, Vec<K>) -> Result<Vec<Result<T, Error>>, Error>`
    /// as a typed async batch entity resolver (mirrors
    /// [`crate::ServerBuilder::entity_batch_typed_async_fn`]).
    pub fn entity_batch_typed_async_fn<K, F, T>(
        &mut self,
        type_name: impl Into<String>,
        f: F,
    ) -> &mut Self
    where
        K: FromRepresentation + Send + 'static,
        F: for<'c> AsyncTypedEntityBatchCtxFn<'c, K>,
        for<'c> <F as AsyncTypedEntityBatchCtxFn<'c, K>>::Fut:
            Future<Output = Result<Vec<Result<T, Error>>, Error>> + Send,
        T: IntoResolvedValue + 'static,
    {
        self.push_plain_entity(type_name, move |shared| {
            Arc::new(BorrowingEntityBatchTypedAsyncFn {
                f,
                shared: Arc::clone(shared),
                _types: PhantomData::<fn() -> (K, T)>,
            })
        })
    }

    /// Back entity type `type_name` with this request's `DataLoader<L>`,
    /// extracting `key_field` from each representation (mirrors
    /// [`crate::ServerBuilder::entity_loader`]).
    pub fn entity_loader<L>(
        &mut self,
        type_name: impl Into<String>,
        key_field: impl Into<String>,
    ) -> &mut Self
    where
        L: BatchLoader + 'static,
        L::Key: FromValue,
        L::Value: IntoResolvedValue,
        L::Error: Into<Error>,
    {
        self.push_entity(
            type_name,
            Box::new(LoaderEntityFactory::<L, FieldKey> {
                key: FieldKey {
                    field: key_field.into(),
                },
                name: None,
                _types: PhantomData,
            }),
        )
    }

    /// Back entity type `type_name` with this request's `DataLoader<L>`,
    /// projecting each representation to a loader key with `key` (mirrors
    /// [`crate::ServerBuilder::entity_loader_with_key`]).
    pub fn entity_loader_with_key<L>(
        &mut self,
        type_name: impl Into<String>,
        key: impl Fn(&Representation) -> Option<L::Key> + Send + Sync + 'static,
    ) -> &mut Self
    where
        L: BatchLoader + 'static,
        L::Value: IntoResolvedValue,
        L::Error: Into<Error>,
    {
        self.push_entity(
            type_name,
            Box::new(LoaderEntityFactory::<L, _> {
                key,
                name: None,
                _types: PhantomData,
            }),
        )
    }

    /// Like [`Self::entity_loader`], with the loader registered under
    /// `loader_name` (mirrors [`crate::ServerBuilder::entity_loader_named`]).
    pub fn entity_loader_named<L>(
        &mut self,
        type_name: impl Into<String>,
        loader_name: impl Into<String>,
        key_field: impl Into<String>,
    ) -> &mut Self
    where
        L: BatchLoader + 'static,
        L::Key: FromValue,
        L::Value: IntoResolvedValue,
        L::Error: Into<Error>,
    {
        self.push_entity(
            type_name,
            Box::new(LoaderEntityFactory::<L, FieldKey> {
                key: FieldKey {
                    field: key_field.into(),
                },
                name: Some(loader_name.into()),
                _types: PhantomData,
            }),
        )
    }

    /// Like [`Self::entity_loader_with_key`], with the loader registered under
    /// `loader_name` (mirrors
    /// [`crate::ServerBuilder::entity_loader_named_with_key`]).
    pub fn entity_loader_named_with_key<L>(
        &mut self,
        type_name: impl Into<String>,
        loader_name: impl Into<String>,
        key: impl Fn(&Representation) -> Option<L::Key> + Send + Sync + 'static,
    ) -> &mut Self
    where
        L: BatchLoader + 'static,
        L::Value: IntoResolvedValue,
        L::Error: Into<Error>,
    {
        self.push_entity(
            type_name,
            Box::new(LoaderEntityFactory::<L, _> {
                key,
                name: Some(loader_name.into()),
                _types: PhantomData,
            }),
        )
    }

    /// Back entity type `type_name` with this request's `DataLoader<L>`,
    /// deserializing each representation via [`FromRepresentation`] (mirrors
    /// [`crate::ServerBuilder::entity_loader_typed`]).
    pub fn entity_loader_typed<L>(&mut self, type_name: impl Into<String>) -> &mut Self
    where
        L: BatchLoader + 'static,
        L::Key: FromRepresentation,
        L::Value: IntoResolvedValue,
        L::Error: Into<Error>,
    {
        self.push_entity(
            type_name,
            Box::new(LoaderEntityFactory::<L, TypedKey> {
                key: TypedKey,
                name: None,
                _types: PhantomData,
            }),
        )
    }

    /// Like [`Self::entity_loader_typed`], with the loader registered under
    /// `loader_name` (mirrors
    /// [`crate::ServerBuilder::entity_loader_named_typed`]).
    pub fn entity_loader_named_typed<L>(
        &mut self,
        type_name: impl Into<String>,
        loader_name: impl Into<String>,
    ) -> &mut Self
    where
        L: BatchLoader + 'static,
        L::Key: FromRepresentation,
        L::Value: IntoResolvedValue,
        L::Error: Into<Error>,
    {
        self.push_entity(
            type_name,
            Box::new(LoaderEntityFactory::<L, TypedKey> {
                key: TypedKey,
                name: Some(loader_name.into()),
                _types: PhantomData,
            }),
        )
    }

    /// Back entity type `type_name` with this request's `DataLoader<L>`,
    /// projecting each representation with a fallible closure returning
    /// `Result<L::Key, Error>` (mirrors
    /// [`crate::ServerBuilder::entity_loader_try_with_key`]).
    pub fn entity_loader_try_with_key<L>(
        &mut self,
        type_name: impl Into<String>,
        key: impl Fn(&Representation) -> Result<L::Key, Error> + Send + Sync + 'static,
    ) -> &mut Self
    where
        L: BatchLoader + 'static,
        L::Value: IntoResolvedValue,
        L::Error: Into<Error>,
    {
        self.push_entity(
            type_name,
            Box::new(LoaderEntityFactory::<L, _> {
                key: TryKeyFn(key),
                name: None,
                _types: PhantomData,
            }),
        )
    }

    /// Like [`Self::entity_loader_try_with_key`], with the loader registered
    /// under `loader_name` (mirrors
    /// [`crate::ServerBuilder::entity_loader_named_try_with_key`]).
    pub fn entity_loader_named_try_with_key<L>(
        &mut self,
        type_name: impl Into<String>,
        loader_name: impl Into<String>,
        key: impl Fn(&Representation) -> Result<L::Key, Error> + Send + Sync + 'static,
    ) -> &mut Self
    where
        L: BatchLoader + 'static,
        L::Value: IntoResolvedValue,
        L::Error: Into<Error>,
    {
        self.push_entity(
            type_name,
            Box::new(LoaderEntityFactory::<L, _> {
                key: TryKeyFn(key),
                name: Some(loader_name.into()),
                _types: PhantomData,
            }),
        )
    }

    /// Resolve entity type `type_name` to its representation itself (mirrors
    /// [`crate::ServerBuilder::entity_from_representation`]).
    pub fn entity_from_representation(&mut self, type_name: impl Into<String>) -> &mut Self {
        static REP_RESOLVER: OnceLock<Arc<dyn EntityResolver>> = OnceLock::new();
        let resolver = REP_RESOLVER.get_or_init(|| Arc::new(RepresentationEntityResolver));
        let type_name = type_name.into();
        self.live_entities.insert(type_name.clone());
        self.entities.push(EntityRegistration {
            type_name,
            make: EntityMake::Ready(Arc::clone(resolver)),
        });
        self
    }
}

/// Pending registrations extracted from [`SchemaWiringContext`] once all
/// callbacks have completed, ending the immutable borrow on [`BuiltSchema`].
struct CollectedWiring {
    fields: Vec<FieldRegistration>,
    subscribe_resolvers: Vec<SubscribeRegistration>,
    defaults: Vec<(Target, String)>,
    ignored_fields: Vec<(String, String)>,
    type_resolvers: Vec<(String, InstallTypeResolver)>,
    default_type_resolvers: Vec<InstallTypeResolver>,
    entities: Vec<EntityRegistration>,
    multi_entities: Vec<MultiEntityRegistration>,
    default_entities: Vec<EntityMake>,
    ignored_entities: Vec<String>,
    errors: Vec<Diagnostic>,
}

/// Run all `wire_schema` / `try_wire_schema` callbacks in registration order,
/// verify every wired registration against the built schema and static
/// registrations, install valid resolvers into `built`, and return what was
/// covered so `report_held` can filter out satisfied requirements.
#[allow(clippy::too_many_lines)]
pub(super) fn apply_schema_wirers(
    wirers: Vec<super::SchemaWirer>,
    built: &mut BuiltSchema,
    shared: &Arc<Shared>,
    mut static_state: StaticWiringState,
    mut entity_registry: EntityResolverRegistry,
    diags: &mut Vec<Diagnostic>,
) -> WiredCoverage {
    let collected = {
        let mut ctx = SchemaWiringContext::new(
            built.schema(),
            built.federation_metadata(),
            shared,
            &static_state,
        );
        for wirer in wirers {
            wirer(&mut ctx);
        }
        CollectedWiring {
            fields: ctx.fields,
            subscribe_resolvers: ctx.subscribe_resolvers,
            defaults: ctx.defaults,
            ignored_fields: ctx.ignored_fields,
            type_resolvers: ctx.type_resolvers,
            default_type_resolvers: ctx.default_type_resolvers,
            entities: ctx.entities,
            multi_entities: ctx.multi_entities,
            default_entities: ctx.default_entities,
            ignored_entities: ctx.ignored_entities,
            errors: ctx.errors,
        }
    };

    diags.extend(collected.errors);

    let mut coverage = WiredCoverage::default();
    let mut install_fields: Vec<(String, String, Make)> =
        Vec::with_capacity(collected.fields.len());
    let mut install_subscribes: Vec<(String, String, SubscribeResolverMake)> =
        Vec::with_capacity(collected.subscribe_resolvers.len());
    let mut install_type_resolvers: Vec<InstallTypeResolver> =
        Vec::with_capacity(collected.type_resolvers.len());
    let mut install_default_type_resolver: Option<InstallTypeResolver> = None;
    let mut wired_entities: Vec<(String, Arc<dyn EntityResolver>)> = Vec::new();
    let mut wired_default_entity: Option<Arc<dyn EntityResolver>> = None;

    {
        let schema = built.schema();
        let metadata = built.federation_metadata();
        let federated = metadata.is_some();

        // 1. Field, list-stream, and subscription-event registrations.
        let mut dup_field_reported = CoordSet::default();
        let mut wired_sub_events: Vec<(String, String)> = Vec::new();
        for reg in collected.fields {
            let Some(type_name) = resolve_schema_target(schema, &reg.target, &reg.field, diags)
            else {
                continue;
            };
            let first = if static_state.fields.contains(type_name, &reg.field) {
                if dup_field_reported.insert(type_name.to_owned(), reg.field.clone()) {
                    diags.push(
                        Diagnostic::new(
                            DiagnosticCode::DuplicateResolver,
                            "more than one resolver is registered for this field; register \
                             exactly one",
                        )
                        .at(format!("{type_name}.{}", reg.field)),
                    );
                }
                false
            } else {
                static_state
                    .fields
                    .insert(type_name.to_owned(), reg.field.clone());
                if static_state.defaults.contains(type_name, &reg.field) {
                    if dup_field_reported.insert(type_name.to_owned(), reg.field.clone()) {
                        diags.push(
                            Diagnostic::new(
                                DiagnosticCode::DuplicateResolver,
                                "the field has a resolver and is also declared as served by the \
                                 default property resolver",
                            )
                            .at(format!("{type_name}.{}", reg.field)),
                        );
                    }
                    false
                } else {
                    true
                }
            };

            let valid = check_field_on_schema(schema, federated, type_name, &reg.field, diags)
                && check_field_kind_on_schema(schema, type_name, &reg.field, reg.kind, diags)
                && (reg.kind != FieldKind::ListStream
                    || check_list_on_schema(schema, type_name, &reg.field, diags));

            if first {
                coverage
                    .fields
                    .insert(type_name.to_owned(), reg.field.clone());
                if valid {
                    if reg.kind == FieldKind::SubscriptionEvent {
                        wired_sub_events.push((type_name.to_owned(), reg.field.clone()));
                    }
                    install_fields.push((type_name.to_owned(), reg.field, reg.make));
                }
            }
        }

        // 2. Subscribe resolvers.
        let mut dup_sub_reported = CoordSet::default();
        for reg in collected.subscribe_resolvers {
            let Some(type_name) = resolve_schema_target(schema, &reg.target, &reg.field, diags)
            else {
                continue;
            };
            let first = if static_state.subscribes.contains(type_name, &reg.field) {
                if dup_sub_reported.insert(type_name.to_owned(), reg.field.clone()) {
                    diags.push(
                        Diagnostic::new(
                            DiagnosticCode::DuplicateResolver,
                            "more than one subscribe resolver is registered for this field; \
                             register exactly one",
                        )
                        .at(format!("{type_name}.{}", reg.field)),
                    );
                }
                false
            } else {
                static_state
                    .subscribes
                    .insert(type_name.to_owned(), reg.field.clone());
                true
            };

            let valid = check_field_on_schema(schema, federated, type_name, &reg.field, diags)
                && check_subscription_root_on_schema(schema, type_name, &reg.field, diags);
            if first {
                coverage
                    .subscribes
                    .insert(type_name.to_owned(), reg.field.clone());
                if valid {
                    install_subscribes.push((type_name.to_owned(), reg.field, reg.make));
                }
            }
        }

        // An event resolver registered inside `wire_schema` requires a
        // subscribe resolver (static or wired).
        for (type_name, field) in wired_sub_events {
            if !static_state.subscribes.contains(&type_name, &field) {
                diags.push(
                    Diagnostic::new(
                        DiagnosticCode::MissingSubscribeResolver,
                        "an event resolver is registered but no subscribe resolver creates \
                         the field's source stream (register one with \
                         ServerBuilder::subscription)",
                    )
                    .at(format!("{type_name}.{field}")),
                );
            }
        }

        // 3. `property_field` / `default_resolver` declarations.
        for (target, field) in collected.defaults {
            let Some(type_name) = resolve_schema_target(schema, &target, &field, diags) else {
                continue;
            };
            if static_state.fields.contains(type_name, &field) {
                if dup_field_reported.insert(type_name.to_owned(), field.clone()) {
                    diags.push(
                        Diagnostic::new(
                            DiagnosticCode::DuplicateResolver,
                            "the field has a resolver and is also declared as served by the \
                             default property resolver",
                        )
                        .at(format!("{type_name}.{field}")),
                    );
                }
                continue;
            }
            if check_field_on_schema(schema, federated, type_name, &field, diags)
                && check_field_kind_on_schema(schema, type_name, &field, FieldKind::Resolver, diags)
            {
                static_state
                    .defaults
                    .insert(type_name.to_owned(), field.clone());
                coverage.defaults.insert(type_name.to_owned(), field);
            }
        }

        // 3b. `ignore_field` requirement opt-outs.
        if !collected.ignored_fields.is_empty() {
            let mut seen_ignored_fields = CoordSet::default();
            for (type_name, field) in collected.ignored_fields {
                if !seen_ignored_fields.insert(type_name.clone(), field.clone()) {
                    continue;
                }
                if check_field_on_schema(schema, federated, &type_name, &field, diags) {
                    coverage.ignored_fields.insert(type_name, field);
                }
            }
        }

        // 4. Per-type abstract type resolvers.
        for (name, install) in collected.type_resolvers {
            if !static_state.type_resolvers.insert(name.clone()) {
                diags.push(
                    Diagnostic::new(
                        DiagnosticCode::DuplicateTypeResolver,
                        "more than one type resolver is registered for this type",
                    )
                    .at(name),
                );
                continue;
            }
            if check_abstract_on_schema(schema, &name, diags) {
                install_type_resolvers.push(install);
            }
        }

        // 5. Fallback default type resolver.
        if !collected.default_type_resolvers.is_empty() {
            let total = usize::from(static_state.has_default_type_resolver)
                + collected.default_type_resolvers.len();
            if total > 1 {
                diags.push(Diagnostic::new(
                    DiagnosticCode::DuplicateTypeResolver,
                    "more than one default type resolver is registered; register at most one",
                ));
            }
            if !static_state.has_default_type_resolver {
                install_default_type_resolver = collected.default_type_resolvers.into_iter().next();
            }
        }

        // 6. Entity resolvers.
        let has_wired_entities = !collected.entities.is_empty()
            || !collected.multi_entities.is_empty()
            || !collected.default_entities.is_empty();
        if has_wired_entities {
            if let Some(metadata) = metadata {
                for reg in collected.entities {
                    let valid = verify_wired_entity(
                        schema,
                        metadata,
                        &reg.type_name,
                        &reg.make,
                        &shared.loaders,
                        &mut static_state.entities,
                        diags,
                    );
                    // Covered even if invalid: its own diagnostic says what
                    // is wrong, and "no entity resolver" would be untrue.
                    coverage.entities.insert(reg.type_name.clone());
                    if valid {
                        wired_entities.push((reg.type_name, reg.make.make(shared)));
                    }
                }
                for group in collected.multi_entities {
                    let mut valid_names = Vec::new();
                    for type_name in group.type_names {
                        let valid = verify_wired_entity(
                            schema,
                            metadata,
                            &type_name,
                            &group.make,
                            &shared.loaders,
                            &mut static_state.entities,
                            diags,
                        );
                        coverage.entities.insert(type_name.clone());
                        if valid {
                            valid_names.push(type_name);
                        }
                    }
                    if !valid_names.is_empty() {
                        let resolver = group.make.make(shared);
                        for type_name in valid_names {
                            wired_entities.push((type_name, Arc::clone(&resolver)));
                        }
                    }
                }
                if !collected.default_entities.is_empty() {
                    let total = usize::from(static_state.has_default_entity_resolver)
                        + collected.default_entities.len();
                    if total > 1 {
                        diags.push(Diagnostic::new(
                            DiagnosticCode::DuplicateEntityResolver,
                            "more than one default entity resolver is registered; register at \
                             most one",
                        ));
                    }
                    coverage.has_default_entity = true;
                    if !static_state.has_default_entity_resolver
                        && let Some(default_make) = collected.default_entities.into_iter().next()
                    {
                        wired_default_entity = Some(default_make.make(shared));
                    }
                }
            } else {
                let mut names: Vec<&str> = collected
                    .entities
                    .iter()
                    .map(|e| e.type_name.as_str())
                    .collect();
                for group in &collected.multi_entities {
                    names.extend(group.type_names.iter().map(String::as_str));
                }
                if !collected.default_entities.is_empty() {
                    names.push("<default>");
                }
                diags.push(Diagnostic::new(
                    DiagnosticCode::FederationDisabled,
                    format!(
                        "entity resolvers are registered ({}) but the schema is not a federation \
                         subgraph (link the federation spec with @link, or use FederationMode::Enabled)",
                        names.join(", ")
                    ),
                ));
            }
        }

        // 7. `ignore_entity` requirement opt-outs.
        if !collected.ignored_entities.is_empty() {
            if let Some(metadata) = metadata {
                let mut seen_ignored_entities = FastHashSet::with_hasher(FnvBuildHasher);
                for type_name in collected.ignored_entities {
                    if !seen_ignored_entities.insert(type_name.clone()) {
                        continue;
                    }
                    if check_ignored_entity_on_schema(schema, metadata, &type_name, diags) {
                        coverage.ignored_entities.insert(type_name);
                    }
                }
            } else {
                let mut seen = FastHashSet::with_hasher(FnvBuildHasher);
                let names: Vec<&str> = collected
                    .ignored_entities
                    .iter()
                    .map(String::as_str)
                    .filter(|n| seen.insert(*n))
                    .collect();
                diags.push(Diagnostic::new(
                    DiagnosticCode::FederationDisabled,
                    format!(
                        "ignored entities are declared ({}) but the schema is not a federation \
                         subgraph (link the federation spec with @link, or use FederationMode::Enabled)",
                        names.join(", ")
                    ),
                ));
            }
        }
    }

    // Install valid field, subscription, and type resolvers onto the built schema.
    if !install_fields.is_empty()
        || !install_subscribes.is_empty()
        || !install_type_resolvers.is_empty()
        || install_default_type_resolver.is_some()
    {
        let registry = built.resolvers_mut();
        for (type_name, field, make) in install_fields {
            match make {
                Make::Field(make) => {
                    registry.register_resolver_impl(type_name, field, make(shared));
                }
                Make::FieldReady(r) => {
                    registry.register_resolver_impl(type_name, field, r);
                }
                Make::ListStream(make) => {
                    registry.register_list_stream_impl(type_name, field, make(shared));
                }
                Make::ListStreamReady(r) => {
                    registry.register_list_stream_impl(type_name, field, r);
                }
            }
        }
        for (type_name, field, make) in install_subscribes {
            let resolver = match make {
                SubscribeResolverMake::Factory(make) => make(shared),
                SubscribeResolverMake::Ready(r) => r,
            };
            registry.register_subscription_impl(type_name, field, resolver);
        }
        for install in install_type_resolvers {
            install(registry);
        }
        if let Some(install) = install_default_type_resolver {
            install(registry);
        }
    }

    // Install the combined static + wired entity resolvers onto federated subgraphs.
    if built.is_federated() {
        for (type_name, resolver) in wired_entities {
            entity_registry.register_impl(type_name, resolver);
        }
        if let Some(default_resolver) = wired_default_entity {
            entity_registry.set_default(default_resolver);
        }
        if !entity_registry.is_empty() {
            built.set_entity_resolvers(entity_registry);
        }
    }

    coverage
}

fn resolve_schema_target<'a>(
    schema: &'a Schema,
    target: &'a Target,
    field: &str,
    diags: &mut Vec<Diagnostic>,
) -> Option<&'a str> {
    match target {
        Target::Type(t) => Some(t.as_str()),
        Target::Root(op) => {
            let root = match op {
                OperationType::Query => Some(schema.query_type_name()),
                OperationType::Mutation => schema.mutation_type_name(),
                OperationType::Subscription => schema.subscription_type_name(),
            };
            if root.is_none() {
                diags.push(
                    Diagnostic::new(
                        DiagnosticCode::UnknownType,
                        format!("the schema has no {} root type", op.as_str()),
                    )
                    .at(format!("{}.{field}", target.describe())),
                );
            }
            root
        }
    }
}

fn user_type_names(schema: &Schema) -> impl Iterator<Item = &str> {
    schema
        .types()
        .keys()
        .map(String::as_str)
        .filter(|n| !is_introspection_type(n))
}

fn describe_type_def(td: &TypeDef) -> &'static str {
    match td {
        TypeDef::Object(_) => "an object type",
        TypeDef::Interface(_) => "an interface",
        TypeDef::Union(_) => "a union",
        TypeDef::Scalar(_) => "a scalar",
        TypeDef::Enum(_) => "an enum",
        TypeDef::InputObject(_) => "an input object type",
    }
}

fn check_field_on_schema(
    schema: &Schema,
    federated: bool,
    type_name: &str,
    field: &str,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let coordinate = || format!("{type_name}.{field}");
    if federated && is_federation_field(Some(schema.query_type_name()), type_name, field) {
        diags.push(
            Diagnostic::new(
                DiagnosticCode::ReservedField,
                "this field is provided by the federation support; register entity \
                 resolvers with ServerBuilder::entity* instead",
            )
            .at(coordinate()),
        );
        return false;
    }
    let td = (!is_introspection_type(type_name))
        .then(|| schema.type_def(type_name))
        .flatten();
    let Some(td) = td else {
        diags.push(
            Diagnostic::new(
                DiagnosticCode::UnknownType,
                format!(
                    "the schema has no type \"{type_name}\".{}",
                    hint(type_name, user_type_names(schema))
                ),
            )
            .at(coordinate()),
        );
        return false;
    };
    let TypeDef::Object(obj) = td else {
        let mut message = format!(
            "\"{type_name}\" is {}; field resolvers are registered on object types",
            describe_type_def(td)
        );
        if matches!(td, TypeDef::Interface(_)) {
            let implementers = schema.possible_types(type_name);
            if !implementers.is_empty() {
                let _ = write!(
                    message,
                    " (register it on the implementing types: {})",
                    implementers.join(", ")
                );
            }
        }
        diags.push(Diagnostic::new(DiagnosticCode::NotAnObjectType, message).at(coordinate()));
        return false;
    };
    if !obj.fields.contains_key(field) {
        diags.push(
            Diagnostic::new(
                DiagnosticCode::UnknownField,
                format!(
                    "type \"{type_name}\" has no field \"{field}\".{}",
                    hint(field, obj.fields.keys().map(String::as_str))
                ),
            )
            .at(coordinate()),
        );
        return false;
    }
    true
}

fn check_field_kind_on_schema(
    schema: &Schema,
    type_name: &str,
    field: &str,
    kind: FieldKind,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let on_subscription_root = schema.subscription_type_name() == Some(type_name);
    let (code, message) = match (kind, on_subscription_root) {
        (FieldKind::Resolver | FieldKind::ListStream, true) => (
            DiagnosticCode::ResolverOnSubscriptionField,
            "this is a root subscription field, whose values come from a source stream: \
             register a subscribe resolver with ServerBuilder::subscription (and, to map each \
             event, ServerBuilder::subscription_event) instead of a field resolver",
        ),
        (FieldKind::SubscriptionEvent, false) => (
            DiagnosticCode::NotASubscriptionField,
            "event resolvers are registered on root subscription fields; this field is not \
             one (register a field resolver instead)",
        ),
        _ => return true,
    };
    diags.push(Diagnostic::new(code, message).at(format!("{type_name}.{field}")));
    false
}

fn check_list_on_schema(
    schema: &Schema,
    type_name: &str,
    field: &str,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let is_list = schema
        .object_type(type_name)
        .and_then(|obj| obj.fields.get(field))
        .is_some_and(|f| f.ty.is_list());
    if !is_list {
        diags.push(
            Diagnostic::new(
                DiagnosticCode::NotAListField,
                "list-stream resolvers produce the items of a list field; this field's type \
                 is not a list (register a field resolver instead)",
            )
            .at(format!("{type_name}.{field}")),
        );
    }
    is_list
}

fn check_subscription_root_on_schema(
    schema: &Schema,
    type_name: &str,
    field: &str,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    if schema.subscription_type_name() == Some(type_name) {
        return true;
    }
    let message = match schema.subscription_type_name() {
        Some(root) => format!(
            "subscribe resolvers are registered on root subscription fields (type \
             \"{root}\"); this field is not one (register a field resolver instead)"
        ),
        None => "subscribe resolvers are registered on root subscription fields, and the \
                 schema has no subscription root type (register a field resolver instead)"
            .to_owned(),
    };
    diags.push(
        Diagnostic::new(DiagnosticCode::NotASubscriptionField, message)
            .at(format!("{type_name}.{field}")),
    );
    false
}

fn check_abstract_on_schema(schema: &Schema, name: &str, diags: &mut Vec<Diagnostic>) -> bool {
    let td = (!is_introspection_type(name))
        .then(|| schema.type_def(name))
        .flatten();
    match td {
        Some(TypeDef::Interface(_) | TypeDef::Union(_)) => true,
        Some(other) => {
            diags.push(
                Diagnostic::new(
                    DiagnosticCode::NotAnAbstractType,
                    format!(
                        "\"{name}\" is {}; type resolvers are registered on interfaces and unions",
                        describe_type_def(other)
                    ),
                )
                .at(name),
            );
            false
        }
        None => {
            diags.push(
                Diagnostic::new(
                    DiagnosticCode::UnknownType,
                    format!(
                        "the schema has no type \"{name}\".{}",
                        hint(name, user_type_names(schema))
                    ),
                )
                .at(name),
            );
            false
        }
    }
}

fn verify_wired_entity(
    schema: &Schema,
    metadata: &SubgraphMetadata,
    type_name: &str,
    make: &EntityMake,
    loaders: &[crate::loaders::LoaderFactory],
    seen_entities: &mut FastHashSet<String>,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    if !seen_entities.insert(type_name.to_owned()) {
        diags.push(
            Diagnostic::new(
                DiagnosticCode::DuplicateEntityResolver,
                "more than one entity resolver is registered for this type",
            )
            .at(type_name.to_owned()),
        );
        return false;
    }
    check_entity_loader(type_name, make, loaders, diags);
    let valid_entity = match metadata.entity(type_name) {
        Some(e) if e.is_resolvable() => true,
        Some(_) => {
            diags.push(
                Diagnostic::new(
                    DiagnosticCode::NotAnEntityType,
                    "all of this entity's keys are resolvable: false, so the router never \
                     sends its representations to this subgraph",
                )
                .at(type_name.to_owned()),
            );
            false
        }
        None => {
            let exists = !is_introspection_type(type_name) && schema.type_def(type_name).is_some();
            let what = if exists {
                format!("\"{type_name}\" is not an entity type (it has no @key)")
            } else {
                format!("the schema has no type \"{type_name}\"")
            };
            diags.push(
                Diagnostic::new(
                    DiagnosticCode::NotAnEntityType,
                    format!(
                        "{what}.{}",
                        hint(type_name, metadata.entities.keys().map(String::as_str))
                    ),
                )
                .at(type_name.to_owned()),
            );
            false
        }
    };
    let valid_key = !valid_entity
        || make.key_field().is_none_or(|field| {
            check_entity_key_against_metadata(metadata, type_name, field, diags)
        });
    valid_entity && valid_key
}

fn check_ignored_entity_on_schema(
    schema: &Schema,
    metadata: &SubgraphMetadata,
    type_name: &str,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    if metadata.entity(type_name).is_some() {
        return true;
    }
    let exists = !is_introspection_type(type_name) && schema.type_def(type_name).is_some();
    let what = if exists {
        format!("\"{type_name}\" is not an entity type (it has no @key)")
    } else {
        format!("the schema has no type \"{type_name}\"")
    };
    diags.push(
        Diagnostic::new(
            DiagnosticCode::NotAnEntityType,
            format!(
                "{what}.{}",
                hint(type_name, metadata.entities.keys().map(String::as_str))
            ),
        )
        .at(type_name.to_owned()),
    );
    false
}
