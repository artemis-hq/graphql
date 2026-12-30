//! Shared resolver registration storage and macro-generated registration
//! methods reused by both [`super::ServerBuilder`] (owned `self -> Self`) and
//! [`super::SchemaWiringContext`] (borrowed `&mut self -> &mut Self`).

use std::sync::{Arc, OnceLock};

use artemis_core::ResolverRegistry;
use artemis_federation::{EntityResolver, RepresentationEntityResolver};

use crate::context::Shared;

use super::{
    EntityMake, EntityRegistration, FieldRegistration, InstallTypeResolver, Make,
    MultiEntityRegistration, SubscribeRegistration, SubscribeResolverMake, Target,
};

/// Shared collector of field, subscription, type, and entity resolver
/// registrations used by both [`super::ServerBuilder`] and
/// [`super::SchemaWiringContext`].
#[derive(Default)]
pub(super) struct ResolverRegistrations {
    pub(super) fields: Vec<FieldRegistration>,
    pub(super) subscribe_resolvers: Vec<SubscribeRegistration>,
    pub(super) defaults: Vec<(Target, String)>,
    pub(super) type_resolvers: Vec<(String, InstallTypeResolver)>,
    pub(super) default_type_resolvers: Vec<InstallTypeResolver>,
    pub(super) entities: Vec<EntityRegistration>,
    pub(super) multi_entities: Vec<MultiEntityRegistration>,
    pub(super) default_entities: Vec<EntityMake>,
}

/// Shared sink trait implemented by [`super::ServerBuilder`] and
/// [`super::SchemaWiringContext`] so one macro generates all resolver
/// registration methods for both types without copy-paste.
pub(super) trait RegistrationSink {
    fn record_built_field(
        &mut self,
        target: Target,
        field: String,
        built: crate::handler::marker::BuiltField,
    );
    fn record_built_subscribe(
        &mut self,
        target: Target,
        field: String,
        built: crate::handler::marker::BuiltSubscribeResolver,
    );
    fn record_default(&mut self, target: Target, field: String);
    fn record_type_resolver(&mut self, name: String, install: InstallTypeResolver);
    fn record_default_type_resolver(&mut self, install: InstallTypeResolver);
    fn record_entity(&mut self, type_name: String, make: EntityMake);
    fn record_multi_entity(&mut self, type_names: Vec<String>, make: EntityMake);
    fn record_default_entity(&mut self, make: EntityMake);
}

pub(super) fn shared_representation_entity_resolver() -> Arc<dyn EntityResolver> {
    static REP_RESOLVER: OnceLock<Arc<dyn EntityResolver>> = OnceLock::new();
    Arc::clone(REP_RESOLVER.get_or_init(|| Arc::new(RepresentationEntityResolver)))
}

/// Install one verified field or list-stream resolver into `registry`.
pub(super) fn install_field_resolver(
    registry: &mut ResolverRegistry,
    shared: &Arc<Shared>,
    type_name: String,
    field: String,
    make: Make,
) {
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

/// Install one verified subscribe resolver into `registry`.
pub(super) fn install_subscribe_resolver(
    registry: &mut ResolverRegistry,
    shared: &Arc<Shared>,
    type_name: String,
    field: String,
    make: SubscribeResolverMake,
) {
    let resolver = match make {
        SubscribeResolverMake::Factory(make) => make(shared),
        SubscribeResolverMake::Ready(r) => r,
    };
    registry.register_subscription_impl(type_name, field, resolver);
}

/// Generates all shared resolver, subscription, type-resolver, and entity
/// registration methods for either an owned builder (`mut self -> Self`) or a
/// mutable context (`&mut self -> &mut Self`).
///
/// The 4 primary `ServerBuilder` entrypoints (`query`, `query_async_fn`,
/// `subscription_async_fn`, `entity_async_fn`) live directly in `builder.rs`
/// so rustc UI diagnostics report `src/builder.rs`, while the `borrowed` mode
/// emits them on `SchemaWiringContext`.
macro_rules! impl_resolver_methods {
    (
        @define $target:ty,
        prefix: ($($prefix:tt)+),
        self_var: $this:ident,
        ret: $ret:ty,
        include_primary: $include_primary:tt
    ) => {
        impl $target {
            // ----------------------------------------------------------
            // Field resolvers
            // ----------------------------------------------------------

            /// Register a resolver for `type_name.field_name`: synchronous,
            /// async, fallible-setup async (`Result<Fut, Error>`), or (for list
            /// fields) a [`Stream`](crate::stream::Stream) of items for
            /// `@stream` and list collection.
            pub fn resolver<F, Out, M>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                field_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                F: Fn($crate::context::Ctx<'_>) -> Out + Send + Sync + 'static,
                M: $crate::handler::marker::Sealed,
                Out: $crate::handler::FieldOutput<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Type(type_name.into()),
                    field_name.into(),
                    Out::into_built(f, $crate::handler::marker::Token(())),
                );
                $this
            }

            /// Register a named `async fn(&Ctx<'_>) -> Result<T, Error>` for
            /// `type_name.field_name`, where `T` is a GraphQL value
            /// ([`crate::IntoResolvedValue`]) or (for list fields) a
            /// [`Stream`](crate::stream::Stream) of items
            /// ([`crate::IntoEvent`]).
            pub fn resolver_async_fn<F, T, M>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                field_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                F: for<'a> $crate::handler::AsyncCtxFn<'a>,
                for<'a> <F as $crate::handler::AsyncCtxFn<'a>>::Fut:
                    std::future::Future<Output = Result<T, $crate::error::Error>> + Send,
                M: $crate::handler::marker::Sealed,
                T: $crate::handler::FieldItem<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Type(type_name.into()),
                    field_name.into(),
                    T::build_borrowing_async(f, $crate::handler::marker::Token(())),
                );
                $this
            }

            /// Register a trait-based field resolver for
            /// `type_name.field_name`: any `artemis-core`
            /// [`artemis_core::FieldResolver`],
            /// [`crate::AsyncFieldResolver`], or
            /// [`crate::DetachedFieldResolver`].
            pub fn resolver_impl<R, M>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                field_name: impl Into<String>,
                resolver: R,
            ) -> $ret
            where
                M: $crate::handler::marker::Sealed,
                R: $crate::handler::IntoFieldResolver<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Type(type_name.into()),
                    field_name.into(),
                    resolver.into_built(false, $crate::handler::marker::Token(())),
                );
                $this
            }

            /// Register a synchronous field resolver closure for
            /// `type_name.field_name`.
            pub fn sync_resolver<F, T>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                field_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                F: Fn($crate::context::Ctx<'_>) -> Result<T, $crate::error::Error>
                    + Send
                    + Sync
                    + 'static,
                T: $crate::local::IntoResolvedValue + 'static,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Type(type_name.into()),
                    field_name.into(),
                    <T as $crate::handler::FieldItem<$crate::handler::marker::Value>>::build_sync(
                        f,
                        $crate::handler::marker::Token(()),
                    ),
                );
                $this
            }

            /// Register a synchronous trait-based field resolver
            /// ([`artemis_core::SyncFieldResolver`]) for `type_name.field_name`.
            pub fn sync_resolver_impl(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                field_name: impl Into<String>,
                resolver: impl artemis_core::SyncFieldResolver + 'static,
            ) -> $ret {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Type(type_name.into()),
                    field_name.into(),
                    $crate::handler::marker::BuiltField {
                        kind: $crate::builder::FieldKind::Resolver,
                        make: $crate::builder::Make::FieldReady(std::sync::Arc::new(
                            artemis_core::SyncFieldResolverAdapter(resolver),
                        )),
                    },
                );
                $this
            }

            /// Register a detached core field resolver
            /// ([`artemis_core::DetachedCoreFieldResolver`]) for
            /// `type_name.field_name`.
            pub fn detached_resolver_impl(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                field_name: impl Into<String>,
                resolver: impl artemis_core::DetachedCoreFieldResolver + 'static,
            ) -> $ret {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Type(type_name.into()),
                    field_name.into(),
                    $crate::handler::marker::BuiltField {
                        kind: $crate::builder::FieldKind::Resolver,
                        make: $crate::builder::Make::FieldReady(std::sync::Arc::new(
                            artemis_core::DetachedCoreFieldResolverAdapter(resolver),
                        )),
                    },
                );
                $this
            }

            /// Register a trait-based list-stream resolver for the list field
            /// `type_name.field_name`: any `artemis-core`
            /// [`artemis_core::incremental::ListStreamResolver`] or
            /// [`crate::AsyncStreamResolver`].
            pub fn list_stream_impl<R, M>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                field_name: impl Into<String>,
                resolver: R,
            ) -> $ret
            where
                M: $crate::handler::marker::Sealed,
                R: $crate::handler::IntoListStreamResolver<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Type(type_name.into()),
                    field_name.into(),
                    resolver.into_built($crate::handler::marker::Token(())),
                );
                $this
            }

            /// Register a trait-based field resolver on the query root type
            /// (whatever it is named): any `artemis-core`
            /// [`artemis_core::FieldResolver`],
            /// [`crate::AsyncFieldResolver`], or
            /// [`crate::DetachedFieldResolver`].
            pub fn query_impl<R, M>($($prefix)+ $this, field_name: impl Into<String>, resolver: R) -> $ret
            where
                M: $crate::handler::marker::Sealed,
                R: $crate::handler::IntoFieldResolver<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Root(artemis_parser::OperationType::Query),
                    field_name.into(),
                    resolver.into_built(false, $crate::handler::marker::Token(())),
                );
                $this
            }

            /// Register a resolver on the mutation root type: synchronous,
            /// async, fallible-setup async, or a stream for a list field (see
            /// [`Self::resolver`]). Mutation root fields run one after another,
            /// in document order.
            pub fn mutation<F, Out, M>($($prefix)+ $this, field_name: impl Into<String>, f: F) -> $ret
            where
                F: Fn($crate::context::Ctx<'_>) -> Out + Send + Sync + 'static,
                M: $crate::handler::marker::Sealed,
                Out: $crate::handler::FieldOutput<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Root(artemis_parser::OperationType::Mutation),
                    field_name.into(),
                    Out::into_built(f, $crate::handler::marker::Token(())),
                );
                $this
            }

            /// Register a named `async fn(&Ctx<'_>) -> Result<T, Error>` on the
            /// mutation root type (value or list stream; see
            /// [`Self::resolver_async_fn`]). Mutation root fields run one after
            /// another, in document order.
            pub fn mutation_async_fn<F, T, M>(
                $($prefix)+ $this,
                field_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                F: for<'a> $crate::handler::AsyncCtxFn<'a>,
                for<'a> <F as $crate::handler::AsyncCtxFn<'a>>::Fut:
                    std::future::Future<Output = Result<T, $crate::error::Error>> + Send,
                M: $crate::handler::marker::Sealed,
                T: $crate::handler::FieldItem<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Root(artemis_parser::OperationType::Mutation),
                    field_name.into(),
                    T::build_borrowing_async(f, $crate::handler::marker::Token(())),
                );
                $this
            }

            /// Register a trait-based field resolver on the mutation root type
            /// (whatever it is named): any `artemis-core`
            /// [`artemis_core::FieldResolver`],
            /// [`crate::AsyncFieldResolver`], or
            /// [`crate::DetachedFieldResolver`].
            pub fn mutation_impl<R, M>(
                $($prefix)+ $this,
                field_name: impl Into<String>,
                resolver: R,
            ) -> $ret
            where
                M: $crate::handler::marker::Sealed,
                R: $crate::handler::IntoFieldResolver<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Root(artemis_parser::OperationType::Mutation),
                    field_name.into(),
                    resolver.into_built(false, $crate::handler::marker::Token(())),
                );
                $this
            }

            // ----------------------------------------------------------
            // Subscriptions
            // ----------------------------------------------------------

            /// Register the subscribe resolver of root subscription field
            /// `field_name` (synchronous, async, or fallible-setup async).
            pub fn subscription<F, Out, M>($($prefix)+ $this, field_name: impl Into<String>, f: F) -> $ret
            where
                F: Fn($crate::context::Ctx<'_>) -> Out + Send + Sync + 'static,
                M: $crate::handler::marker::Sealed,
                Out: $crate::handler::SubscriptionOutput<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_subscribe(
                    $crate::builder::Target::Root(artemis_parser::OperationType::Subscription),
                    field_name.into(),
                    Out::into_built(f, $crate::handler::marker::Token(())),
                );
                $this
            }

            /// Register a trait-based subscribe resolver on the subscription
            /// root type (whatever it is named): any `artemis-core`
            /// [`artemis_core::SubscriptionResolver`] or
            /// [`crate::AsyncStreamResolver`].
            pub fn subscription_impl<R, M>(
                $($prefix)+ $this,
                field_name: impl Into<String>,
                resolver: R,
            ) -> $ret
            where
                M: $crate::handler::marker::Sealed,
                R: $crate::handler::IntoSubscriptionResolver<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_subscribe(
                    $crate::builder::Target::Root(artemis_parser::OperationType::Subscription),
                    field_name.into(),
                    resolver.into_built($crate::handler::marker::Token(())),
                );
                $this
            }

            /// Register the optional event resolver of root subscription field
            /// `field_name` (synchronous, async, or fallible-setup async).
            pub fn subscription_event<F, Out, M>(
                $($prefix)+ $this,
                field_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                F: Fn($crate::context::Ctx<'_>) -> Out + Send + Sync + 'static,
                M: $crate::handler::marker::Sealed,
                Out: $crate::handler::EventOutput<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Root(artemis_parser::OperationType::Subscription),
                    field_name.into(),
                    Out::into_built(f, $crate::handler::marker::Token(())),
                );
                $this
            }

            /// Register a named `async fn(&Ctx<'_>) -> Result<T, Error>` as the
            /// optional event resolver of root subscription field `field_name`.
            pub fn subscription_event_async_fn<F, T>(
                $($prefix)+ $this,
                field_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                F: for<'a> $crate::handler::AsyncCtxFn<'a>,
                for<'a> <F as $crate::handler::AsyncCtxFn<'a>>::Fut:
                    std::future::Future<Output = Result<T, $crate::error::Error>> + Send,
                T: $crate::local::IntoResolvedValue + 'static,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Root(artemis_parser::OperationType::Subscription),
                    field_name.into(),
                    $crate::handler::build_subscription_event_async_fn(f),
                );
                $this
            }

            /// Register a trait-based event resolver for root subscription
            /// field `field_name`: any `artemis-core`
            /// [`artemis_core::FieldResolver`],
            /// [`crate::AsyncFieldResolver`], or
            /// [`crate::DetachedFieldResolver`].
            pub fn subscription_event_impl<R, M>(
                $($prefix)+ $this,
                field_name: impl Into<String>,
                resolver: R,
            ) -> $ret
            where
                M: $crate::handler::marker::Sealed,
                R: $crate::handler::IntoFieldResolver<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_built_field(
                    $crate::builder::Target::Root(artemis_parser::OperationType::Subscription),
                    field_name.into(),
                    resolver.into_built(true, $crate::handler::marker::Token(())),
                );
                $this
            }

            /// Declare that `type_name.field_name` is served by the default
            /// property resolver, satisfying [`crate::Requirements`] for it.
            pub fn property_field(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                field_name: impl Into<String>,
            ) -> $ret {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_default(
                    $crate::builder::Target::Type(type_name.into()),
                    field_name.into(),
                );
                $this
            }

            // ----------------------------------------------------------
            // Type resolvers
            // ----------------------------------------------------------

            /// Register a closure `(value, abstract_type, request_data) ->
            /// Option<concrete type name>` as a type resolver for an interface
            /// or union.
            #[allow(unused_mut)]
            pub fn type_resolver<F>(
                $($prefix)+ $this,
                abstract_type: impl Into<String>,
                f: F,
            ) -> $ret
            where
                F: Fn(&artemis_core::Value, &str, &artemis_core::RequestData) -> Option<String>
                    + Send
                    + Sync
                    + 'static,
            {
                $this.type_resolver_impl(abstract_type, artemis_core::FnTypeResolver(f))
            }

            /// Register a [`artemis_core::TypeResolver`] implementation for an
            /// interface or union.
            pub fn type_resolver_impl(
                $($prefix)+ $this,
                abstract_type: impl Into<String>,
                resolver: impl artemis_core::TypeResolver + 'static,
            ) -> $ret {
                use $crate::builder::registrations::RegistrationSink as _;
                let name = abstract_type.into();
                let registered = name.clone();
                $this.record_type_resolver(
                    name,
                    Box::new(move |registry: &mut artemis_core::ResolverRegistry| {
                        registry.register_type_resolver_impl(registered, resolver);
                    }),
                );
                $this
            }

            /// Register a fallback closure `(value, abstract_type,
            /// request_data) -> Option<concrete type name>` used for any
            /// interface or union without an explicit per-type resolver.
            #[allow(unused_mut)]
            pub fn default_type_resolver<F>($($prefix)+ $this, f: F) -> $ret
            where
                F: Fn(&artemis_core::Value, &str, &artemis_core::RequestData) -> Option<String>
                    + Send
                    + Sync
                    + 'static,
            {
                $this.default_type_resolver_impl(artemis_core::FnTypeResolver(f))
            }

            /// Register a fallback [`artemis_core::TypeResolver`]
            /// implementation used for any interface or union without an
            /// explicit per-type resolver.
            pub fn default_type_resolver_impl(
                $($prefix)+ $this,
                resolver: impl artemis_core::TypeResolver + 'static,
            ) -> $ret {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_default_type_resolver(Box::new(
                    move |registry: &mut artemis_core::ResolverRegistry| {
                        registry.register_default_type_resolver_impl(resolver);
                    },
                ));
                $this
            }

            // ----------------------------------------------------------
            // Federation entity resolvers
            // ----------------------------------------------------------

            /// Register a per-representation entity resolver for entity type
            /// `type_name`: synchronous, async, or fallible-setup async
            /// (`Result<Fut, Error>`).
            pub fn entity<F, Out, M>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                F: Fn($crate::context::EntityCtx<'_>, artemis_federation::Representation) -> Out
                    + Send
                    + Sync
                    + 'static,
                M: $crate::handler::marker::Sealed,
                Out: $crate::handler::EntityOutput<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    Out::into_built(f, $crate::handler::marker::Token(())).make,
                );
                $this
            }

            /// Register a typed per-representation entity resolver for entity
            /// type `type_name`: synchronous, async, or fallible-setup async.
            pub fn entity_typed<K, F, Out, M>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                K: $crate::representation::FromRepresentation + 'static,
                F: Fn($crate::context::EntityCtx<'_>, K) -> Out + Send + Sync + 'static,
                M: $crate::handler::marker::Sealed,
                Out: $crate::handler::TypedEntityOutput<K, M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    Out::into_built(f, $crate::handler::marker::Token(())).make,
                );
                $this
            }

            /// Register a named `async fn(&EntityCtx<'_>, K) -> Result<T, Error>`
            /// as a typed per-representation entity resolver for entity type
            /// `type_name`.
            pub fn entity_typed_async_fn<K, F, T>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                K: $crate::representation::FromRepresentation + Send + 'static,
                F: for<'a> $crate::handler::AsyncTypedEntityCtxFn<'a, K>,
                for<'a> <F as $crate::handler::AsyncTypedEntityCtxFn<'a, K>>::Fut:
                    std::future::Future<Output = Result<T, $crate::error::Error>> + Send,
                T: $crate::local::IntoResolvedValue + Send + 'static,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::handler::build_entity_typed_async_fn(f).make,
                );
                $this
            }

            /// Register a trait-based entity resolver for entity type
            /// `type_name`: any `artemis-federation`
            /// [`artemis_federation::EntityResolver`] or
            /// [`crate::AsyncEntityResolver`].
            pub fn entity_impl<R, M>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                resolver: R,
            ) -> $ret
            where
                M: $crate::handler::marker::Sealed,
                R: $crate::handler::IntoEntityResolver<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    resolver.into_built($crate::handler::marker::Token(())).make,
                );
                $this
            }

            /// Register one shared trait-based entity resolver for every entity
            /// type in `types`.
            pub fn entity_resolver_for_types<I, S, R, M>(
                $($prefix)+ $this,
                types: I,
                resolver: R,
            ) -> $ret
            where
                I: IntoIterator<Item = S>,
                S: Into<String>,
                M: $crate::handler::marker::Sealed,
                R: $crate::handler::IntoEntityResolver<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                let type_names: Vec<String> = types.into_iter().map(Into::into).collect();
                if !type_names.is_empty() {
                    $this.record_multi_entity(
                        type_names,
                        resolver.into_built($crate::handler::marker::Token(())).make,
                    );
                }
                $this
            }

            /// Register a fallback default entity resolver used for any
            /// resolvable entity type without an explicit per-type
            /// registration.
            pub fn default_entity_resolver<R, M>($($prefix)+ $this, resolver: R) -> $ret
            where
                M: $crate::handler::marker::Sealed,
                R: $crate::handler::IntoEntityResolver<M>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_default_entity(
                    resolver.into_built($crate::handler::marker::Token(())).make,
                );
                $this
            }

            /// Register an async batch entity resolver: one call per request
            /// with every representation of the type.
            pub fn entity_batch<F, Fut, T>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                F: Fn(
                        $crate::context::EntityCtx<'_>,
                        Vec<artemis_federation::Representation>,
                    ) -> Fut
                    + Send
                    + Sync
                    + 'static,
                Fut: std::future::Future<
                        Output = Result<
                            Vec<Result<T, $crate::error::Error>>,
                            $crate::error::Error,
                        >,
                    > + Send
                    + 'static,
                T: $crate::local::IntoResolvedValue + 'static,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new($crate::builder::PlainEntity(
                        move |shared: &std::sync::Arc<$crate::context::Shared>| {
                            std::sync::Arc::new($crate::entity::EntityBatchFn {
                                f,
                                shared: std::sync::Arc::clone(shared),
                            }) as std::sync::Arc<dyn artemis_federation::EntityResolver>
                        },
                    ))),
                );
                $this
            }

            /// Register a named
            /// `async fn(&EntityCtx<'_>, Vec<Representation>) -> Result<Vec<Result<T, Error>>, Error>`
            /// as an async batch entity resolver.
            pub fn entity_batch_async_fn<F, T>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                F: for<'a> $crate::handler::AsyncEntityBatchCtxFn<'a>,
                for<'a> <F as $crate::handler::AsyncEntityBatchCtxFn<'a>>::Fut:
                    std::future::Future<
                        Output = Result<
                            Vec<Result<T, $crate::error::Error>>,
                            $crate::error::Error,
                        >,
                    > + Send,
                T: $crate::local::IntoResolvedValue + 'static,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new($crate::builder::PlainEntity(
                        move |shared: &std::sync::Arc<$crate::context::Shared>| {
                            std::sync::Arc::new($crate::entity::BorrowingEntityBatchAsyncFn {
                                f,
                                shared: std::sync::Arc::clone(shared),
                                _out: std::marker::PhantomData::<fn() -> T>,
                            }) as std::sync::Arc<dyn artemis_federation::EntityResolver>
                        },
                    ))),
                );
                $this
            }

            /// Register an async batch entity resolver receiving typed
            /// representations (`Vec<K>` where `K: FromRepresentation`).
            pub fn entity_batch_typed<K, F, Fut, T>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                K: $crate::representation::FromRepresentation + 'static,
                F: Fn($crate::context::EntityCtx<'_>, Vec<K>) -> Fut + Send + Sync + 'static,
                Fut: std::future::Future<
                        Output = Result<
                            Vec<Result<T, $crate::error::Error>>,
                            $crate::error::Error,
                        >,
                    > + Send
                    + 'static,
                T: $crate::local::IntoResolvedValue + 'static,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new($crate::builder::PlainEntity(
                        move |shared: &std::sync::Arc<$crate::context::Shared>| {
                            std::sync::Arc::new($crate::entity::EntityBatchTypedFn {
                                f,
                                shared: std::sync::Arc::clone(shared),
                                _key: std::marker::PhantomData::<fn() -> K>,
                            }) as std::sync::Arc<dyn artemis_federation::EntityResolver>
                        },
                    ))),
                );
                $this
            }

            /// Register a named
            /// `async fn(&EntityCtx<'_>, Vec<K>) -> Result<Vec<Result<T, Error>>, Error>`
            /// as a typed async batch entity resolver.
            pub fn entity_batch_typed_async_fn<K, F, T>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                f: F,
            ) -> $ret
            where
                K: $crate::representation::FromRepresentation + Send + 'static,
                F: for<'a> $crate::handler::AsyncTypedEntityBatchCtxFn<'a, K>,
                for<'a> <F as $crate::handler::AsyncTypedEntityBatchCtxFn<'a, K>>::Fut:
                    std::future::Future<
                        Output = Result<
                            Vec<Result<T, $crate::error::Error>>,
                            $crate::error::Error,
                        >,
                    > + Send,
                T: $crate::local::IntoResolvedValue + 'static,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new($crate::builder::PlainEntity(
                        move |shared: &std::sync::Arc<$crate::context::Shared>| {
                            std::sync::Arc::new($crate::entity::BorrowingEntityBatchTypedAsyncFn {
                                f,
                                shared: std::sync::Arc::clone(shared),
                                _types: std::marker::PhantomData::<fn() -> (K, T)>,
                            }) as std::sync::Arc<dyn artemis_federation::EntityResolver>
                        },
                    ))),
                );
                $this
            }

            /// Back entity type `type_name` with this request's `DataLoader<L>`,
            /// extracting `key_field` from each representation via
            /// [`crate::FromValue`].
            pub fn entity_loader<L>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                key_field: impl Into<String>,
            ) -> $ret
            where
                L: artemis_dataloader::BatchLoader + 'static,
                L::Key: $crate::value::FromValue,
                L::Value: $crate::local::IntoResolvedValue,
                L::Error: Into<$crate::error::Error>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new(
                        $crate::builder::LoaderEntityFactory::<L, $crate::entity::FieldKey> {
                            key: $crate::entity::FieldKey {
                                field: key_field.into(),
                            },
                            name: None,
                            _types: std::marker::PhantomData,
                        },
                    )),
                );
                $this
            }

            /// Back entity type `type_name` with this request's `DataLoader<L>`,
            /// projecting each representation to a loader key with `key`.
            pub fn entity_loader_with_key<L>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                key: impl Fn(&artemis_federation::Representation) -> Option<L::Key>
                    + Send
                    + Sync
                    + 'static,
            ) -> $ret
            where
                L: artemis_dataloader::BatchLoader + 'static,
                L::Value: $crate::local::IntoResolvedValue,
                L::Error: Into<$crate::error::Error>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new(
                        $crate::builder::LoaderEntityFactory::<L, _> {
                            key,
                            name: None,
                            _types: std::marker::PhantomData,
                        },
                    )),
                );
                $this
            }

            /// Like [`Self::entity_loader`], with the loader registered under
            /// `loader_name`.
            pub fn entity_loader_named<L>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                loader_name: impl Into<String>,
                key_field: impl Into<String>,
            ) -> $ret
            where
                L: artemis_dataloader::BatchLoader + 'static,
                L::Key: $crate::value::FromValue,
                L::Value: $crate::local::IntoResolvedValue,
                L::Error: Into<$crate::error::Error>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new(
                        $crate::builder::LoaderEntityFactory::<L, $crate::entity::FieldKey> {
                            key: $crate::entity::FieldKey {
                                field: key_field.into(),
                            },
                            name: Some(loader_name.into()),
                            _types: std::marker::PhantomData,
                        },
                    )),
                );
                $this
            }

            /// Like [`Self::entity_loader_with_key`], with the loader
            /// registered under `loader_name`.
            pub fn entity_loader_named_with_key<L>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                loader_name: impl Into<String>,
                key: impl Fn(&artemis_federation::Representation) -> Option<L::Key>
                    + Send
                    + Sync
                    + 'static,
            ) -> $ret
            where
                L: artemis_dataloader::BatchLoader + 'static,
                L::Value: $crate::local::IntoResolvedValue,
                L::Error: Into<$crate::error::Error>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new(
                        $crate::builder::LoaderEntityFactory::<L, _> {
                            key,
                            name: Some(loader_name.into()),
                            _types: std::marker::PhantomData,
                        },
                    )),
                );
                $this
            }

            /// Back entity type `type_name` with this request's `DataLoader<L>`,
            /// deserializing each representation directly into `L::Key` via
            /// [`crate::FromRepresentation`].
            pub fn entity_loader_typed<L>($($prefix)+ $this, type_name: impl Into<String>) -> $ret
            where
                L: artemis_dataloader::BatchLoader + 'static,
                L::Key: $crate::representation::FromRepresentation,
                L::Value: $crate::local::IntoResolvedValue,
                L::Error: Into<$crate::error::Error>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new(
                        $crate::builder::LoaderEntityFactory::<L, $crate::entity::TypedKey> {
                            key: $crate::entity::TypedKey,
                            name: None,
                            _types: std::marker::PhantomData,
                        },
                    )),
                );
                $this
            }

            /// Like [`Self::entity_loader_typed`], with the loader registered
            /// under `loader_name`.
            pub fn entity_loader_named_typed<L>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                loader_name: impl Into<String>,
            ) -> $ret
            where
                L: artemis_dataloader::BatchLoader + 'static,
                L::Key: $crate::representation::FromRepresentation,
                L::Value: $crate::local::IntoResolvedValue,
                L::Error: Into<$crate::error::Error>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new(
                        $crate::builder::LoaderEntityFactory::<L, $crate::entity::TypedKey> {
                            key: $crate::entity::TypedKey,
                            name: Some(loader_name.into()),
                            _types: std::marker::PhantomData,
                        },
                    )),
                );
                $this
            }

            /// Back entity type `type_name` with this request's `DataLoader<L>`,
            /// projecting each representation with a fallible closure returning
            /// `Result<L::Key, Error>`.
            pub fn entity_loader_try_with_key<L>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                key: impl Fn(&artemis_federation::Representation)
                        -> Result<L::Key, $crate::error::Error>
                    + Send
                    + Sync
                    + 'static,
            ) -> $ret
            where
                L: artemis_dataloader::BatchLoader + 'static,
                L::Value: $crate::local::IntoResolvedValue,
                L::Error: Into<$crate::error::Error>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new(
                        $crate::builder::LoaderEntityFactory::<L, _> {
                            key: $crate::entity::TryKeyFn(key),
                            name: None,
                            _types: std::marker::PhantomData,
                        },
                    )),
                );
                $this
            }

            /// Like [`Self::entity_loader_try_with_key`], with the loader
            /// registered under `loader_name`.
            pub fn entity_loader_named_try_with_key<L>(
                $($prefix)+ $this,
                type_name: impl Into<String>,
                loader_name: impl Into<String>,
                key: impl Fn(&artemis_federation::Representation)
                        -> Result<L::Key, $crate::error::Error>
                    + Send
                    + Sync
                    + 'static,
            ) -> $ret
            where
                L: artemis_dataloader::BatchLoader + 'static,
                L::Value: $crate::local::IntoResolvedValue,
                L::Error: Into<$crate::error::Error>,
            {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Factory(Box::new(
                        $crate::builder::LoaderEntityFactory::<L, _> {
                            key: $crate::entity::TryKeyFn(key),
                            name: Some(loader_name.into()),
                            _types: std::marker::PhantomData,
                        },
                    )),
                );
                $this
            }

            /// Resolve entity type `type_name` to its representation itself.
            pub fn entity_from_representation(
                $($prefix)+ $this,
                type_name: impl Into<String>,
            ) -> $ret {
                use $crate::builder::registrations::RegistrationSink as _;
                $this.record_entity(
                    type_name.into(),
                    $crate::builder::EntityMake::Ready(
                        $crate::builder::registrations::shared_representation_entity_resolver(),
                    ),
                );
                $this
            }

            $crate::builder::registrations::impl_resolver_methods!(
                @primary $include_primary,
                prefix: ($($prefix)+),
                self_var: $this,
                ret: $ret
            );
        }
    };
    (@primary false, prefix: ($($prefix:tt)+), self_var: $this:ident, ret: $ret:ty) => {};
    (@primary true, prefix: ($($prefix:tt)+), self_var: $this:ident, ret: $ret:ty) => {
        /// Register a resolver on the query root type (mirrors
        /// [`crate::ServerBuilder::query`]).
        pub fn query<F, Out, M>($($prefix)+ $this, field_name: impl Into<String>, f: F) -> $ret
        where
            F: Fn($crate::context::Ctx<'_>) -> Out + Send + Sync + 'static,
            M: $crate::handler::marker::Sealed,
            Out: $crate::handler::FieldOutput<M>,
        {
            use $crate::builder::registrations::RegistrationSink as _;
            $this.record_built_field(
                $crate::builder::Target::Root(artemis_parser::OperationType::Query),
                field_name.into(),
                Out::into_built(f, $crate::handler::marker::Token(())),
            );
            $this
        }

        /// Register a named `async fn(&Ctx<'_>) -> Result<T, Error>` on the
        /// query root type (mirrors [`crate::ServerBuilder::query_async_fn`]).
        pub fn query_async_fn<F, T, M>($($prefix)+ $this, field_name: impl Into<String>, f: F) -> $ret
        where
            F: for<'a> $crate::handler::AsyncCtxFn<'a>,
            for<'a> <F as $crate::handler::AsyncCtxFn<'a>>::Fut:
                std::future::Future<Output = Result<T, $crate::error::Error>> + Send,
            M: $crate::handler::marker::Sealed,
            T: $crate::handler::FieldItem<M>,
        {
            use $crate::builder::registrations::RegistrationSink as _;
            $this.record_built_field(
                $crate::builder::Target::Root(artemis_parser::OperationType::Query),
                field_name.into(),
                T::build_borrowing_async(f, $crate::handler::marker::Token(())),
            );
            $this
        }

        /// Register a named `async fn(&Ctx<'_>) -> Result<S, Error>` as the
        /// subscribe resolver of root subscription field `field_name` (mirrors
        /// [`crate::ServerBuilder::subscription_async_fn`]).
        pub fn subscription_async_fn<F, S>($($prefix)+ $this, field_name: impl Into<String>, f: F) -> $ret
        where
            F: for<'a> $crate::handler::AsyncCtxFn<'a>,
            for<'a> <F as $crate::handler::AsyncCtxFn<'a>>::Fut:
                std::future::Future<Output = Result<S, $crate::error::Error>> + Send,
            S: artemis_core::Stream + Send + 'static,
            S::Item: $crate::subscription::IntoEvent,
        {
            use $crate::builder::registrations::RegistrationSink as _;
            $this.record_built_subscribe(
                $crate::builder::Target::Root(artemis_parser::OperationType::Subscription),
                field_name.into(),
                $crate::handler::build_subscription_async_fn(f),
            );
            $this
        }

        /// Register a named
        /// `async fn(&EntityCtx<'_>, Representation) -> Result<T, Error>` as a
        /// per-representation entity resolver for entity type `type_name`
        /// (mirrors [`crate::ServerBuilder::entity_async_fn`]).
        pub fn entity_async_fn<F, T>($($prefix)+ $this, type_name: impl Into<String>, f: F) -> $ret
        where
            F: for<'a> $crate::handler::AsyncEntityCtxFn<'a>,
            for<'a> <F as $crate::handler::AsyncEntityCtxFn<'a>>::Fut:
                std::future::Future<Output = Result<T, $crate::error::Error>> + Send,
            T: $crate::local::IntoResolvedValue + Send + 'static,
        {
            use $crate::builder::registrations::RegistrationSink as _;
            $this.record_entity(
                type_name.into(),
                $crate::handler::build_entity_async_fn(f).make,
            );
            $this
        }
    };
    (owned, $target:ty) => {
        $crate::builder::registrations::impl_resolver_methods!(
            @define $target,
            prefix: (mut),
            self_var: self,
            ret: Self,
            include_primary: false
        );
    };
    (borrowed, $target:ty) => {
        $crate::builder::registrations::impl_resolver_methods!(
            @define $target,
            prefix: (&mut),
            self_var: self,
            ret: &mut Self,
            include_primary: true
        );
    };
}

pub(super) use impl_resolver_methods;
