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

/// Names the generated methods' docs link to. Intra-doc links resolve where the
/// macro is expanded, so each expanding module imports these.
#[cfg(doc)]
pub(super) mod doc_links {
    pub(crate) use artemis_core::incremental::ListStreamResolver;
    pub(crate) use artemis_core::{
        DetachedCoreFieldResolver, DetachedCoreFieldResolverAdapter, FieldResolver, ResolveContext,
        ResolveFuture, SubscriptionResolver, SyncFieldResolver, SyncFieldResolverAdapter,
        TypeResolver, Value,
    };
    pub(crate) use artemis_dataloader::DataLoader;
    pub(crate) use artemis_federation::EntityResolver;

    pub(crate) use crate::builder::{Requirements, ServerBuilder};
    pub(crate) use crate::context::Ctx;
    pub(crate) use crate::diagnostics::DiagnosticCode;
    pub(crate) use crate::local::IntoResolvedValue;
    pub(crate) use crate::representation::FromRepresentation;
    pub(crate) use crate::server::Server;
    pub(crate) use crate::subscription::IntoEvent;
    pub(crate) use crate::value::FromValue;
}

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

            /// Register a resolver for `type_name.field_name`: synchronous, async,
            /// fallible-setup async (`Result<Fut, Error>`), or (for list fields) a
            /// [`Stream`](crate::stream::Stream) of items for `@stream` and list
            /// collection.
            ///
            /// - **Synchronous** (`|ctx| Ok(value)`): runs with zero future boxing.
            /// - **Async** (`|ctx| async move { Ok(value) }`): runs on the executor's
            ///   zero-clone detached fast path.
            /// - **Fallible-setup async** (`|ctx| { let x = ctx.arg("x")?; Ok(async move { ... }) }`):
            ///   `?` works at the lookup site, setup errors short-circuit without
            ///   boxing, and valid calls stay on the detached fast path.
            /// - **List stream** (`|ctx| Ok(stream::iter(...))` or async setup
            ///   returning a stream): with `@stream` items are sent as the stream
            ///   produces them; everywhere else the stream is collected into the list.
            ///
            /// ```
            /// # use artemis_server::{Server, Value};
            /// let server = Server::builder()
            ///     .sdl("type Query { greeting(name: String!): String! }")
            ///     .resolver("Query", "greeting", |ctx| {
            ///         let name: String = ctx.arg("name")?;
            ///         Ok(format!("Hello, {name}!"))
            ///     })
            ///     .build()
            ///     .unwrap();
            /// ```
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
            /// ([`IntoResolvedValue`]) or (for list fields) a
            /// [`Stream`](crate::stream::Stream) of items ([`IntoEvent`]).
            ///
            /// Unlike the closure form ([`resolver`](Self::resolver)), the future may
            /// borrow `&Ctx<'_>` (including [`Ctx::parent`], [`Ctx::arg_ref`],
            /// [`Ctx::data`], and [`Ctx::local`]) directly across `.await` without
            /// hoisting lookups into a synchronous setup phase. It adapts directly to
            /// [`crate::AsyncFieldResolver`] (or [`crate::AsyncStreamResolver`] for list
            /// streams) with zero extra boxing or dynamic dispatch beyond that path.
            ///
            /// Borrowing `&Ctx<'_>` across `.await` routes through
            /// [`artemis_core::FieldResolver::resolve_owned`] (moving an
            /// [`artemis_core::OwnedResolveContext`] into the boxed future) rather than
            /// the detached fast path (`resolve_detached_borrowed`). For hot non-root
            /// fields — especially on dynamic `Value::Object` parents (which must be
            /// cloned) or typed parents with non-`Copy` sibling fields — the detached
            /// closure form ([`resolver`](Self::resolver)) or
            /// [`crate::DetachedFieldResolver`] remains faster and allocates less.
            ///
            /// ```
            /// # use artemis_server::{Ctx, Error, Server};
            /// async fn greeting(ctx: &Ctx<'_>) -> Result<String, Error> {
            ///     let name = ctx.arg_ref::<&str>("name")?;
            ///     std::future::ready(()).await;
            ///     Ok(format!("Hello, {name}!"))
            /// }
            ///
            /// let server = Server::builder()
            ///     .sdl("type Query { greeting(name: String!): String! }")
            ///     .resolver_async_fn("Query", "greeting", greeting)
            ///     .build()
            ///     .unwrap();
            /// ```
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

            /// Register a trait-based field resolver for `type_name.field_name`: any
            /// `artemis-core` [`FieldResolver`], [`crate::AsyncFieldResolver`] (whose
            /// future may borrow `&self` and `&Ctx<'_>` across `.await`), or
            /// [`crate::DetachedFieldResolver`] (zero-clone detached fast path).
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

            /// Register a synchronous field resolver closure for `type_name.field_name`.
            ///
            /// This is the synchronous-only specialization of [`resolver`](Self::resolver):
            /// like `resolver`, the closure receives [`Ctx`] (giving typed arguments,
            /// typed parents, application/request data, and error mapping through the
            /// server's error policy) and returns `Result<T, Error>` for any
            /// [`IntoResolvedValue`]. It runs with zero future boxing on the executor's
            /// `resolve_detached` / `resolve_detached_borrowed` fast path.
            ///
            /// For struct-based synchronous resolvers operating directly on
            /// `artemis-core`'s [`ResolveContext`] and returning
            /// `Result<Value, FieldError>`, use
            /// [`sync_resolver_impl`](Self::sync_resolver_impl) with
            /// [`SyncFieldResolver`].
            ///
            /// ```
            /// # use artemis_server::Server;
            /// let server = Server::builder()
            ///     .sdl("type Query { greeting(name: String!): String! }")
            ///     .sync_resolver("Query", "greeting", |ctx| {
            ///         let name: String = ctx.arg("name")?;
            ///         Ok(format!("Hello, {name}!"))
            ///     })
            ///     .build()
            ///     .unwrap();
            /// ```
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

            /// Register a synchronous trait-based field resolver ([`SyncFieldResolver`])
            /// for `type_name.field_name`.
            ///
            /// Like the `artemis-core` [`FieldResolver`] path of
            /// [`resolver_impl`](Self::resolver_impl),
            /// [`SyncFieldResolver::resolve_sync`] receives [`ResolveContext`] directly
            /// and returns `Result<Value, FieldError>` without going through [`Ctx`] or
            /// the server's error-mapping layer. The resolver is wrapped in
            /// [`SyncFieldResolverAdapter`] so it automatically participates in the
            /// executor's `resolve_detached` fast path without boxing a future.
            ///
            /// Pass an owned value, or an `Arc<R>` / `Arc<dyn SyncFieldResolver>` to
            /// share a single resolver instance across multiple fields without cloning
            /// its state.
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

            /// Register a detached core field resolver ([`DetachedCoreFieldResolver`])
            /// for `type_name.field_name`.
            ///
            /// Like [`sync_resolver_impl`](Self::sync_resolver_impl) and the
            /// `artemis-core` [`FieldResolver`] path of
            /// [`resolver_impl`](Self::resolver_impl),
            /// [`DetachedCoreFieldResolver::resolve_detached`] receives
            /// [`ResolveContext`] directly and returns [`ResolveFuture`] without going
            /// through [`Ctx`] or the server's error-mapping layer. It may return
            /// [`ResolveFuture::ready`] on synchronous hits (avoiding future boxing) or
            /// [`ResolveFuture::pending`] for async I/O. The resolver is wrapped in
            /// [`DetachedCoreFieldResolverAdapter`] so it always participates in the
            /// executor's `resolve_detached_borrowed` fast path, avoiding parent
            /// [`Value`] clones and extra wrapper futures across sibling fields and
            /// lists.
            ///
            /// Pass an owned value, or an `Arc<R>` / `Arc<dyn DetachedCoreFieldResolver>`
            /// to share a single resolver instance across multiple fields without
            /// cloning its state.
            ///
            /// For higher-level resolvers that want [`Ctx`] (typed arguments, loaders,
            /// and server error mapping), implement [`crate::DetachedFieldResolver`]
            /// and register it with [`resolver_impl`](Self::resolver_impl).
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

            /// Register a resolver on the mutation root type: synchronous, async,
            /// fallible-setup async, or a stream for a list field (see
            /// [`resolver`](Self::resolver)). Mutation root fields run one after
            /// another, in document order.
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
            /// [`resolver_async_fn`](Self::resolver_async_fn)). Mutation root fields
            /// run one after another, in document order.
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
            /// `field_name` (synchronous, async, or fallible-setup async): it creates
            /// the field's source stream for each subscription (the graphql-java
            /// `DataFetcher` returning a `Publisher`). Every item the stream yields is
            /// one event: by default the event is the field's value, executed with the
            /// operation's selection set like a query result (register
            /// [`subscription_event`](Self::subscription_event) to map it first).
            ///
            /// The stream is any `Stream` whose items are values ([`IntoResolvedValue`],
            /// including any [`crate::IntoValue`] or [`crate::WithLocal`]) or
            /// `Result<T, E>` with `E: Into<Error>`: an `Err` item ends the
            /// subscription with one response carrying the (mapped) error. An `Err`
            /// from the closure is a request error: the subscription does not start.
            /// Errors in both places go through the server's error mapping and
            /// masking.
            ///
            /// The [`Ctx`] is the subscription's: arguments, application and request
            /// data, and a dataloader scope for loads made while subscribing. A
            /// loader taken from it may be moved into the returned stream: its loads
            /// are dispatched while the stream waits for its next event, and cached
            /// for the whole subscription. Each event is then executed with fresh
            /// dataloaders (see [`Server::subscribe`]): load per-event data in the
            /// selection's resolvers or in
            /// [`subscription_event`](Self::subscription_event). Errors reported
            /// through [`Ctx::report_error_at`] while subscribing are discarded when
            /// the closure returns a stream (a subscription either starts or fails
            /// with a request error; return `Err` to refuse it).
            ///
            /// Every root subscription field needs one of these (checked at startup
            /// unless [`Requirements::root_fields`] is turned off; without
            /// one a subscription to the field is a request error); a field resolver
            /// on a root subscription field is a startup error.
            ///
            /// ```
            /// use artemis_server::{Server, stream};
            ///
            /// let server = Server::builder()
            ///     .sdl("type Query { ok: Boolean } type Subscription { ticks(count: Int!): Int! }")
            ///     .query("ok", |_| Ok(true))
            ///     .subscription("ticks", |ctx| {
            ///         let count: i64 = ctx.arg("count")?;
            ///         Ok(stream::iter(0..count))
            ///     })
            ///     .build()
            ///     .unwrap();
            /// ```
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
            /// `field_name` (synchronous, async, or fallible-setup async): it maps
            /// each source event (its [`Ctx::parent_value`]) to the field's value, with the
            /// field's arguments and the event's dataloaders. Errors are field errors
            /// of that event's response (the subscription goes on). Requires a
            /// subscribe resolver for the field
            /// ([`subscription`](Self::subscription)).
            ///
            /// ```
            /// use artemis_server::{Server, Value, stream};
            ///
            /// let server = Server::builder()
            ///     .sdl("type Query { ok: Boolean } type Subscription { greetings: String! }")
            ///     .query("ok", |_| Ok(true))
            ///     .subscription("greetings", |_| Ok(stream::iter(["Ada", "Grace"])))
            ///     .subscription_event("greetings", |ctx| {
            ///         let name = ctx.parent_value().as_str().unwrap_or_default();
            ///         Ok(format!("Hello, {name}!"))
            ///     })
            ///     .build()
            ///     .unwrap();
            /// ```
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
            /// optional event resolver of root subscription field `field_name` (see
            /// [`subscription_event`](Self::subscription_event)). The future may
            /// borrow `&Ctx<'_>` (including [`Ctx::parent_value`] and arguments)
            /// across `.await`.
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
            /// Option<concrete type name>` as a type resolver for an interface or
            /// union. Without one, the concrete type is read from the value's
            /// `__typename` field.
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

            /// Register a [`TypeResolver`] implementation for an interface or union.
            /// Without one, the concrete type is read from the value's `__typename`
            /// field.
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

            /// Register a fallback closure `(value, abstract_type, request_data) ->
            /// Option<concrete type name>` used for any interface or union without an
            /// explicit per-type resolver (or whose per-type resolver returns `None`).
            ///
            /// Explicit per-type registrations always take precedence over the default
            /// type resolver; returning `None` falls back to the built-in `__typename`
            /// / [`artemis_core::TypedObject::type_name`] lookup. In federated
            /// subgraphs, the synthetic `_Entity` union is exempt unless an explicit
            /// per-type `"_Entity"` resolver is registered. Registering more than one
            /// default fails [`ServerBuilder::build`] with
            /// [`DiagnosticCode::DuplicateTypeResolver`].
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

            /// Register a fallback [`TypeResolver`] implementation used for any
            /// interface or union without an explicit per-type resolver (or whose
            /// per-type resolver returns `None`).
            ///
            /// Explicit per-type registrations always take precedence over the default
            /// type resolver; returning `None` falls back to the built-in `__typename`
            /// / [`artemis_core::TypedObject::type_name`] lookup. In federated
            /// subgraphs, the synthetic `_Entity` union is exempt unless an explicit
            /// per-type `"_Entity"` resolver is registered. Registering more than one
            /// default fails [`ServerBuilder::build`] with
            /// [`DiagnosticCode::DuplicateTypeResolver`].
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
            /// (`Result<Fut, Error>`). Return `Ok(Value::Null)` (or `Ok(None)`) for an
            /// entity that does not exist.
            ///
            /// For async resolvers, the futures of one batch run concurrently so
            /// dataloader loads they make are dispatched together, and fallible-setup
            /// errors short-circuit without boxing a future.
            ///
            /// ```
            /// # use artemis_server::{Server, Value};
            /// let server = Server::builder()
            ///     .sdl(r#"
            ///         extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            ///         type Query { ping: Boolean }
            ///         type User @key(fields: "id") { id: ID! name: String! }
            ///     "#)
            ///     .query("ping", |_ctx| Ok(true))
            ///     .entity("User", |_ctx, rep| {
            ///         let id = rep.get("id").and_then(Value::as_str).map(str::to_owned);
            ///         async move {
            ///             Ok(id.map(|id| Value::object([("id", Value::from(id.as_str())), ("name", Value::from("Ada"))])))
            ///         }
            ///     })
            ///     .build()
            ///     .unwrap();
            /// ```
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

            /// Register a typed per-representation entity resolver for entity type
            /// `type_name`: synchronous, async, or fallible-setup async
            /// (`Result<Fut, Error>`).
            ///
            /// Each representation is deserialized into `K` via
            /// [`FromRepresentation`] before invoking `f`; malformed or missing fields
            /// fail only that entity slot with `BAD_USER_INPUT` without affecting
            /// sibling entities in the same `_entities` batch.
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

            /// Register a named `async fn(&EntityCtx<'_>, K) -> Result<T, Error>` as a
            /// typed per-representation entity resolver for entity type `type_name`.
            ///
            /// Each representation is deserialized into `K` via
            /// [`FromRepresentation`] before invoking `f`; futures in a batch run
            /// concurrently and may borrow `&EntityCtx<'_>` across `.await`.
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

            /// Register a trait-based entity resolver for entity type `type_name`: any
            /// `artemis-federation` [`EntityResolver`] (receiving every representation
            /// of the type in a request as one batch) or [`crate::AsyncEntityResolver`]
            /// (per-representation `async fn` borrowing `&self` and `&EntityCtx<'_>`).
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

            /// Register one shared trait-based entity resolver (any
            /// `artemis-federation` [`EntityResolver`] or
            /// [`crate::AsyncEntityResolver`]) for every entity type in `types`.
            ///
            /// The resolver is instantiated once and shared by `Arc` across all listed
            /// entity types; registering the same type twice fails
            /// [`ServerBuilder::build`] with [`DiagnosticCode::DuplicateEntityResolver`].
            /// An empty `types` registers nothing.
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

            /// Register a fallback default entity resolver (any `artemis-federation`
            /// [`EntityResolver`] or [`crate::AsyncEntityResolver`]) used for any
            /// resolvable entity type without an explicit per-type registration.
            ///
            /// Explicit registrations always take precedence over the default resolver,
            /// and a registered default satisfies [`Requirements::entity_resolvers`].
            /// Registering more than one default fails [`ServerBuilder::build`] with
            /// [`DiagnosticCode::DuplicateEntityResolver`].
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

            /// Register an async batch entity resolver: one call per request with
            /// every representation of the type, returning one result per
            /// representation in the same order.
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
            /// as an async batch entity resolver: one call per request with every
            /// representation of `type_name`, whose future may borrow `&EntityCtx<'_>`
            /// across `.await`.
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
            ///
            /// Each representation is parsed before `f` runs: invalid representations
            /// fail their own `_entities` slot with `BAD_USER_INPUT` without failing
            /// valid siblings in the same batch (and `f` is skipped entirely when
            /// every representation fails to parse).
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
            /// as a typed async batch entity resolver whose future may borrow
            /// `&EntityCtx<'_>` across `.await`.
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

            /// Back entity type `type_name` with this request's `DataLoader<L>`
            /// (which must be registered with [`ServerBuilder::loader`]), extracting
            /// `key_field` from each representation via [`FromValue`].
            ///
            /// `key_field` must be part of a resolvable `@key` of `type_name` in the
            /// SDL (checked at [`ServerBuilder::build`]). The batch goes through one
            /// [`DataLoader::load_many_ordered`], and keys the batch loader does not
            /// return resolve to `null`. A representation missing `key_field` or
            /// carrying a value of the wrong type fails with a per-item
            /// `BAD_USER_INPUT` error.
            ///
            /// With a [`TryLoader`](artemis_dataloader::TryLoader) or
            /// [`TryPositional`](artemis_dataloader::TryPositional) loader, keys are
            /// loaded individually (still in one batch) and a failed key fails only its
            /// own entities; an error from any other loader fails the whole batch.
            ///
            /// For compound keys or custom conversions, use
            /// [`ServerBuilder::entity_loader_with_key`].
            ///
            /// ```
            /// # use std::collections::HashMap;
            /// # use std::future::Future;
            /// # use artemis_dataloader::BatchLoader;
            /// # use artemis_server::{Server, Value};
            /// # #[derive(Clone)]
            /// # struct ProductLoader;
            /// # impl BatchLoader for ProductLoader {
            /// #     type Key = String;
            /// #     type Value = Value;
            /// #     type Error = std::convert::Infallible;
            /// #     fn load_batch(&self, keys: &[String]) -> impl Future<Output = Result<HashMap<String, Value>, Self::Error>> + Send {
            /// #         std::future::ready(Ok(keys.iter().map(|k| (k.clone(), Value::object([("sku", Value::from(k.as_str()))]))).collect()))
            /// #     }
            /// # }
            /// let server = Server::builder()
            ///     .sdl(r#"
            ///         extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            ///         type Query { ping: Boolean }
            ///         type Product @key(fields: "sku") { sku: ID! }
            ///     "#)
            ///     .loader(ProductLoader)
            ///     .query("ping", |_ctx| Ok(true))
            ///     .entity_loader::<ProductLoader>("Product", "sku")
            ///     .build()
            ///     .unwrap();
            /// ```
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
            ///
            /// Use this for compound keys, multi-`@key` entities, or custom key
            /// conversions; for a single key field convertible via [`FromValue`],
            /// prefer [`ServerBuilder::entity_loader`]. The batch goes through one
            /// [`DataLoader::load_many_ordered`], keys the batch loader does not return
            /// resolve to `null`, and a representation `key` returns `None` for fails
            /// with `BAD_USER_INPUT`.
            ///
            /// ```ignore
            /// builder.entity_loader_with_key::<ProductLoader>("Product", |rep| {
            ///     let sku = rep.get("sku")?.as_str()?.to_owned();
            ///     let package = rep.get("package")?.as_str()?.to_owned();
            ///     Some((sku, package))
            /// })
            /// ```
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

            /// Like [`ServerBuilder::entity_loader`], with the loader registered
            /// under `loader_name`.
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

            /// Like [`ServerBuilder::entity_loader_with_key`], with the loader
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
            /// [`FromRepresentation`].
            ///
            /// Invalid or missing fields produce structured per-item `BAD_USER_INPUT`
            /// errors without breaking sibling entities in the same `_entities` batch.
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

            /// Like [`ServerBuilder::entity_loader_typed`], with the loader registered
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
            /// `Result<L::Key, Error>` so structured `BAD_USER_INPUT` errors are
            /// preserved per item.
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

            /// Like [`ServerBuilder::entity_loader_try_with_key`], with the loader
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

            /// Resolve entity type `type_name` to its representation itself: for
            /// entities whose fields all come from the representation or from field
            /// resolvers on the type (which receive the representation as parent).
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
