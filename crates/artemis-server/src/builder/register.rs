//! Resolver, subscription, scalar, directive, entity, and dataloader
//! registration methods on [`ServerBuilder`].

use std::future::Future;
use std::marker::PhantomData;
use std::sync::{Arc, OnceLock};

use artemis_core::{
    DetachedCoreFieldResolver, DetachedCoreFieldResolverAdapter, FnTypeResolver, RequestData,
    ResolverRegistry, ScalarCoercer, SchemaBuilder, SyncFieldResolver, SyncFieldResolverAdapter,
    TypeResolver, Value,
};
#[cfg(doc)]
use artemis_core::{
    FieldResolver, ResolveContext, ResolveFuture, SubscriptionResolver,
    incremental::ListStreamResolver,
};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderConfig, LoaderObserver, TryBatchLoader};
use artemis_federation::{EntityResolver, Representation, RepresentationEntityResolver};
use artemis_parser::OperationType;

use crate::context::{Ctx, EntityCtx, LoaderContext, Shared};
#[cfg(doc)]
use crate::diagnostics::DiagnosticCode;
use crate::directive::DirectiveWiring;
use crate::entity::{
    BorrowingEntityBatchAsyncFn, BorrowingEntityBatchTypedAsyncFn, EntityBatchFn,
    EntityBatchTypedFn, FieldKey, TryKeyFn, TypedKey,
};
use crate::error::Error;
use crate::handler::{
    AsyncCtxFn, AsyncEntityBatchCtxFn, AsyncTypedEntityBatchCtxFn, AsyncTypedEntityCtxFn,
    EntityOutput, EventOutput, FieldItem, FieldOutput, IntoEntityResolver, IntoFieldResolver,
    IntoListStreamResolver, IntoSubscriptionResolver, SubscriptionOutput, TypedEntityOutput,
    build_entity_typed_async_fn, build_subscription_event_async_fn, marker,
};
use crate::loaders::LoaderFactory;
use crate::local::IntoResolvedValue;
use crate::representation::FromRepresentation;
use crate::scalar::FnScalar;
#[cfg(doc)]
use crate::server::Server;
#[cfg(doc)]
use crate::subscription::IntoEvent;
use crate::value::FromValue;

#[cfg(doc)]
use super::Requirements;
use super::{
    EntityFactory, EntityMake, EntityRegistration, FieldKind, FieldRegistration,
    LoaderEntityFactory, Make, MultiEntityRegistration, PlainEntity, ScalarRegistration,
    ScalarRegistrationMode, ServerBuilder, SubscribeRegistration, Target,
};

impl ServerBuilder {
    // ------------------------------------------------------------------
    // Field resolvers
    // ------------------------------------------------------------------

    pub(super) fn push_built_field(
        mut self,
        target: Target,
        field: impl Into<String>,
        built: marker::BuiltField,
    ) -> Self {
        self.fields.push(FieldRegistration {
            target,
            field: field.into(),
            kind: built.kind,
            make: built.make,
        });
        self
    }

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
        self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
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
        self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
    where
        F: for<'a> AsyncCtxFn<'a>,
        for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<T, Error>> + Send,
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
    /// `artemis-core` [`FieldResolver`], [`crate::AsyncFieldResolver`] (whose
    /// future may borrow `&self` and `&Ctx<'_>` across `.await`), or
    /// [`crate::DetachedFieldResolver`] (zero-clone detached fast path).
    pub fn resolver_impl<R, M>(
        self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: R,
    ) -> Self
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
        self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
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
        self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl SyncFieldResolver + 'static,
    ) -> Self {
        self.push_built_field(
            Target::Type(type_name.into()),
            field_name,
            marker::BuiltField {
                kind: FieldKind::Resolver,
                make: Make::FieldReady(Arc::new(SyncFieldResolverAdapter(resolver))),
            },
        )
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
        self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl DetachedCoreFieldResolver + 'static,
    ) -> Self {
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
    /// [`crate::AsyncStreamResolver`].
    pub fn list_stream_impl<R, M>(
        self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: R,
    ) -> Self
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

    /// Register a trait-based field resolver on the query root type (whatever
    /// it is named): any `artemis-core` [`FieldResolver`],
    /// [`crate::AsyncFieldResolver`], or [`crate::DetachedFieldResolver`].
    pub fn query_impl<R, M>(self, field_name: impl Into<String>, resolver: R) -> Self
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

    /// Register a resolver on the mutation root type: synchronous, async,
    /// fallible-setup async, or a stream for a list field (see
    /// [`resolver`](Self::resolver)). Mutation root fields run one after
    /// another, in document order.
    pub fn mutation<F, Out, M>(self, field_name: impl Into<String>, f: F) -> Self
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
    /// mutation root type (value or list stream; see
    /// [`resolver_async_fn`](Self::resolver_async_fn)). Mutation root fields
    /// run one after another, in document order.
    pub fn mutation_async_fn<F, T, M>(self, field_name: impl Into<String>, f: F) -> Self
    where
        F: for<'a> AsyncCtxFn<'a>,
        for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<T, Error>> + Send,
        M: marker::Sealed,
        T: FieldItem<M>,
    {
        self.push_built_field(
            Target::Root(OperationType::Mutation),
            field_name,
            T::build_borrowing_async(f, marker::Token(())),
        )
    }

    /// Register a trait-based field resolver on the mutation root type
    /// (whatever it is named): any `artemis-core` [`FieldResolver`],
    /// [`crate::AsyncFieldResolver`], or [`crate::DetachedFieldResolver`].
    pub fn mutation_impl<R, M>(self, field_name: impl Into<String>, resolver: R) -> Self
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

    pub(super) fn push_built_subscribe_resolver(
        mut self,
        target: Target,
        field: impl Into<String>,
        built: marker::BuiltSubscribeResolver,
    ) -> Self {
        self.subscribe_resolvers.push(SubscribeRegistration {
            target,
            field: field.into(),
            make: built.make,
        });
        self
    }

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
    pub fn subscription<F, Out, M>(self, field_name: impl Into<String>, f: F) -> Self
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

    /// Register a trait-based subscribe resolver on the subscription root type
    /// (whatever it is named): any `artemis-core` [`SubscriptionResolver`] or
    /// [`crate::AsyncStreamResolver`].
    pub fn subscription_impl<R, M>(self, field_name: impl Into<String>, resolver: R) -> Self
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
    pub fn subscription_event<F, Out, M>(self, field_name: impl Into<String>, f: F) -> Self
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
    /// optional event resolver of root subscription field `field_name` (see
    /// [`subscription_event`](Self::subscription_event)). The future may
    /// borrow `&Ctx<'_>` (including [`Ctx::parent_value`] and arguments)
    /// across `.await`.
    pub fn subscription_event_async_fn<F, T>(self, field_name: impl Into<String>, f: F) -> Self
    where
        F: for<'a> AsyncCtxFn<'a>,
        for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<T, Error>> + Send,
        T: IntoResolvedValue + 'static,
    {
        self.push_built_field(
            Target::Root(OperationType::Subscription),
            field_name,
            build_subscription_event_async_fn(f),
        )
    }

    /// Register a trait-based event resolver for root subscription field
    /// `field_name`: any `artemis-core` [`FieldResolver`],
    /// [`crate::AsyncFieldResolver`], or [`crate::DetachedFieldResolver`].
    pub fn subscription_event_impl<R, M>(self, field_name: impl Into<String>, resolver: R) -> Self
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

    /// Declare that `type_name.field_name` is served by the default
    /// property resolver, satisfying [`Requirements`] for it.
    pub fn property_field(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
    ) -> Self {
        self.defaults
            .push((Target::Type(type_name.into()), field_name.into()));
        self
    }

    /// Register a closure `(value, abstract_type, request_data) ->
    /// Option<concrete type name>` as a type resolver for an interface or
    /// union. Without one, the concrete type is read from the value's
    /// `__typename` field.
    pub fn type_resolver<F>(self, abstract_type: impl Into<String>, f: F) -> Self
    where
        F: Fn(&Value, &str, &RequestData) -> Option<String> + Send + Sync + 'static,
    {
        self.type_resolver_impl(abstract_type, FnTypeResolver(f))
    }

    /// Register a [`TypeResolver`] implementation for an interface or union.
    /// Without one, the concrete type is read from the value's `__typename`
    /// field.
    pub fn type_resolver_impl(
        mut self,
        abstract_type: impl Into<String>,
        resolver: impl TypeResolver + 'static,
    ) -> Self {
        let name = abstract_type.into();
        let registered = name.clone();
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
    /// explicit per-type resolver (or whose per-type resolver returns `None`).
    ///
    /// Explicit per-type registrations always take precedence over the default
    /// type resolver; returning `None` falls back to the built-in `__typename`
    /// / [`artemis_core::TypedObject::type_name`] lookup. In federated
    /// subgraphs, the synthetic `_Entity` union is exempt unless an explicit
    /// per-type `"_Entity"` resolver is registered. Registering more than one
    /// default fails [`ServerBuilder::build`] with
    /// [`DiagnosticCode::DuplicateTypeResolver`].
    pub fn default_type_resolver<F>(self, f: F) -> Self
    where
        F: Fn(&Value, &str, &RequestData) -> Option<String> + Send + Sync + 'static,
    {
        self.default_type_resolver_impl(FnTypeResolver(f))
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
    pub fn default_type_resolver_impl(mut self, resolver: impl TypeResolver + 'static) -> Self {
        self.default_type_resolvers
            .push(Box::new(move |registry: &mut ResolverRegistry| {
                registry.register_default_type_resolver_impl(resolver);
            }));
        self
    }

    // ------------------------------------------------------------------
    // Scalars and directives
    // ------------------------------------------------------------------

    fn register_scalar_fn<S, P>(
        mut self,
        name: impl Into<String>,
        mode: ScalarRegistrationMode,
        serialize: S,
        parse: P,
    ) -> Self
    where
        S: Fn(&Value) -> Result<Value, Error> + Send + Sync + 'static,
        P: Fn(&Value) -> Result<Value, Error> + Send + Sync + 'static,
    {
        let name = name.into();
        let registered = name.clone();
        self.scalars.push(ScalarRegistration {
            name,
            mode,
            install: Box::new(move |shared, builder: SchemaBuilder| {
                builder.scalar_coercer(
                    registered,
                    FnScalar {
                        serialize,
                        parse,
                        shared: Arc::clone(shared),
                    },
                )
            }),
        });
        self
    }

    fn register_scalar_impl(
        mut self,
        name: impl Into<String>,
        mode: ScalarRegistrationMode,
        coercer: impl ScalarCoercer + 'static,
    ) -> Self {
        let name = name.into();
        let registered = name.clone();
        self.scalars.push(ScalarRegistration {
            name,
            mode,
            install: Box::new(move |_, builder: SchemaBuilder| {
                builder.scalar_coercer(registered, coercer)
            }),
        });
        self
    }

    /// Register custom scalar `name` from two closures: `serialize` turns
    /// a resolver's value into the wire value; `parse` validates and
    /// converts client input. Return [`Error::new`] for invalid input — its
    /// message and extensions reach the client.
    ///
    /// Fails [`ServerBuilder::build`] with [`DiagnosticCode::NotACustomScalar`]
    /// if the schema does not declare a custom scalar named `name`. For
    /// optional/platform scalar bundles that should only install when declared,
    /// use [`scalar_if_declared`](Self::scalar_if_declared).
    ///
    /// # Precedence and duplicates
    ///
    /// An explicit `scalar` / [`scalar_impl`](Self::scalar_impl) registration
    /// overrides a [`scalar_if_declared`](Self::scalar_if_declared) /
    /// [`scalar_impl_if_declared`](Self::scalar_impl_if_declared) registration
    /// for the same name regardless of registration order. Registering the same
    /// scalar twice with `scalar` / `scalar_impl` emits
    /// [`DiagnosticCode::DuplicateScalar`].
    pub fn scalar<S, P>(self, name: impl Into<String>, serialize: S, parse: P) -> Self
    where
        S: Fn(&Value) -> Result<Value, Error> + Send + Sync + 'static,
        P: Fn(&Value) -> Result<Value, Error> + Send + Sync + 'static,
    {
        self.register_scalar_fn(name, ScalarRegistrationMode::Required, serialize, parse)
    }

    /// Register a [`ScalarCoercer`] implementation for custom scalar `name`.
    ///
    /// Fails [`ServerBuilder::build`] with [`DiagnosticCode::NotACustomScalar`]
    /// if the schema does not declare a custom scalar named `name`. See
    /// [`scalar`](Self::scalar) for precedence against
    /// [`scalar_if_declared`](Self::scalar_if_declared) /
    /// [`scalar_impl_if_declared`](Self::scalar_impl_if_declared).
    pub fn scalar_impl(
        self,
        name: impl Into<String>,
        coercer: impl ScalarCoercer + 'static,
    ) -> Self {
        self.register_scalar_impl(name, ScalarRegistrationMode::Required, coercer)
    }

    /// Conditionally register custom scalar `name` from two closures
    /// (`serialize` and `parse`), installing it only if the schema declares
    /// `scalar <name>`.
    ///
    /// Intended for platform bootstrap libraries that bundle standard custom
    /// scalars (`DateTime`, `Decimal`, `JSON`, `URL`, etc.) without knowing in
    /// advance which scalars a given SDL or code-first schema declares:
    ///
    /// - If the schema declares `scalar <name>`, the scalar is installed
    ///   normally and satisfies [`Requirements::scalars`].
    /// - If the schema declares no type named `name`, the registration is
    ///   silently skipped without error.
    /// - Built-in scalars (`String`, `Int`, `Float`, `Boolean`, `ID`) and
    ///   non-scalar types of the same name (such as an object or enum) still
    ///   fail [`ServerBuilder::build`] with
    ///   [`DiagnosticCode::NotACustomScalar`].
    ///
    /// # Precedence and duplicates
    ///
    /// An explicit [`scalar`](Self::scalar) or [`scalar_impl`](Self::scalar_impl)
    /// registration for the same name overrides `scalar_if_declared` /
    /// [`scalar_impl_if_declared`](Self::scalar_impl_if_declared) regardless of
    /// registration order (and requires the scalar to be declared). Registering
    /// the same scalar name more than once with `scalar_if_declared` /
    /// `scalar_impl_if_declared` emits [`DiagnosticCode::DuplicateScalar`].
    pub fn scalar_if_declared<S, P>(self, name: impl Into<String>, serialize: S, parse: P) -> Self
    where
        S: Fn(&Value) -> Result<Value, Error> + Send + Sync + 'static,
        P: Fn(&Value) -> Result<Value, Error> + Send + Sync + 'static,
    {
        self.register_scalar_fn(name, ScalarRegistrationMode::IfDeclared, serialize, parse)
    }

    /// Conditionally register a [`ScalarCoercer`] implementation for custom
    /// scalar `name`, installing it only if the schema declares `scalar <name>`.
    ///
    /// Follows the same rules and precedence as
    /// [`scalar_if_declared`](Self::scalar_if_declared):
    ///
    /// - Absent type names are silently skipped; declared custom scalars are
    ///   installed normally and satisfy [`Requirements::scalars`].
    /// - Built-in scalars and non-scalar types of the same name still fail
    ///   with [`DiagnosticCode::NotACustomScalar`].
    /// - An explicit [`scalar`](Self::scalar) / [`scalar_impl`](Self::scalar_impl)
    ///   overrides this registration regardless of order; duplicate conditional
    ///   registrations for the same name emit
    ///   [`DiagnosticCode::DuplicateScalar`].
    pub fn scalar_impl_if_declared(
        self,
        name: impl Into<String>,
        coercer: impl ScalarCoercer + 'static,
    ) -> Self {
        self.register_scalar_impl(name, ScalarRegistrationMode::IfDeclared, coercer)
    }

    /// Register a [`DirectiveWiring`] for schema directive `@name` (without
    /// the `@`). The directive must be declared in the SDL.
    pub fn directive(mut self, name: impl Into<String>, wiring: impl DirectiveWiring) -> Self {
        self.directives.push((name.into(), Arc::new(wiring)));
        self
    }

    // ------------------------------------------------------------------
    // Federation entities
    // ------------------------------------------------------------------

    fn push_entity(mut self, type_name: impl Into<String>, make: Box<dyn EntityFactory>) -> Self {
        self.entities.push(EntityRegistration {
            type_name: type_name.into(),
            make: EntityMake::Factory(make),
        });
        self
    }

    fn push_plain_entity(
        self,
        type_name: impl Into<String>,
        make: impl FnOnce(&Arc<Shared>) -> Arc<dyn EntityResolver> + 'static,
    ) -> Self {
        self.push_entity(type_name, Box::new(PlainEntity(make)))
    }

    pub(super) fn push_built_entity(
        mut self,
        type_name: impl Into<String>,
        built: marker::BuiltEntity,
    ) -> Self {
        self.entities.push(EntityRegistration {
            type_name: type_name.into(),
            make: built.make,
        });
        self
    }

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
    pub fn entity<F, Out, M>(self, type_name: impl Into<String>, f: F) -> Self
    where
        F: Fn(EntityCtx<'_>, Representation) -> Out + Send + Sync + 'static,
        M: marker::Sealed,
        Out: EntityOutput<M>,
    {
        self.push_built_entity(type_name, Out::into_built(f, marker::Token(())))
    }

    /// Register a typed per-representation entity resolver for entity type
    /// `type_name`: synchronous, async, or fallible-setup async
    /// (`Result<Fut, Error>`).
    ///
    /// Each representation is deserialized into `K` via
    /// [`FromRepresentation`] before invoking `f`; malformed or missing fields
    /// fail only that entity slot with `BAD_USER_INPUT` without affecting
    /// sibling entities in the same `_entities` batch.
    pub fn entity_typed<K, F, Out, M>(self, type_name: impl Into<String>, f: F) -> Self
    where
        K: FromRepresentation + 'static,
        F: Fn(EntityCtx<'_>, K) -> Out + Send + Sync + 'static,
        M: marker::Sealed,
        Out: TypedEntityOutput<K, M>,
    {
        self.push_built_entity(type_name, Out::into_built(f, marker::Token(())))
    }

    /// Register a named `async fn(&EntityCtx<'_>, K) -> Result<T, Error>` as a
    /// typed per-representation entity resolver for entity type `type_name`.
    ///
    /// Each representation is deserialized into `K` via
    /// [`FromRepresentation`] before invoking `f`; futures in a batch run
    /// concurrently and may borrow `&EntityCtx<'_>` across `.await`.
    pub fn entity_typed_async_fn<K, F, T>(self, type_name: impl Into<String>, f: F) -> Self
    where
        K: FromRepresentation + Send + 'static,
        F: for<'a> AsyncTypedEntityCtxFn<'a, K>,
        for<'a> <F as AsyncTypedEntityCtxFn<'a, K>>::Fut: Future<Output = Result<T, Error>> + Send,
        T: IntoResolvedValue + Send + 'static,
    {
        self.push_built_entity(type_name, build_entity_typed_async_fn(f))
    }

    /// Register a trait-based entity resolver for entity type `type_name`: any
    /// `artemis-federation` [`EntityResolver`] (receiving every representation
    /// of the type in a request as one batch) or [`crate::AsyncEntityResolver`]
    /// (per-representation `async fn` borrowing `&self` and `&EntityCtx<'_>`).
    pub fn entity_impl<R, M>(self, type_name: impl Into<String>, resolver: R) -> Self
    where
        M: marker::Sealed,
        R: IntoEntityResolver<M>,
    {
        self.push_built_entity(type_name, resolver.into_built(marker::Token(())))
    }

    /// Register one shared trait-based entity resolver (any
    /// `artemis-federation` [`EntityResolver`] or
    /// [`crate::AsyncEntityResolver`]) for every entity type in `types`.
    ///
    /// The resolver is instantiated once and shared by `Arc` across all listed
    /// entity types; registering the same type twice fails
    /// [`ServerBuilder::build`] with [`DiagnosticCode::DuplicateEntityResolver`].
    /// An empty `types` registers nothing.
    pub fn entity_resolver_for_types<I, S, R, M>(mut self, types: I, resolver: R) -> Self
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
        self.multi_entities.push(MultiEntityRegistration {
            type_names,
            make: resolver.into_built(marker::Token(())).make,
        });
        self
    }

    /// Register a fallback default entity resolver (any `artemis-federation`
    /// [`EntityResolver`] or [`crate::AsyncEntityResolver`]) used for any
    /// resolvable entity type without an explicit per-type registration.
    ///
    /// Explicit registrations always take precedence over the default resolver,
    /// and a registered default satisfies [`Requirements::entity_resolvers`].
    /// Registering more than one default fails [`ServerBuilder::build`] with
    /// [`DiagnosticCode::DuplicateEntityResolver`].
    pub fn default_entity_resolver<R, M>(mut self, resolver: R) -> Self
    where
        M: marker::Sealed,
        R: IntoEntityResolver<M>,
    {
        self.default_entities
            .push(resolver.into_built(marker::Token(())).make);
        self
    }

    /// Register an async batch entity resolver: one call per request with
    /// every representation of the type, returning one result per
    /// representation in the same order.
    pub fn entity_batch<F, Fut, T>(self, type_name: impl Into<String>, f: F) -> Self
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
    /// as an async batch entity resolver: one call per request with every
    /// representation of `type_name`, whose future may borrow `&EntityCtx<'_>`
    /// across `.await`.
    pub fn entity_batch_async_fn<F, T>(self, type_name: impl Into<String>, f: F) -> Self
    where
        F: for<'a> AsyncEntityBatchCtxFn<'a>,
        for<'a> <F as AsyncEntityBatchCtxFn<'a>>::Fut:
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

    /// Register an async batch entity resolver receiving typed
    /// representations (`Vec<K>` where `K: FromRepresentation`).
    ///
    /// Each representation is parsed before `f` runs: invalid representations
    /// fail their own `_entities` slot with `BAD_USER_INPUT` without failing
    /// valid siblings in the same batch (and `f` is skipped entirely when
    /// every representation fails to parse).
    pub fn entity_batch_typed<K, F, Fut, T>(self, type_name: impl Into<String>, f: F) -> Self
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
    /// as a typed async batch entity resolver whose future may borrow
    /// `&EntityCtx<'_>` across `.await`.
    pub fn entity_batch_typed_async_fn<K, F, T>(self, type_name: impl Into<String>, f: F) -> Self
    where
        K: FromRepresentation + Send + 'static,
        F: for<'a> AsyncTypedEntityBatchCtxFn<'a, K>,
        for<'a> <F as AsyncTypedEntityBatchCtxFn<'a, K>>::Fut:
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
        self,
        type_name: impl Into<String>,
        key_field: impl Into<String>,
    ) -> Self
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
        self,
        type_name: impl Into<String>,
        key: impl Fn(&Representation) -> Option<L::Key> + Send + Sync + 'static,
    ) -> Self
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

    /// Like [`ServerBuilder::entity_loader`], with the loader registered
    /// under `loader_name`.
    pub fn entity_loader_named<L>(
        self,
        type_name: impl Into<String>,
        loader_name: impl Into<String>,
        key_field: impl Into<String>,
    ) -> Self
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

    /// Like [`ServerBuilder::entity_loader_with_key`], with the loader
    /// registered under `loader_name`.
    pub fn entity_loader_named_with_key<L>(
        self,
        type_name: impl Into<String>,
        loader_name: impl Into<String>,
        key: impl Fn(&Representation) -> Option<L::Key> + Send + Sync + 'static,
    ) -> Self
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
    /// deserializing each representation directly into `L::Key` via
    /// [`FromRepresentation`].
    ///
    /// Invalid or missing fields produce structured per-item `BAD_USER_INPUT`
    /// errors without breaking sibling entities in the same `_entities` batch.
    pub fn entity_loader_typed<L>(self, type_name: impl Into<String>) -> Self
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

    /// Like [`ServerBuilder::entity_loader_typed`], with the loader registered
    /// under `loader_name`.
    pub fn entity_loader_named_typed<L>(
        self,
        type_name: impl Into<String>,
        loader_name: impl Into<String>,
    ) -> Self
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
    /// `Result<L::Key, Error>` so structured `BAD_USER_INPUT` errors are
    /// preserved per item.
    pub fn entity_loader_try_with_key<L>(
        self,
        type_name: impl Into<String>,
        key: impl Fn(&Representation) -> Result<L::Key, Error> + Send + Sync + 'static,
    ) -> Self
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

    /// Like [`ServerBuilder::entity_loader_try_with_key`], with the loader
    /// registered under `loader_name`.
    pub fn entity_loader_named_try_with_key<L>(
        self,
        type_name: impl Into<String>,
        loader_name: impl Into<String>,
        key: impl Fn(&Representation) -> Result<L::Key, Error> + Send + Sync + 'static,
    ) -> Self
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

    /// Resolve entity type `type_name` to its representation itself: for
    /// entities whose fields all come from the representation or from field
    /// resolvers on the type (which receive the representation as parent).
    pub fn entity_from_representation(mut self, type_name: impl Into<String>) -> Self {
        static REP_RESOLVER: OnceLock<Arc<dyn EntityResolver>> = OnceLock::new();
        let resolver = REP_RESOLVER.get_or_init(|| Arc::new(RepresentationEntityResolver));
        self.entities.push(EntityRegistration {
            type_name: type_name.into(),
            make: EntityMake::Ready(Arc::clone(resolver)),
        });
        self
    }

    // ------------------------------------------------------------------
    // Dataloaders
    // ------------------------------------------------------------------

    /// Register a cloneable [`BatchLoader`] using
    /// [`BatchLoader::default_config`] (which defaults to
    /// [`LoaderConfig::new()`]): each request scope gets
    /// `DataLoader::new(batch_loader.clone())`, reached with
    /// [`Ctx::loader::<L>`](Ctx::loader). Batches are dispatched by the
    /// executor whenever the current level of resolvers has yielded, never by a
    /// timer.
    pub fn loader<L>(self, loader: L) -> Self
    where
        L: BatchLoader + Clone + 'static,
    {
        self.loader_factory(move || DataLoader::new(loader.clone()))
    }

    /// Register a cloneable [`BatchLoader`] with `config`, overriding
    /// [`BatchLoader::default_config`].
    pub fn loader_with_config<L>(self, loader: L, config: LoaderConfig) -> Self
    where
        L: BatchLoader + Clone + 'static,
    {
        self.loader_factory(move || DataLoader::with_config(loader.clone(), config.clone()))
    }

    /// Register a cloneable [`TryBatchLoader`] using
    /// [`TryBatchLoader::default_config`] (which defaults to
    /// [`LoaderConfig::new()`]): each request scope gets
    /// `DataLoader::from_try(loader.clone())`, reached with
    /// [`Ctx::loader_try::<L>`](Ctx::loader_try) or
    /// [`Ctx::loader::<TryLoader<L>>`](Ctx::loader).
    pub fn loader_try<L>(self, loader: L) -> Self
    where
        L: TryBatchLoader + Clone + 'static,
    {
        self.loader_factory(move || DataLoader::from_try(loader.clone()))
    }

    /// Register a cloneable [`TryBatchLoader`] with `config`, overriding
    /// [`TryBatchLoader::default_config`].
    pub fn loader_try_with_config<L>(self, loader: L, config: LoaderConfig) -> Self
    where
        L: TryBatchLoader + Clone + 'static,
    {
        self.loader_factory(move || {
            DataLoader::from_try_with_config(loader.clone(), config.clone())
        })
    }

    /// Register a [`TryBatchLoader`] whose factory receives a [`LoaderContext`]
    /// with both per-request [`RequestData`] and server-wide application data
    /// (request data shadows application data), reached with
    /// [`Ctx::loader_try::<L>`](Ctx::loader_try) or
    /// [`Ctx::loader::<TryLoader<L>>`](Ctx::loader).
    pub fn loader_try_factory_with_context<L, F>(self, factory: F) -> Self
    where
        L: TryBatchLoader + 'static,
        F: Fn(LoaderContext<'_>) -> L + Send + Sync + 'static,
    {
        self.loader_factory_with_context(move |ctx| DataLoader::from_try(factory(ctx)))
    }

    /// Register a named [`TryBatchLoader`] whose factory receives a
    /// [`LoaderContext`] (request data shadowing application data), reached
    /// with [`Ctx::loader_try_named`](Ctx::loader_try_named) or
    /// [`Ctx::loader_named::<TryLoader<L>>`](Ctx::loader_named).
    pub fn loader_try_factory_named_with_context<L, F>(
        self,
        name: impl Into<String>,
        factory: F,
    ) -> Self
    where
        L: TryBatchLoader + 'static,
        F: Fn(LoaderContext<'_>) -> L + Send + Sync + 'static,
    {
        self.loader_factory_named_with_context(name, move |ctx| DataLoader::from_try(factory(ctx)))
    }

    /// Attach a global [`LoaderObserver`] (owned, `Arc<O>`, or
    /// `Arc<dyn LoaderObserver>`) to every dataloader instantiated by this
    /// server.
    ///
    /// Calling this multiple times composes observers in registration order.
    /// Named loaders report their registered name unless overridden via
    /// [`DataLoader::with_name`].
    pub fn loader_observer(mut self, observer: impl LoaderObserver) -> Self {
        self.loader_observers.push(observer.into_shared());
        self
    }

    /// Register a per-request [`LoaderObserver`] factory evaluated once when a
    /// request scope initializes its dataloaders.
    ///
    /// Returning `None` skips observation for that request with zero clock
    /// reads or counting overhead. Returning `Some(observer)` attaches the
    /// observer to every server-registered loader in that request scope
    /// (composed with any global observers from [`Self::loader_observer`]).
    pub fn loader_observer_factory<F, O>(mut self, factory: F) -> Self
    where
        F: Fn(LoaderContext<'_>) -> Option<O> + Send + Sync + 'static,
        O: LoaderObserver,
    {
        self.loader_observer_factories.push(Box::new(move |ctx| {
            factory(ctx).map(LoaderObserver::into_shared)
        }));
        self
    }

    /// Register a [`DataLoader`] from a per-request factory closure: `factory`
    /// runs once per request scope and its loader is reached with
    /// [`Ctx::loader::<L>`](Ctx::loader).
    pub fn loader_factory<L, F>(self, factory: F) -> Self
    where
        L: BatchLoader + 'static,
        F: Fn() -> DataLoader<L> + Send + Sync + 'static,
    {
        self.loader_factory_with_data(move |_| factory())
    }

    /// Register a [`DataLoader`] whose factory sees the request's data (for
    /// loaders scoped to the caller, e.g. per tenant or per user).
    pub fn loader_factory_with_data<L, F>(mut self, factory: F) -> Self
    where
        L: BatchLoader + 'static,
        F: Fn(&RequestData) -> DataLoader<L> + Send + Sync + 'static,
    {
        self.loaders.push(LoaderFactory::typed(factory));
        self
    }

    /// Register a [`DataLoader`] whose factory receives a [`LoaderContext`]
    /// with both per-request [`RequestData`] and server-wide application data
    /// (request data shadows application data).
    pub fn loader_factory_with_context<L, F>(mut self, factory: F) -> Self
    where
        L: BatchLoader + 'static,
        F: Fn(LoaderContext<'_>) -> DataLoader<L> + Send + Sync + 'static,
    {
        self.loaders
            .push(LoaderFactory::typed_with_context(factory));
        self
    }

    /// Register a [`DataLoader`] under `name` (for several loaders sharing the
    /// same [`BatchLoader`] type), reached with [`Ctx::loader_named`].
    pub fn loader_factory_named<L, F>(self, name: impl Into<String>, factory: F) -> Self
    where
        L: BatchLoader + 'static,
        F: Fn() -> DataLoader<L> + Send + Sync + 'static,
    {
        self.loader_factory_named_with_data(name, move |_| factory())
    }

    /// Register a named [`DataLoader`] whose factory sees the request's
    /// [`RequestData`], reached with [`Ctx::loader_named`].
    pub fn loader_factory_named_with_data<L, F>(
        mut self,
        name: impl Into<String>,
        factory: F,
    ) -> Self
    where
        L: BatchLoader + 'static,
        F: Fn(&RequestData) -> DataLoader<L> + Send + Sync + 'static,
    {
        self.loaders
            .push(LoaderFactory::named(name.into(), factory));
        self
    }

    /// Register a named [`DataLoader`] whose factory receives a
    /// [`LoaderContext`] (request data shadowing application data), reached
    /// with [`Ctx::loader_named`].
    pub fn loader_factory_named_with_context<L, F>(
        mut self,
        name: impl Into<String>,
        factory: F,
    ) -> Self
    where
        L: BatchLoader + 'static,
        F: Fn(LoaderContext<'_>) -> DataLoader<L> + Send + Sync + 'static,
    {
        self.loaders
            .push(LoaderFactory::named_with_context(name.into(), factory));
        self
    }
}
