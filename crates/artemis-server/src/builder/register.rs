//! Resolver, subscription, scalar, directive, entity, and dataloader
//! registration methods on [`ServerBuilder`].

use std::sync::Arc;

use artemis_core::{RequestData, ScalarCoercer, SchemaBuilder, Value};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderConfig, LoaderObserver, TryBatchLoader};

#[cfg(doc)]
use crate::context::Ctx;
use crate::context::LoaderContext;
#[cfg(doc)]
use crate::diagnostics::DiagnosticCode;
use crate::directive::DirectiveWiring;
use crate::error::Error;
use crate::loaders::LoaderFactory;
use crate::scalar::FnScalar;

#[cfg(doc)]
use super::Requirements;
use super::registrations::impl_resolver_methods;
use super::{ScalarRegistration, ScalarRegistrationMode, ServerBuilder};

impl_resolver_methods!(owned, ServerBuilder);

impl ServerBuilder {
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
    /// converts client input. Return [`Error::new`] for invalid input — the
    /// message reaches the client.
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
