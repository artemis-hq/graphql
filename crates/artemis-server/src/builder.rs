//! [`ServerBuilder`]: SDL, registrations, and startup verification.

use std::any::{TypeId, type_name};
use std::collections::{HashMap, HashSet};
use std::error::Error as StdError;
use std::fmt::Write as _;
use std::future::Future;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use artemis_core::incremental::ListStreamResolver;
use artemis_core::{
    ApqConfig, CACHE_CONTROL_DIRECTIVE_NAME, CACHE_CONTROL_DIRECTIVE_SDL,
    CacheControlInstrumentation, CacheControlOptions, DEFAULT_MAX_DEPTH, DEFAULT_PARSE_OPTIONS,
    DocumentCache, DocumentCacheConfig, FieldResolver, FnTypeResolver, Instrumentation,
    ParseOptions, PersistedOperations, RequestData, ResolveContext, ResolveFuture,
    ResolverRegistry, ScalarCoercer, Schema, SchemaBuilder, Stream, SubscriptionResolver, Timer,
    TrustedOperationsConfig, TypeDef, TypeResolver, Value, is_builtin_scalar,
    is_introspection_type,
};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderConfig};
use artemis_federation::{
    EntityResolver, FederatedTracingInstrumentation, FederatedTracingOptions, FederationDirective,
    FederationError, FieldSetSelection, Representation, RepresentationEntityResolver,
    SubgraphBuilder, SubgraphMetadata, TransformedSubgraph,
};
use artemis_parser::{self as ast, OperationType};

use crate::context::{AppData, Ctx, EntityCtx, Shared};
use crate::diagnostics::{BuildError, Diagnostic, DiagnosticCode, hint};
use crate::directive::{DirectiveSite, DirectiveTarget, DirectiveWiring};
use crate::entity::{
    BorrowingEntityBatchAsyncFn, EntityBatchFn, EntityKey, FieldKey, LoaderEntity,
};
use crate::error::{
    Error, ErrorPolicy, InternalErrorHook, RegisteredMapper, ToFieldError, mapper_for,
};
use crate::handler::{
    AsyncCtxFn, AsyncEntityBatchCtxFn, AsyncEntityCtxFn, EntityOutput, EventOutput, FieldItem,
    FieldOutput, IntoEntityResolver, IntoFieldResolver, IntoListStreamResolver,
    IntoSubscriptionResolver, SubscriptionOutput, build_entity_async_fn,
    build_subscription_async_fn, build_subscription_event_async_fn, marker,
};
use crate::lifecycle::{
    BuildEvent, Detection, DirectiveKnowledge, Federation, Stage, builtin_directives,
    decide_federation, transition,
};
use crate::loaders::{LoaderFactory, LoaderKey, LoaderLookup, LoaderType};
use crate::local::IntoResolvedValue;
use crate::pipeline::{
    PersistedDecision, PersistedHooks, TrustedSetting, UserHooks, assemble, decide_persisted,
};
use crate::registration::Registration;
use crate::resolver::PropertyResolver;
use crate::scalar::FnScalar;
use crate::sdl::{FnvBuildHasher, Kind, SchemaIndex, SdlSource, read_path};
use crate::server::{BuiltSchema, FederationInfo, INST_STRIPES, Server, ServerInner};
use crate::subscription::IntoEvent;
use crate::value::FromValue;

/// Whether the server builds a federation subgraph.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FederationMode {
    /// A subgraph if the SDL links the federation spec
    /// (`@link(url: "https://specs.apollo.dev/federation/v2.x")`, under
    /// whatever name the link directive has) or uses `@key` / `@extends`
    /// (federation v1); a plain GraphQL schema otherwise. While a source
    /// fails to load or parse this is undecided, and checks that depend on
    /// it are skipped.
    #[default]
    Auto,
    /// Always a federation subgraph (a schema without a federation `@link`
    /// is a federation v1 subgraph).
    Enabled,
    /// Always a plain GraphQL schema.
    Off,
}

/// Which fields must have a resolver, checked at startup.
///
/// A field without a registered resolver is served by the default property
/// resolver, which reads the field's name from the parent object value
/// (graphql-java's `PropertyDataFetcher`). That cannot work for:
///
/// - **root fields** (`Query`, `Mutation`, `Subscription`): there is no
///   parent object, so a missing resolver always returns `null`;
/// - **fields with arguments**: the property resolver ignores arguments,
///   so a field declaring them almost certainly needs code.
///
/// These are required by default (as Spring GraphQL's schema inspection
/// and DGS's root-field checks report them). Federation `@external` fields
/// are never required — their values come from the representation. Mark a
/// field that really is served by its parent's property with
/// [`ServerBuilder::property_field`].
///
/// In a federation subgraph every entity type with a resolvable `@key`
/// needs an entity resolver ([`Requirements::entity_resolvers`]);
/// use [`ServerBuilder::entity_from_representation`] for entities whose
/// fields all come from the representation or from field resolvers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(clippy::struct_excessive_bools)]
pub struct Requirements {
    /// Every root operation field needs a resolver (default `true`).
    pub root_fields: bool,
    /// Every object field declaring arguments needs a resolver (default
    /// `true`).
    pub fields_with_arguments: bool,
    /// Every resolvable entity type needs an entity resolver (default
    /// `true`).
    pub entity_resolvers: bool,
    /// Every custom scalar declared in the SDL needs an implementation
    /// (default `false`: a custom scalar without one passes values through
    /// unchanged, which suits JSON-like scalars).
    pub scalars: bool,
}

impl Default for Requirements {
    fn default() -> Self {
        Self {
            root_fields: true,
            fields_with_arguments: true,
            entity_resolvers: true,
            scalars: false,
        }
    }
}

impl Requirements {
    /// No requirements: only registrations that do not match the schema fail
    /// the build.
    pub const fn none() -> Self {
        Self {
            root_fields: false,
            fields_with_arguments: false,
            entity_resolvers: false,
            scalars: false,
        }
    }
}

/// Which type a field registration targets.
enum Target {
    Type(String),
    Root(OperationType),
}

impl Target {
    fn describe(&self) -> String {
        match self {
            Self::Type(t) => t.clone(),
            Self::Root(op) => format!("<{} root>", op.as_str()),
        }
    }
}

type FastHashMap<K, V> = HashMap<K, V, FnvBuildHasher>;
type FastHashSet<K> = HashSet<K, FnvBuildHasher>;

type MakeResolver = Box<dyn FnOnce(&Arc<Shared>) -> Arc<dyn FieldResolver>>;
type MakeListStream = Box<dyn FnOnce(&Arc<Shared>) -> Arc<dyn ListStreamResolver>>;

/// How a field registration's resolver is made.
pub(crate) enum Make {
    Field(MakeResolver),
    FieldReady(Arc<dyn FieldResolver>),
    ListStream(MakeListStream),
    ListStreamReady(Arc<dyn ListStreamResolver>),
}
type MakeSubscribeResolver = Box<dyn FnOnce(&Arc<Shared>) -> Arc<dyn SubscriptionResolver>>;
pub(crate) enum SubscribeResolverMake {
    Factory(MakeSubscribeResolver),
    Ready(Arc<dyn SubscriptionResolver>),
}
type InstallScalar = Box<dyn FnOnce(&Arc<Shared>, SchemaBuilder) -> SchemaBuilder>;
type InstallTypeResolver = Box<dyn FnOnce(&mut ResolverRegistry)>;

/// What a field registration is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FieldKind {
    /// A field resolver (not allowed on root subscription fields).
    Resolver,
    /// The event resolver of a root subscription field
    /// ([`ServerBuilder::subscription_event`]).
    SubscriptionEvent,
    /// A list-stream resolver (a field returning a `Stream` or registered with
    /// [`ServerBuilder::list_stream_impl`]): on a list field that is not a
    /// root subscription field.
    ListStream,
}

struct FieldRegistration {
    target: Target,
    field: String,
    kind: FieldKind,
    make: Make,
}

/// A subscribe resolver registration.
struct SubscribeRegistration {
    target: Target,
    field: String,
    make: SubscribeResolverMake,
}

pub(crate) enum EntityMake {
    Ready(Arc<dyn EntityResolver>),
    Factory(Box<dyn EntityFactory>),
}

impl EntityMake {
    fn loader(&self) -> Option<(LoaderLookup<'_>, LoaderType)> {
        match self {
            Self::Ready(_) => None,
            Self::Factory(f) => f.loader(),
        }
    }

    fn key_field(&self) -> Option<&str> {
        match self {
            Self::Ready(_) => None,
            Self::Factory(f) => f.key_field(),
        }
    }

    fn make(self, shared: &Arc<Shared>) -> Arc<dyn EntityResolver> {
        match self {
            Self::Ready(r) => r,
            Self::Factory(f) => f.make(shared),
        }
    }
}

struct EntityRegistration {
    type_name: String,
    make: EntityMake,
}

/// Creates an entity resolver once the error policy is known, and says
/// which dataloader it uses (a trait object, so the loader check costs no
/// field on registrations that use none).
pub(crate) trait EntityFactory {
    /// The dataloader the resolver looks up, and its type.
    fn loader(&self) -> Option<(LoaderLookup<'_>, LoaderType)>;
    /// The named `@key` field extracted by a by-name entity loader, if any.
    fn key_field(&self) -> Option<&str> {
        None
    }
    fn make(self: Box<Self>, shared: &Arc<Shared>) -> Arc<dyn EntityResolver>;
}

/// An entity resolver that uses no dataloader.
pub(crate) struct PlainEntity<F>(pub(crate) F);

impl<F> EntityFactory for PlainEntity<F>
where
    F: FnOnce(&Arc<Shared>) -> Arc<dyn EntityResolver>,
{
    fn loader(&self) -> Option<(LoaderLookup<'_>, LoaderType)> {
        None
    }

    fn make(self: Box<Self>, shared: &Arc<Shared>) -> Arc<dyn EntityResolver> {
        (self.0)(shared)
    }
}

/// A dataloader-backed entity resolver ([`LoaderEntity`]).
struct LoaderEntityFactory<L, K> {
    key: K,
    name: Option<String>,
    _types: PhantomData<fn() -> L>,
}

impl<L, K> EntityFactory for LoaderEntityFactory<L, K>
where
    L: BatchLoader + 'static,
    L::Value: IntoResolvedValue,
    L::Error: Into<Error>,
    K: EntityKey<L::Key> + 'static,
{
    fn loader(&self) -> Option<(LoaderLookup<'_>, LoaderType)> {
        let loader_type = LoaderType::of::<L>();
        let lookup = match &self.name {
            None => LoaderLookup::Type(loader_type),
            Some(name) => LoaderLookup::Named(name),
        };
        Some((lookup, loader_type))
    }

    fn key_field(&self) -> Option<&str> {
        self.key.key_field()
    }

    fn make(self: Box<Self>, shared: &Arc<Shared>) -> Arc<dyn EntityResolver> {
        let Self { key, name, .. } = *self;
        Arc::new(LoaderEntity::<L, _> {
            key,
            name,
            shared: Arc::clone(shared),
            _types: PhantomData,
        })
    }
}

/// Wrapper so `#[derive(Default)]` on [`ServerBuilder`] defaults `max_depth`
/// to `Some(DEFAULT_MAX_DEPTH)` instead of `None`.
struct MaxDepthSetting(Option<usize>);

impl Default for MaxDepthSetting {
    fn default() -> Self {
        Self(Some(DEFAULT_MAX_DEPTH))
    }
}

/// Wrapper so `#[derive(Default)]` on [`ServerBuilder`] defaults
/// `parse_options` to [`DEFAULT_PARSE_OPTIONS`] instead of
/// [`ParseOptions::default`] (which leaves source length, token count, and
/// comment count unbounded).
struct ParseOptionsSetting(ParseOptions);

impl Default for ParseOptionsSetting {
    fn default() -> Self {
        Self(DEFAULT_PARSE_OPTIONS)
    }
}

/// How [`ServerBuilder`] configures the built-in [`DocumentCache`].
#[derive(Default)]
enum DocumentCacheSetting {
    /// Enabled with [`DocumentCacheConfig::default()`].
    #[default]
    Default,
    /// Disabled (`ServerBuilder::document_cache(None)`).
    Disabled,
    /// Enabled with an explicit [`DocumentCacheConfig`].
    Config(DocumentCacheConfig),
    /// Enabled using a caller-supplied shared [`DocumentCache`].
    Shared(Arc<DocumentCache>),
}

/// A schema source added to [`ServerBuilder`]: raw SDL text or an already
/// constructed [`ast::Document`] (for example from `artemis-code-first`).
enum SchemaInput {
    Sdl(SdlSource),
    Ast(ast::Document),
}

/// Builds a [`Server`]: load SDL, register resolvers and everything else
/// against type and field names, then [`build`](ServerBuilder::build),
/// which verifies every registration against the schema and fails with all
/// problems at once.
///
/// Registration calls are plain, explicit method calls taking type and
/// field names; `artemis-schema-first`, `artemis-code-first`, and
/// `artemis-codegenerator` generate the same calls.
///
/// # Method naming
///
/// Registration methods follow one rule across families:
///
/// - **Bare name** (`resolver`, `query`, `mutation`, `subscription`,
///   `subscription_event`, `entity`, `entity_batch`, `type_resolver`, `scalar`,
///   `map_error`): closure form; for non-closure registrations (`loader`,
///   `app_data`, `instrumentation`, `document_cache`, `directive`), the
///   primary owned or config form.
/// - **`_async_fn`** (`resolver_async_fn`, `query_async_fn`,
///   `mutation_async_fn`, `subscription_async_fn`,
///   `subscription_event_async_fn`, `entity_async_fn`,
///   `entity_batch_async_fn`): takes a named `async fn` borrowing `&Ctx<'_>`
///   (or `&EntityCtx<'_>`) across `.await`, adapting it directly to the
///   borrowing async resolver path (`AsyncFieldResolver`, `AsyncStreamResolver`,
///   `AsyncEntityResolver`).
/// - **`_impl`** (`resolver_impl`, `query_impl`, `mutation_impl`,
///   `list_stream_impl`, `subscription_impl`, `subscription_event_impl`,
///   `entity_impl`, `type_resolver_impl`, `scalar_impl`, `map_error_impl`):
///   takes a trait implementation instead of a closure.
/// - **`_arc`** (`app_data_arc`): takes an already `Arc`-wrapped typed data
///   value (keyed by `TypeId::of::<T>()`, where `T` vs `Arc<T>` cannot be
///   disambiguated without annotations). Trait-object setters such as
///   [`instrumentation`](ServerBuilder::instrumentation) accept owned values,
///   `Arc<T>`, and `Arc<dyn Trait>` directly without a separate `_arc` method.
/// - **`_factory`** (`loader_factory`, `loader_factory_named`,
///   `loader_factory_with_data`): takes a per-request factory closure
///   returning [`DataLoader`] instead of a cloneable [`BatchLoader`].
/// - **`_named`** (`sdl_named`, `loader_factory_named`,
///   `entity_loader_named`, `entity_loader_named_with_key`): registers under a
///   string name.
/// - **`_with_*`** (`loader_with_config`, `loader_factory_with_data`,
///   `entity_loader_with_key`, `entity_loader_named_with_key`): takes an extra
///   configuration or closure (such as a custom key projection for compound
///   keys).
#[derive(Default)]
#[must_use]
pub struct ServerBuilder {
    sources: Vec<SchemaInput>,
    read_errors: Vec<Diagnostic>,
    federation: FederationMode,
    requirements: Requirements,
    fields: Vec<FieldRegistration>,
    subscribe_resolvers: Vec<SubscribeRegistration>,
    defaults: Vec<(Target, String)>,
    type_resolvers: Vec<(String, InstallTypeResolver)>,
    scalars: Vec<(String, InstallScalar)>,
    directives: Vec<(String, Arc<dyn DirectiveWiring>)>,
    entities: Vec<EntityRegistration>,
    loaders: Vec<LoaderFactory>,
    app: AppData,
    app_types: Vec<(TypeId, &'static str)>,
    mappers: Vec<(&'static str, RegisteredMapper)>,
    expose_internal: bool,
    internal_hook: Option<Arc<InternalErrorHook>>,
    instrumentations: Vec<Arc<dyn Instrumentation>>,
    document_cache: DocumentCacheSetting,
    federated_tracing: Option<FederatedTracingOptions>,
    cache_control: Option<CacheControlOptions>,
    apq: Option<ApqConfig>,
    trusted_operations: Option<TrustedOperationsConfig>,
    persisted_operations: Option<Arc<PersistedOperations>>,
    parse_options: ParseOptionsSetting,
    max_depth: MaxDepthSetting,
    incremental_delivery: bool,
    timeout: Option<Duration>,
    timer: Option<Arc<dyn Timer>>,
}

impl ServerBuilder {
    /// An empty builder.
    pub fn new() -> Self {
        Self::default()
    }

    // ------------------------------------------------------------------
    // SDL
    // ------------------------------------------------------------------

    /// Add an SDL document. Call it several times for multi-file schemas;
    /// all documents are merged (types may be extended across documents).
    pub fn sdl(mut self, sdl: impl Into<String>) -> Self {
        self.sources.push(SchemaInput::Sdl(SdlSource {
            name: None,
            text: sdl.into(),
        }));
        self
    }

    /// Add an SDL document with a name used in diagnostics.
    pub fn sdl_named(mut self, name: impl Into<String>, sdl: impl Into<String>) -> Self {
        self.sources.push(SchemaInput::Sdl(SdlSource {
            name: Some(name.into()),
            text: sdl.into(),
        }));
        self
    }

    /// Add an already-constructed type-system [`ast::Document`] (for example
    /// from `artemis-code-first`). Documents added this way are merged with
    /// any SDL strings or files in registration order without printing and
    /// re-parsing.
    pub fn sdl_document(mut self, doc: ast::Document) -> Self {
        self.sources.push(SchemaInput::Ast(doc));
        self
    }

    /// Add an SDL file, or every `.graphql` / `.graphqls` / `.gql` file
    /// under a directory (recursively, in path order). Read errors are
    /// reported by [`ServerBuilder::build`].
    pub fn sdl_path(mut self, path: impl AsRef<Path>) -> Self {
        let mut loaded = Vec::new();
        read_path(path.as_ref(), &mut loaded, &mut self.read_errors);
        self.sources
            .extend(loaded.into_iter().map(SchemaInput::Sdl));
        self
    }

    /// Add several SDL files or directories.
    pub fn sdl_paths<P: AsRef<Path>>(mut self, paths: impl IntoIterator<Item = P>) -> Self {
        let mut loaded = Vec::new();
        for p in paths {
            read_path(p.as_ref(), &mut loaded, &mut self.read_errors);
        }
        self.sources
            .extend(loaded.into_iter().map(SchemaInput::Sdl));
        self
    }

    /// Apply a [`Registration`]: a function, a tuple of registrations, or a
    /// type generated by `artemis-schema-first`'s `#[resolvers]` — everything a
    /// module defines, in one call.
    ///
    /// ```
    /// # use artemis_server::{Server, ServerBuilder};
    /// fn greetings(builder: ServerBuilder) -> ServerBuilder {
    ///     builder.query("hello", |_ctx| Ok("Hello!"))
    /// }
    ///
    /// let server = Server::builder()
    ///     .sdl("type Query { hello: String! }")
    ///     .register(greetings)
    ///     .build()
    ///     .unwrap();
    /// ```
    pub fn register(self, registration: impl Registration) -> Self {
        registration.register(self)
    }

    /// Choose whether the schema is a federation subgraph (default:
    /// [`FederationMode::Auto`]).
    pub fn federation(mut self, mode: FederationMode) -> Self {
        self.federation = mode;
        self
    }

    /// Choose which fields must have resolvers (see
    /// [`Requirements`]).
    pub fn requirements(mut self, requirements: Requirements) -> Self {
        self.requirements = requirements;
        self
    }

    // ------------------------------------------------------------------
    // Field resolvers
    // ------------------------------------------------------------------

    fn push_built_field(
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

    // ------------------------------------------------------------------
    // Incremental delivery
    // ------------------------------------------------------------------

    /// Enable incremental delivery: the schema defines `@defer` and
    /// `@stream`, and [`Server::execute_incremental`] (and
    /// [`Server::subscribe`], for queries and mutations) answers operations
    /// using them with a stream of payloads (see
    /// [`artemis_core::incremental`]). Off by default: the directives do not
    /// exist and validation rejects them. [`Server::execute`] always returns
    /// the complete, merged result.
    ///
    /// ```
    /// use artemis_server::{Request, Server};
    ///
    /// let server = Server::builder()
    ///     .sdl("type Query { fast: String! slow: String! }")
    ///     .incremental_delivery(true)
    ///     .query("fast", |_| Ok("now"))
    ///     .query("slow", |_| Ok("later"))
    ///     .build()
    ///     .unwrap();
    ///
    /// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// rt.block_on(async {
    ///     let mut stream = server
    ///         .execute_incremental(Request::new("{ fast ... @defer { slow } }"))
    ///         .await
    ///         .unwrap();
    ///     assert_eq!(
    ///         stream.next().await.unwrap().to_json_string(),
    ///         r#"{"data":{"fast":"now"},"pending":[{"id":"0","path":[]}],"hasNext":true}"#
    ///     );
    ///     assert_eq!(
    ///         stream.next().await.unwrap().to_json_string(),
    ///         r#"{"incremental":[{"id":"0","data":{"slow":"later"}}],"completed":[{"id":"0"}],"hasNext":false}"#
    ///     );
    /// });
    /// ```
    pub fn incremental_delivery(mut self, enabled: bool) -> Self {
        self.incremental_delivery = enabled;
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

    /// Register a resolver on the query root type (whatever it is named):
    /// synchronous, async, fallible-setup async, or a stream for a list field
    /// (see [`resolver`](Self::resolver)).
    ///
    /// ```
    /// # use artemis_server::{Error, Server, stream};
    /// async fn double(n: i32) -> Result<i32, Error> {
    ///     Ok(n * 2)
    /// }
    ///
    /// let server = Server::builder()
    ///     .sdl("type Query { ok: Boolean! double(n: Int!): Int! numbers(to: Int!): [Int!]! }")
    ///     .query("ok", |_| Ok(true))
    ///     .query("double", |ctx| Ok(double(ctx.arg::<i32>("n")?)))
    ///     .query("numbers", |ctx| Ok(stream::iter(1..=ctx.arg::<i64>("to")?)))
    ///     .build()
    ///     .unwrap();
    /// ```
    pub fn query<F, Out, M>(self, field_name: impl Into<String>, f: F) -> Self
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
    /// root type (value or list stream; see
    /// [`resolver_async_fn`](Self::resolver_async_fn)).
    ///
    /// ```
    /// # use artemis_server::{Ctx, Error, Server};
    /// async fn double(ctx: &Ctx<'_>) -> Result<i32, Error> {
    ///     let n: i32 = ctx.arg("n")?;
    ///     std::future::ready(()).await;
    ///     Ok(n * 2)
    /// }
    ///
    /// let server = Server::builder()
    ///     .sdl("type Query { double(n: Int!): Int! }")
    ///     .query_async_fn("double", double)
    ///     .build()
    ///     .unwrap();
    /// ```
    pub fn query_async_fn<F, T, M>(self, field_name: impl Into<String>, f: F) -> Self
    where
        F: for<'a> AsyncCtxFn<'a>,
        for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<T, Error>> + Send,
        M: marker::Sealed,
        T: FieldItem<M>,
    {
        self.push_built_field(
            Target::Root(OperationType::Query),
            field_name,
            T::build_borrowing_async(f, marker::Token(())),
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

    fn push_built_subscribe_resolver(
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

    /// Register a named `async fn(&Ctx<'_>) -> Result<S, Error>` as the
    /// subscribe resolver of root subscription field `field_name`, where `S`
    /// is a [`Stream`](crate::stream::Stream) of [`IntoEvent`] items.
    ///
    /// The setup future may borrow `&Ctx<'_>` across `.await` (for example,
    /// reading arguments or application data after awaiting a broker
    /// handshake). Because `SubscriptionResolver::subscribe` already runs on a
    /// borrowing future, this has the same cost as [`subscription`](Self::subscription).
    ///
    /// In Rust 2024, an `async fn` returning `impl Stream<Item = …> + Send`
    /// captures `&Ctx<'_>`'s lifetimes unless you add `+ use<>` (or return a
    /// concrete stream type such as [`crate::EventStream`] or
    /// [`crate::stream::Iter`]).
    ///
    /// ```
    /// use artemis_server::{Ctx, Error, Server, stream};
    ///
    /// async fn ticks(ctx: &Ctx<'_>) -> Result<stream::Iter<std::ops::Range<i64>>, Error> {
    ///     let count: i64 = ctx.arg("count")?;
    ///     std::future::ready(()).await;
    ///     Ok(stream::iter(0..count))
    /// }
    ///
    /// let server = Server::builder()
    ///     .sdl("type Query { ok: Boolean } type Subscription { ticks(count: Int!): Int! }")
    ///     .query("ok", |_| Ok(true))
    ///     .subscription_async_fn("ticks", ticks)
    ///     .build()
    ///     .unwrap();
    /// ```
    pub fn subscription_async_fn<F, S>(self, field_name: impl Into<String>, f: F) -> Self
    where
        F: for<'a> AsyncCtxFn<'a>,
        for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<S, Error>> + Send,
        S: Stream + Send + 'static,
        S::Item: IntoEvent,
    {
        self.push_built_subscribe_resolver(
            Target::Root(OperationType::Subscription),
            field_name,
            build_subscription_async_fn(f),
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

    // ------------------------------------------------------------------
    // Scalars and directives
    // ------------------------------------------------------------------

    /// Register custom scalar `name` from two closures: `serialize` turns
    /// a resolver's value into the wire value; `parse` validates and
    /// converts client input. Return [`Error::new`] for invalid input — the
    /// message reaches the client.
    pub fn scalar<S, P>(mut self, name: impl Into<String>, serialize: S, parse: P) -> Self
    where
        S: Fn(&Value) -> Result<Value, Error> + Send + Sync + 'static,
        P: Fn(&Value) -> Result<Value, Error> + Send + Sync + 'static,
    {
        let name = name.into();
        let registered = name.clone();
        self.scalars.push((
            name,
            Box::new(move |shared, builder: SchemaBuilder| {
                builder.scalar_coercer(
                    registered,
                    FnScalar {
                        serialize,
                        parse,
                        shared: Arc::clone(shared),
                    },
                )
            }),
        ));
        self
    }

    /// Register a [`ScalarCoercer`] implementation for custom scalar `name`.
    pub fn scalar_impl(
        mut self,
        name: impl Into<String>,
        coercer: impl ScalarCoercer + 'static,
    ) -> Self {
        let name = name.into();
        let registered = name.clone();
        self.scalars.push((
            name,
            Box::new(move |_, builder: SchemaBuilder| builder.scalar_coercer(registered, coercer)),
        ));
        self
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

    fn push_built_entity(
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

    /// Register a named `async fn(&EntityCtx<'_>, Representation) -> Result<T, Error>`
    /// as a per-representation entity resolver for entity type `type_name`.
    ///
    /// All representations of a batch run concurrently inside one wave so
    /// their dataloader loads share a single dispatch, and each future may
    /// borrow `&EntityCtx<'_>` across `.await`. Adapts directly to
    /// [`crate::AsyncEntityResolver`] with the same allocation and dispatch
    /// profile as [`entity`](Self::entity).
    ///
    /// ```
    /// # use artemis_server::{EntityCtx, Error, Representation, Server, Value};
    /// async fn resolve_user(
    ///     ctx: &EntityCtx<'_>,
    ///     rep: Representation,
    /// ) -> Result<Option<Value>, Error> {
    ///     let ty = ctx.type_name();
    ///     std::future::ready(()).await;
    ///     Ok(rep.get("id").and_then(Value::as_str).map(|id| {
    ///         Value::object([
    ///             ("id", Value::from(id)),
    ///             ("name", Value::from(format!("{ty} {id}"))),
    ///         ])
    ///     }))
    /// }
    ///
    /// let server = Server::builder()
    ///     .sdl(r#"
    ///         extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
    ///         type Query { ping: Boolean }
    ///         type User @key(fields: "id") { id: ID! name: String! }
    ///     "#)
    ///     .query("ping", |_ctx| Ok(true))
    ///     .entity_async_fn("User", resolve_user)
    ///     .build()
    ///     .unwrap();
    /// ```
    pub fn entity_async_fn<F, T>(self, type_name: impl Into<String>, f: F) -> Self
    where
        F: for<'a> AsyncEntityCtxFn<'a>,
        for<'a> <F as AsyncEntityCtxFn<'a>>::Fut: Future<Output = Result<T, Error>> + Send,
        T: IntoResolvedValue + Send + 'static,
    {
        self.push_built_entity(type_name, build_entity_async_fn(f))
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

    /// Register a cloneable [`BatchLoader`] with the default
    /// [`LoaderConfig`]: each request scope gets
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

    /// Register a cloneable [`BatchLoader`] with `config`.
    pub fn loader_with_config<L>(self, loader: L, config: LoaderConfig) -> Self
    where
        L: BatchLoader + Clone + 'static,
    {
        self.loader_factory(move || DataLoader::with_config(loader.clone(), config.clone()))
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

    /// Register a [`DataLoader`] under `name` (for several loaders sharing the
    /// same [`BatchLoader`] type), reached with [`Ctx::loader_named`].
    pub fn loader_factory_named<L, F>(mut self, name: impl Into<String>, factory: F) -> Self
    where
        L: BatchLoader + 'static,
        F: Fn() -> DataLoader<L> + Send + Sync + 'static,
    {
        self.loaders
            .push(LoaderFactory::named(name.into(), move |_: &RequestData| {
                factory()
            }));
        self
    }

    // ------------------------------------------------------------------
    // Application data and errors
    // ------------------------------------------------------------------

    /// Register an application-level value shared by every request.
    ///
    /// Stored internally in an `Arc<T>` keyed by `TypeId::of::<T>()` and
    /// reached with [`Ctx::data::<T>()`](Ctx::data) /
    /// [`Ctx::data_opt::<T>()`](Ctx::data_opt) (to borrow `&T`) or
    /// [`Ctx::data_arc::<T>()`](Ctx::data_arc) /
    /// [`Ctx::data_arc_opt::<T>()`](Ctx::data_arc_opt) (to clone the `Arc<T>`).
    pub fn app_data<T: Send + Sync + 'static>(self, value: T) -> Self {
        self.app_data_arc(Arc::new(value))
    }

    /// Register an already `Arc`-wrapped application-level value without
    /// double-wrapping it.
    ///
    /// The value is keyed by the inner type `TypeId::of::<T>()`, **not**
    /// `TypeId::of::<Arc<T>>()`:
    ///
    /// - call [`Ctx::data::<T>()`](Ctx::data) / [`Ctx::data_opt::<T>()`](Ctx::data_opt)
    ///   to borrow `&T`;
    /// - call [`Ctx::data_arc::<T>()`](Ctx::data_arc) /
    ///   [`Ctx::data_arc_opt::<T>()`](Ctx::data_arc_opt) to clone the `Arc<T>`
    ///   (zero clone of `T`);
    /// - in `artemis-schema-first` / `artemis-code-first`, `#[data] x: &T` and
    ///   `#[data] x: Arc<T>` both read this entry.
    ///
    /// Calling `ctx.data::<Arc<T>>()` will **not** find a value registered
    /// here and will fail with an internal error at runtime.
    pub fn app_data_arc<T: Send + Sync + 'static>(mut self, value: Arc<T>) -> Self {
        self.app_types.push((TypeId::of::<T>(), type_name::<T>()));
        self.app.insert_arc(value);
        self
    }

    /// Map error type `E` (anywhere in a returned error's source chain)
    /// with its [`ToFieldError`] implementation.
    pub fn map_error_impl<E: ToFieldError>(self) -> Self {
        self.map_error(|e: &E| e.to_field_error())
    }

    /// Map error type `E` with `f` (for error types you do not own).
    pub fn map_error<E, F>(mut self, f: F) -> Self
    where
        E: StdError + 'static,
        F: Fn(&E) -> artemis_core::FieldError + Send + Sync + 'static,
    {
        self.mappers.push((type_name::<E>(), mapper_for(f)));
        self
    }

    /// Send internal error messages to clients instead of the generic
    /// `"Internal server error"` (default `false`; enable in development).
    pub fn expose_internal_errors(mut self, expose: bool) -> Self {
        self.expose_internal = expose;
        self
    }

    /// Called with every internal error no mapper claimed (e.g. to log it).
    pub fn on_internal_error(
        mut self,
        hook: impl Fn(&(dyn StdError + 'static)) + Send + Sync + 'static,
    ) -> Self {
        self.internal_hook = Some(Arc::new(hook));
        self
    }

    /// Add an `artemis-core` [`Instrumentation`] (owned, `Arc<I>`, or
    /// `Arc<dyn Instrumentation>`) to every request.
    pub fn instrumentation(mut self, instrumentation: impl Instrumentation + 'static) -> Self {
        self.instrumentations.push(instrumentation.into_shared());
        self
    }

    /// Set the maximum allowed selection-set nesting depth enforced on every
    /// request (default `Some(DEFAULT_MAX_DEPTH)`), or `None` to disable the
    /// built-in depth guard.
    ///
    /// This limit is enforced before execution without installing any
    /// [`Instrumentation`], so a server with no instrumentations keeps its
    /// zero-overhead execution fast path. If a
    /// [`MaxDepthInstrumentation`](artemis_core::MaxDepthInstrumentation) is
    /// also installed, both limits are enforced (the stricter limit wins); to
    /// allow queries deeper than [`DEFAULT_MAX_DEPTH`], raise or disable
    /// `max_depth` as well.
    pub fn max_depth(mut self, max_depth: Option<usize>) -> Self {
        self.max_depth = MaxDepthSetting(max_depth);
        self
    }

    /// Configure the parser limits and grammar options used when parsing
    /// incoming request documents (default [`DEFAULT_PARSE_OPTIONS`]).
    ///
    /// By default, request parsing bounds `max_source_bytes`
    /// ([`crate::DEFAULT_MAX_SOURCE_LENGTH`]), `max_tokens`
    /// ([`crate::DEFAULT_MAX_TOKENS`]), `max_comments`
    /// ([`crate::DEFAULT_MAX_COMMENTS`]), and `max_nesting_depth` (`256`).
    ///
    /// Configured options are enforced across [`Server::execute`],
    /// [`Server::subscribe`], and [`Server::execute_incremental`], both with
    /// and without [`DocumentCache`] (cache misses enforce the configured
    /// limits and rejected documents are never cached; cache hits serve the
    /// already-parsed AST without re-parsing).
    ///
    /// Pass [`ParseOptions::default()`] to lift the default request caps, or
    /// `ParseOptions { ..DEFAULT_PARSE_OPTIONS }` to adjust individual fields.
    pub fn parse_options(mut self, options: ParseOptions) -> Self {
        self.parse_options = ParseOptionsSetting(options);
        self
    }

    /// Set a server-wide execution timeout (default `None`: no timeout).
    ///
    /// When a request exceeds this duration, Artemis aborts in-flight work as
    /// promptly as possible:
    ///
    /// - pending async resolvers, entity resolvers, dataloaders, and
    ///   `@defer`/`@stream` units are dropped immediately;
    /// - synchronous loops (remaining fields, serial mutation fields, list
    ///   items, and new dataloader dispatch waves) stop before starting more
    ///   work;
    /// - any [`Cancellation`](crate::Cancellation) handle taken from
    ///   [`Ctx::cancellation`] / [`EntityCtx::cancellation`] is signalled;
    /// - `on_execute_cancelled` and `on_request_cancelled` instrumentation
    ///   hooks run in inner-to-outer order; and
    /// - the request returns [`crate::request_timeout_response`] (`504 Gateway
    ///   Timeout` over `artemis-axum`).
    ///
    /// For **subscriptions**, the timeout bounds initial setup
    /// (`CreateSourceEventStream`) and each individual event execution
    /// (`ExecuteSubscriptionEvent`) independently, without terminating idle
    /// subscriptions waiting between events.
    ///
    /// Pass `None` to remove a previously configured timeout.
    pub fn timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    /// Supply a custom [`Timer`] implementation (owned, `Arc<T>`, or
    /// `Arc<dyn Timer>`) to drive async timeouts (for example
    /// `artemis_axum::TokioTimer`).
    ///
    /// `artemis-axum` automatically installs its tokio timer when none is
    /// configured here; when calling `Server::execute` directly without one,
    /// Artemis uses its built-in lazily-started `std` timer thread.
    pub fn timer(mut self, timer: impl Timer + 'static) -> Self {
        self.timer = Some(timer.into_shared());
        self
    }

    /// Configure or disable the built-in parse & validation [`DocumentCache`]
    /// (enabled by default with [`DocumentCacheConfig::default()`]).
    ///
    /// Pass `Some(config)` to customize the cache's memory bounds, or `None` to
    /// turn caching off completely (giving an uninstrumented server zero cache
    /// overhead).
    ///
    /// When enabled, the cache is installed as the outermost parse/validation
    /// instrumentation so inner document-only validators (such as
    /// [`artemis_core::MaxDepthInstrumentation`] and
    /// [`artemis_core::MaxComplexityInstrumentation`]) run before a document is
    /// stored and are skipped on a hit, while per-request validation hooks
    /// ([`artemis_core::ValidationCacheability::PerRequest`], the default for
    /// custom instrumentations) and [`ServerBuilder::max_depth`] still run on
    /// every hit.
    pub fn document_cache(mut self, config: Option<DocumentCacheConfig>) -> Self {
        self.document_cache = match config {
            Some(cfg) => DocumentCacheSetting::Config(cfg),
            None => DocumentCacheSetting::Disabled,
        };
        self
    }

    /// Use a pre-created shared [`DocumentCache`] for this server (replaces the
    /// default cache).
    ///
    /// Useful when sharing the cache handle with another extension (such as
    /// persisted operations / APQ pre-populating entries via
    /// [`DocumentCache::insert_by_sha256`]) or inspecting
    /// [`DocumentCache::stats`]. Do not share one `DocumentCache` across
    /// servers with different schemas or `parse_options`.
    pub fn shared_document_cache(mut self, cache: Arc<DocumentCache>) -> Self {
        self.document_cache = DocumentCacheSetting::Shared(cache);
        self
    }

    /// Enable Apollo federated inline tracing (`ftv1`, off by default) with
    /// the given [`FederatedTracingOptions`] (use
    /// [`FederatedTracingOptions::new`] for defaults, or configure error
    /// masking, selective field filtering via
    /// [`FederatedTracingOptions::include_trivial_fields`] /
    /// [`FederatedTracingOptions::should_trace_field`], or a custom request
    /// activation predicate).
    ///
    /// When enabled, requests carrying [`artemis_federation::FederatedTracingRequest::Ftv1`]
    /// in their request context return a base64-encoded protobuf `Trace` in
    /// `extensions.ftv1`. `artemis-axum`'s `GraphQL` service automatically
    /// translates the `apollo-federation-include-trace: ftv1` HTTP header into
    /// that context value whenever federated tracing is enabled here. Requests
    /// without it skip tracing with zero allocation and zero per-field work.
    pub fn federated_tracing(mut self, options: FederatedTracingOptions) -> Self {
        self.federated_tracing = Some(options);
        self
    }

    /// Enable Apollo `@cacheControl` calculation (off by default) with the
    /// given [`CacheControlOptions`] (use [`CacheControlOptions::new`] for
    /// defaults).
    ///
    /// Installs [`CacheControlInstrumentation`] and, if the schema does not
    /// already declare `directive @cacheControl`, adds it from
    /// [`CACHE_CONTROL_DIRECTIVE_SDL`] (with `enum CacheControlScope` unless
    /// the schema declares that enum itself).
    /// Calling this method again replaces the previous options.
    pub fn cache_control(mut self, options: CacheControlOptions) -> Self {
        self.cache_control = Some(options);
        self
    }

    /// Enable Automatic Persisted Queries (APQ), off by default.
    ///
    /// Clients speak the Apollo APQ v1 protocol
    /// (`extensions.persistedQuery = { version: 1, sha256Hash }`). Registrations
    /// are admitted only after SHA-256 verification, full validation, and the
    /// built-in `max_depth` guard succeed, and are stored in a bounded
    /// [`DocumentCache`] (dedicated by default, or shared via
    /// [`ApqConfig::shared_cache`]).
    ///
    /// Cannot be combined with strict allow-list mode
    /// ([`TrustedOperationsConfig::allow_list`]): doing so is reported by
    /// [`ServerBuilder::build`].
    pub fn apq(mut self, config: ApqConfig) -> Self {
        self.apq = Some(config);
        self
    }

    /// Enable a trusted persisted operation store (with allow-list mode on by
    /// default via [`TrustedOperationsConfig::allow_list`], or permissive via
    /// [`TrustedOperationsConfig::permissive`]), off by default.
    ///
    /// Trusted operations are resolved by ID from `extensions.persistedQuery`
    /// or GraphQL-over-HTTP Appendix A `documentId` and are never evicted by
    /// client traffic.
    pub fn trusted_operations(mut self, config: TrustedOperationsConfig) -> Self {
        self.trusted_operations = Some(config);
        self
    }

    /// Install a pre-created shared [`PersistedOperations`] instance (for
    /// example [`PersistedOperations::apq_not_supported`] or a handle shared
    /// to inspect [`PersistedOperations::apq_cache`] statistics).
    ///
    /// Do not combine with [`ServerBuilder::apq`] or
    /// [`ServerBuilder::trusted_operations`], and do not share one instance
    /// across servers with different schemas.
    pub fn persisted_operations(mut self, persisted: Arc<PersistedOperations>) -> Self {
        self.persisted_operations = Some(persisted);
        self
    }

    // ------------------------------------------------------------------
    // Build
    // ------------------------------------------------------------------

    /// Build the schema, verify every registration against it, and return
    /// the [`Server`] — or a [`BuildError`] listing every problem found.
    pub fn build(mut self) -> Result<Server, BuildError> {
        // 1. Parse every SDL source (AST sources pass through directly) and
        //    inject the built-in `@cacheControl` directive when enabled.
        let (mut docs, mut diags, complete) = parse_sources(
            std::mem::take(&mut self.sources),
            std::mem::take(&mut self.read_errors),
        );
        if self.cache_control.is_some() && complete {
            inject_cache_control(&mut docs);
        }

        let index = SchemaIndex::new(&docs);
        let detection = match (index.federation_detected, complete) {
            (true, _) => Detection::Detected,
            (false, true) => Detection::NotDetected,
            (false, false) => Detection::Unknown,
        };
        let federation = decide_federation(self.federation, detection);
        let stage = advance(
            Stage::Loading,
            if complete {
                BuildEvent::SourcesParsed {
                    federated: federation == Federation::On,
                }
            } else {
                BuildEvent::SourcesIncomplete(federation)
            },
        );

        // 2. Federation transform.
        let (stage, transformed) = apply_federation(stage, &mut docs, &mut diags);
        let federated = stage.federation() == Federation::On;

        // 3. Verify registrations.
        let (masks, mappers) =
            self.verify_registrations(&index, stage, transformed.as_ref(), &mut diags);

        // 4. Build the executable schema with the valid registrations, so
        //    schema errors are reported alongside registration errors.
        let shared = Arc::new(Shared::new(
            std::mem::take(&mut self.app),
            ErrorPolicy::new(mappers, self.expose_internal, self.internal_hook.take()),
            std::mem::take(&mut self.loaders),
        ));
        let registry = self.build_resolver_registry(
            &index,
            &shared,
            masks.fields,
            masks.subscribe_resolvers,
            masks.type_resolvers,
        );

        // Release `SchemaIndex` before Step 4 allocates the executable `Schema`,
        // keeping startup peak live heap lower. Only retain declared directive
        // names when directive wirings actually need to check against them.
        let declared_directives: Vec<String> = if self.directives.is_empty() {
            Vec::new()
        } else {
            index.directive_definitions().map(str::to_owned).collect()
        };
        drop(index);

        let (stage, mut built) = self.build_executable_schema(
            stage,
            SchemaBuildInputs {
                docs,
                transformed,
                registry,
                keep_scalars: masks.scalars,
                keep_entities: masks.entities,
            },
            &shared,
            &mut diags,
        );

        // 5. Directive wiring: a name is only reported unknown when the
        //    stage knows every directive the schema declares.
        self.wire_directives(
            stage,
            &mut built,
            masks.wirings,
            &declared_directives,
            federated,
            &mut diags,
        );

        // 6. Persisted operations configuration (`decide_persisted`,
        //    `spec/Pipeline.tla`): independent of the schema, so it is
        //    checked at every stage.
        let persisted_operations = self.resolve_persisted_operations(&mut diags);

        if !diags.is_empty() {
            return Err(BuildError { diagnostics: diags });
        }
        let built = built.expect("schema built when there are no diagnostics");
        Ok(self.finish_server(built, shared, persisted_operations))
    }

    /// Stage 3: verify every registration against the parsed schema index
    /// (and entity metadata when federation linked) without moving valid
    /// registrations out yet.
    fn verify_registrations(
        &mut self,
        index: &SchemaIndex,
        stage: Stage,
        transformed: Option<&TransformedSubgraph>,
        diags: &mut Vec<Diagnostic>,
    ) -> (VerifiedMasks, Vec<RegisteredMapper>) {
        let schema_known = stage.index_complete();
        let mut v = Verifier {
            index,
            known: schema_known,
            federated: stage.federation() == Federation::On,
            metadata: transformed
                .map(|t| &t.metadata)
                .filter(|_| stage.entities_known()),
            diags,
        };

        let (fields, subscribe_resolvers) =
            self.verify_fields_and_subscriptions(&mut v, index, schema_known);
        let (type_resolvers, scalars) = self.verify_types_scalars_and_loaders(&mut v, schema_known);
        let entities = self.verify_entities(&mut v, stage);
        let wirings = self.verify_directives(&mut v);
        self.verify_app_data(&mut v);
        let mappers = verify_mappers(std::mem::take(&mut self.mappers), v.diags);

        (
            VerifiedMasks {
                fields,
                subscribe_resolvers,
                type_resolvers,
                scalars,
                entities,
                wirings,
            },
            mappers,
        )
    }

    fn verify_fields_and_subscriptions(
        &self,
        v: &mut Verifier<'_>,
        index: &SchemaIndex,
        schema_known: bool,
    ) -> (Vec<bool>, Vec<bool>) {
        // Registrations are checked by reference against borrowed names, so
        // verifying them allocates nothing unless a diagnostic is reported;
        // the ones that pass are moved out below.
        let mut keep = Vec::with_capacity(self.fields.len());
        let mut seen: FastHashMap<(&str, &str), bool> =
            FastHashMap::with_capacity_and_hasher(self.fields.len(), FnvBuildHasher);
        for reg in &self.fields {
            let Some(type_name) = v.resolve_target(&reg.target, &reg.field) else {
                keep.push(false);
                continue;
            };
            let first = match seen.entry((type_name, reg.field.as_str())) {
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(false);
                    true
                }
                std::collections::hash_map::Entry::Occupied(mut e) => {
                    if !*e.get() {
                        *e.get_mut() = true;
                        v.diags.push(
                            Diagnostic::new(
                                DiagnosticCode::DuplicateResolver,
                                "more than one resolver is registered for this field; register exactly one",
                            )
                            .at(format!("{type_name}.{}", reg.field)),
                        );
                    }
                    false
                }
            };
            keep.push(
                first
                    && v.check_field(type_name, &reg.field)
                    && v.check_field_kind(type_name, &reg.field, reg.kind)
                    && (reg.kind != FieldKind::ListStream || v.check_list(type_name, &reg.field)),
            );
        }

        let (keep_subscribe_resolvers, subscribed) =
            self.verify_subscribe_resolvers(v, index, schema_known, &keep);

        let mut defaulted: FastHashSet<(&str, &str)> =
            FastHashSet::with_capacity_and_hasher(self.defaults.len(), FnvBuildHasher);
        for (target, field) in &self.defaults {
            let Some(type_name) = v.resolve_target(target, field) else {
                continue;
            };
            if seen.contains_key(&(type_name, field.as_str())) {
                v.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::DuplicateResolver,
                        "the field has a resolver and is also declared as served by the default \
                         property resolver",
                    )
                    .at(format!("{type_name}.{field}")),
                );
                continue;
            }
            if v.check_field(type_name, field)
                && v.check_field_kind(type_name, field, FieldKind::Resolver)
            {
                defaulted.insert((type_name, field.as_str()));
            }
        }
        if schema_known {
            let has_resolver = |t: &str, f: &str| seen.contains_key(&(t, f));
            let has_subscribe_resolver = |t: &str, f: &str| subscribed.contains_key(&(t, f));
            v.check_required(
                self.requirements,
                &has_resolver,
                &has_subscribe_resolver,
                &defaulted,
            );
        }

        (keep, keep_subscribe_resolvers)
    }

    fn verify_subscribe_resolvers<'a, 't>(
        &'t self,
        v: &mut Verifier<'a>,
        index: &'t SchemaIndex,
        schema_known: bool,
        keep_fields: &[bool],
    ) -> (Vec<bool>, FastHashMap<(&'t str, &'t str), bool>)
    where
        'a: 't,
    {
        // Subscribe resolvers: on root subscription fields only, one each.
        let mut keep_subscribe_resolvers = Vec::with_capacity(self.subscribe_resolvers.len());
        let mut subscribed: FastHashMap<(&'t str, &'t str), bool> =
            FastHashMap::with_capacity_and_hasher(self.subscribe_resolvers.len(), FnvBuildHasher);
        for reg in &self.subscribe_resolvers {
            let Some(type_name) = v.resolve_target(&reg.target, &reg.field) else {
                keep_subscribe_resolvers.push(false);
                continue;
            };
            let first = match subscribed.entry((type_name, reg.field.as_str())) {
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(false);
                    true
                }
                std::collections::hash_map::Entry::Occupied(mut e) => {
                    if !*e.get() {
                        *e.get_mut() = true;
                        v.diags.push(
                            Diagnostic::new(
                                DiagnosticCode::DuplicateResolver,
                                "more than one subscribe resolver is registered for this field; register \
                                 exactly one",
                            )
                            .at(format!("{type_name}.{}", reg.field)),
                        );
                    }
                    false
                }
            };
            keep_subscribe_resolvers.push(
                first
                    && v.check_field(type_name, &reg.field)
                    && v.check_subscription_root(type_name, &reg.field),
            );
        }

        // An event resolver needs the field's subscribe resolver.
        if schema_known {
            for (reg, kept) in self.fields.iter().zip(keep_fields) {
                if !*kept || reg.kind != FieldKind::SubscriptionEvent {
                    continue;
                }
                let Some(type_name) = index.root(OperationType::Subscription) else {
                    continue;
                };
                if !subscribed.contains_key(&(type_name, reg.field.as_str())) {
                    v.diags.push(
                        Diagnostic::new(
                            DiagnosticCode::MissingSubscribeResolver,
                            "an event resolver is registered but no subscribe resolver creates \
                             the field's source stream (register one with \
                             ServerBuilder::subscription)",
                        )
                        .at(format!("{type_name}.{}", reg.field)),
                    );
                }
            }
        }

        (keep_subscribe_resolvers, subscribed)
    }

    fn verify_types_scalars_and_loaders(
        &self,
        v: &mut Verifier<'_>,
        schema_known: bool,
    ) -> (Vec<bool>, Vec<bool>) {
        let mut keep_type_resolvers = Vec::with_capacity(self.type_resolvers.len());
        if !self.type_resolvers.is_empty() {
            let mut seen_type_resolvers: FastHashSet<&str> =
                FastHashSet::with_capacity_and_hasher(self.type_resolvers.len(), FnvBuildHasher);
            for (name, _) in &self.type_resolvers {
                if !seen_type_resolvers.insert(name.as_str()) {
                    v.diags.push(
                        Diagnostic::new(
                            DiagnosticCode::DuplicateTypeResolver,
                            "more than one type resolver is registered for this type",
                        )
                        .at(name.clone()),
                    );
                    keep_type_resolvers.push(false);
                    continue;
                }
                keep_type_resolvers.push(v.check_abstract(name));
            }
        }

        let mut keep_scalars = Vec::with_capacity(self.scalars.len());
        {
            let mut seen_scalars: FastHashSet<&str> =
                FastHashSet::with_capacity_and_hasher(self.scalars.len(), FnvBuildHasher);
            for (name, _) in &self.scalars {
                if !seen_scalars.insert(name.as_str()) {
                    v.diags.push(
                        Diagnostic::new(
                            DiagnosticCode::DuplicateScalar,
                            "more than one implementation is registered for this scalar",
                        )
                        .at(name.clone()),
                    );
                    keep_scalars.push(false);
                    continue;
                }
                keep_scalars.push(v.check_scalar(name));
            }
            if schema_known && self.requirements.scalars {
                v.check_scalars_implemented(&seen_scalars);
            }
        }

        if !self.loaders.is_empty() {
            let mut seen_loaders: FastHashSet<&LoaderKey> =
                FastHashSet::with_capacity_and_hasher(self.loaders.len(), FnvBuildHasher);
            for factory in &self.loaders {
                if !seen_loaders.insert(&factory.key) {
                    v.diags.push(Diagnostic::new(
                        DiagnosticCode::DuplicateLoader,
                        format!("dataloader {} is registered more than once", factory.key),
                    ));
                }
            }
        }

        (keep_type_resolvers, keep_scalars)
    }

    fn verify_entities(&self, v: &mut Verifier<'_>, stage: Stage) -> Vec<bool> {
        let mut keep_entities = Vec::with_capacity(self.entities.len());
        // Entity registrations without federation fail whatever the schema
        // contains; with `Federation::Unknown` (an incomplete schema in
        // `Auto` mode) only their schema-independent checks run.
        if stage.federation() == Federation::Off && !self.entities.is_empty() {
            let names: Vec<_> = self.entities.iter().map(|e| e.type_name.as_str()).collect();
            v.diags.push(Diagnostic::new(
                DiagnosticCode::FederationDisabled,
                format!(
                    "entity resolvers are registered ({}) but the schema is not a federation \
                     subgraph (link the federation spec with @link, or use FederationMode::Enabled)",
                    names.join(", ")
                ),
            ));
        } else {
            let mut seen_entities: FastHashSet<&str> =
                FastHashSet::with_capacity_and_hasher(self.entities.len(), FnvBuildHasher);
            for reg in &self.entities {
                if !seen_entities.insert(reg.type_name.as_str()) {
                    v.diags.push(
                        Diagnostic::new(
                            DiagnosticCode::DuplicateEntityResolver,
                            "more than one entity resolver is registered for this type",
                        )
                        .at(reg.type_name.clone()),
                    );
                    keep_entities.push(false);
                    continue;
                }
                if let Some((lookup, needed)) = reg.make.loader() {
                    let registered = self.loaders.iter().find(|f| lookup.matches(&f.key));
                    let problem = match registered.map(LoaderFactory::loader_type) {
                        None => Some(format!(
                            "the entity resolver uses dataloader {lookup}, which is not \
                             registered (register it with ServerBuilder::loader)"
                        )),
                        // Only a named loader can have other types: a typed
                        // key is its type.
                        Some(registered) if registered != needed => Some(format!(
                            "the entity resolver uses dataloader {lookup} of type `{}`, but \
                             the loader registered under that name has type `{}`",
                            needed.name, registered.name
                        )),
                        Some(_) => None,
                    };
                    if let Some(message) = problem {
                        v.diags.push(
                            Diagnostic::new(DiagnosticCode::MissingLoader, message)
                                .at(reg.type_name.clone()),
                        );
                    }
                }
                let valid_entity = v.check_entity(&reg.type_name);
                let valid_key = !valid_entity
                    || reg
                        .make
                        .key_field()
                        .is_none_or(|field| v.check_entity_key(&reg.type_name, field));
                keep_entities.push(valid_entity && valid_key);
            }
            if self.requirements.entity_resolvers {
                v.check_entities_resolved(&seen_entities);
            }
        }
        keep_entities
    }

    fn verify_directives(&self, v: &mut Verifier<'_>) -> Vec<bool> {
        let mut keep_wirings = Vec::with_capacity(self.directives.len());
        if !self.directives.is_empty() {
            let mut seen_wirings: FastHashSet<&str> =
                FastHashSet::with_capacity_and_hasher(self.directives.len(), FnvBuildHasher);
            for (name, _) in &self.directives {
                if seen_wirings.insert(name.as_str()) {
                    keep_wirings.push(true);
                } else {
                    keep_wirings.push(false);
                    v.diags.push(
                        Diagnostic::new(
                            DiagnosticCode::DuplicateDirectiveWiring,
                            "more than one wiring is registered for this directive",
                        )
                        .at(format!("@{name}")),
                    );
                }
            }
        }
        keep_wirings
    }

    fn verify_app_data(&self, v: &mut Verifier<'_>) {
        if !self.app_types.is_empty() {
            let mut seen_app: FastHashSet<TypeId> =
                FastHashSet::with_capacity_and_hasher(self.app_types.len(), FnvBuildHasher);
            for (id, name) in &self.app_types {
                if !seen_app.insert(*id) {
                    v.diags.push(Diagnostic::new(
                        DiagnosticCode::DuplicateAppData,
                        format!("application data of type `{name}` is registered more than once"),
                    ));
                }
            }
        }
    }

    fn build_resolver_registry(
        &mut self,
        index: &SchemaIndex,
        shared: &Arc<Shared>,
        keep_fields: Vec<bool>,
        keep_subscribe_resolvers: Vec<bool>,
        keep_type_resolvers: Vec<bool>,
    ) -> ResolverRegistry {
        let mut registry = ResolverRegistry::new();
        for (reg, kept) in std::mem::take(&mut self.fields)
            .into_iter()
            .zip(keep_fields)
        {
            if !kept {
                continue;
            }
            let type_name = match reg.target {
                Target::Type(t) => t,
                Target::Root(op) => index
                    .root(op)
                    .expect("a kept registration's root type exists")
                    .to_owned(),
            };
            match reg.make {
                Make::Field(make) => {
                    registry.register_resolver_impl(type_name, reg.field, make(shared));
                }
                Make::FieldReady(r) => {
                    registry.register_resolver_impl(type_name, reg.field, r);
                }
                Make::ListStream(make) => {
                    registry.register_list_stream_impl(type_name, reg.field, make(shared));
                }
                Make::ListStreamReady(r) => {
                    registry.register_list_stream_impl(type_name, reg.field, r);
                }
            }
        }
        for (reg, kept) in std::mem::take(&mut self.subscribe_resolvers)
            .into_iter()
            .zip(keep_subscribe_resolvers)
        {
            if !kept {
                continue;
            }
            let type_name = match reg.target {
                Target::Type(t) => t,
                Target::Root(op) => index
                    .root(op)
                    .expect("a kept registration's root type exists")
                    .to_owned(),
            };
            let resolver = match reg.make {
                SubscribeResolverMake::Factory(make) => make(shared),
                SubscribeResolverMake::Ready(r) => r,
            };
            registry.register_subscription_impl(type_name, reg.field, resolver);
        }
        for ((_, install), kept) in std::mem::take(&mut self.type_resolvers)
            .into_iter()
            .zip(keep_type_resolvers)
        {
            if kept {
                install(&mut registry);
            }
        }
        registry
    }

    fn build_executable_schema(
        &mut self,
        mut stage: Stage,
        inputs: SchemaBuildInputs,
        shared: &Arc<Shared>,
        diags: &mut Vec<Diagnostic>,
    ) -> (Stage, Option<BuiltSchema>) {
        if !stage.builds_schema() {
            return (stage, None);
        }
        let SchemaBuildInputs {
            docs,
            transformed,
            registry,
            keep_scalars,
            keep_entities,
        } = inputs;
        let mut built: Option<BuiltSchema> = None;
        if stage == Stage::Linked {
            let mut sb = SubgraphBuilder::new()
                .add_transformed(transformed.expect("a linked subgraph has its transform"));
            let scalar_shared = Arc::clone(shared);
            let incremental = self.incremental_delivery;
            let scalars = std::mem::take(&mut self.scalars);
            sb = sb.resolvers(registry).map_schema_builder(move |mut b| {
                b = b.incremental_delivery(incremental);
                for ((_, install), kept) in scalars.into_iter().zip(keep_scalars) {
                    if kept {
                        b = install(&scalar_shared, b);
                    }
                }
                b
            });
            for (reg, kept) in std::mem::take(&mut self.entities)
                .into_iter()
                .zip(keep_entities)
            {
                if kept {
                    sb = sb.entity_resolver_impl(reg.type_name, reg.make.make(shared));
                }
            }
            match sb.build() {
                Ok(subgraph) => {
                    built = Some(BuiltSchema::Federated(subgraph));
                }
                Err(e) => push_federation_diags(diags, e),
            }
        } else {
            let mut sb = SchemaBuilder::new();
            for doc in docs {
                sb = sb.add_ast(doc);
            }
            for ((_, install), kept) in std::mem::take(&mut self.scalars)
                .into_iter()
                .zip(keep_scalars)
            {
                if kept {
                    sb = install(shared, sb);
                }
            }
            match sb
                .resolvers(registry)
                .incremental_delivery(self.incremental_delivery)
                .build()
            {
                Ok(schema) => built = Some(BuiltSchema::Plain(schema)),
                Err(e) => diags.extend(
                    e.errors
                        .into_iter()
                        .map(|e| Diagnostic::new(DiagnosticCode::InvalidSchema, e.message)),
                ),
            }
        }
        let event = if built.is_some() {
            BuildEvent::SchemaBuilt
        } else {
            BuildEvent::SchemaRejected
        };
        stage = advance(stage, event);
        (stage, built)
    }

    fn wire_directives(
        &mut self,
        stage: Stage,
        built: &mut Option<BuiltSchema>,
        keep_wirings: Vec<bool>,
        declared_directives: &[String],
        federated: bool,
        diags: &mut Vec<Diagnostic>,
    ) {
        if self.directives.is_empty() {
            return;
        }
        let knowledge = stage.directives();
        let mut known_directives: FastHashSet<&str> = FastHashSet::with_hasher(FnvBuildHasher);
        if knowledge != DirectiveKnowledge::Unknown {
            known_directives.extend(declared_directives.iter().map(String::as_str));
            match (knowledge, built.as_ref()) {
                (DirectiveKnowledge::Schema, Some(built_schema)) => {
                    known_directives.extend(
                        built_schema
                            .schema()
                            .directives()
                            .keys()
                            .map(String::as_str),
                    );
                }
                (DirectiveKnowledge::Declared, _) => {
                    for &name in builtin_directives(self.incremental_delivery) {
                        known_directives.insert(name);
                    }
                }
                _ => {}
            }
        }
        let mut valid_wirings = Vec::new();
        for ((name, wiring), kept) in std::mem::take(&mut self.directives)
            .into_iter()
            .zip(keep_wirings)
        {
            if !kept {
                continue;
            }
            if knowledge != DirectiveKnowledge::Unknown && !known_directives.contains(name.as_str())
            {
                diags.push(
                    Diagnostic::new(
                        DiagnosticCode::UnknownDirective,
                        format!(
                            "the schema does not declare this directive.{}",
                            hint(&name, known_directives.iter().copied())
                        ),
                    )
                    .at(format!("@{name}")),
                );
            } else {
                valid_wirings.push((name, wiring));
            }
        }
        if !valid_wirings.is_empty()
            && let Some(built_schema) = built.take()
        {
            let mut built_schema = match built_schema {
                BuiltSchema::Federated(subgraph) => {
                    let info = FederationInfo {
                        sdl: subgraph.sdl().to_owned(),
                        metadata: subgraph.metadata().clone(),
                    };
                    BuiltSchema::FederatedWired {
                        schema: subgraph.into_schema(),
                        info: Box::new(info),
                    }
                }
                other => other,
            };
            let schema_mut = match &mut built_schema {
                BuiltSchema::Plain(s) | BuiltSchema::FederatedWired { schema: s, .. } => s,
                BuiltSchema::Federated(_) => unreachable!(),
            };
            apply_wirings(schema_mut, federated, &valid_wirings, diags);
            *built = Some(built_schema);
        }
    }

    fn resolve_persisted_operations(
        &mut self,
        diags: &mut Vec<Diagnostic>,
    ) -> Option<Arc<PersistedOperations>> {
        let persisted_operations = self.persisted_operations.take();
        let trusted_operations = self.trusted_operations.take();
        let apq = self.apq.take();
        let trusted_setting = match &trusted_operations {
            None => TrustedSetting::None,
            Some(t) if t.is_allow_list() => TrustedSetting::AllowList,
            Some(_) => TrustedSetting::Permissive,
        };
        let decision = decide_persisted(
            persisted_operations.is_some(),
            trusted_setting,
            apq.is_some(),
        );
        match (decision, persisted_operations, trusted_operations, apq) {
            (PersistedDecision::Explicit, Some(persisted), _, _) => Some(persisted),
            (PersistedDecision::Trusted, _, Some(trusted), _) => {
                Some(Arc::new(PersistedOperations::trusted(trusted)))
            }
            (PersistedDecision::Apq, _, _, Some(apq)) => {
                Some(Arc::new(PersistedOperations::apq(apq)))
            }
            (PersistedDecision::TrustedAndApq, _, Some(trusted), Some(apq)) => {
                let persisted = PersistedOperations::trusted_and_apq(trusted, apq)
                    .expect("decide_persisted only combines a permissive store with APQ");
                Some(Arc::new(persisted))
            }
            (PersistedDecision::RejectExplicitCombined, ..) => {
                diags.push(Diagnostic::new(
                    DiagnosticCode::InvalidPersistedOperations,
                    "ServerBuilder::persisted_operations cannot be combined with \
                         apq or trusted_operations",
                ));
                None
            }
            (PersistedDecision::RejectAllowListWithApq, _, Some(trusted), Some(apq)) => {
                // `artemis-core` words the conflict.
                let message = PersistedOperations::trusted_and_apq(trusted, apq)
                    .err()
                    .unwrap_or("cannot combine allow-list mode with APQ");
                diags.push(Diagnostic::new(
                    DiagnosticCode::InvalidPersistedOperations,
                    message,
                ));
                None
            }
            (PersistedDecision::Off, ..) => None,
            (decision, ..) => unreachable!("{decision:?} without its setting"),
        }
    }

    fn finish_server(
        self,
        built: BuiltSchema,
        shared: Arc<Shared>,
        persisted_operations: Option<Arc<PersistedOperations>>,
    ) -> Server {
        let document_cache = match self.document_cache {
            DocumentCacheSetting::Default => Some(Arc::new(DocumentCache::new())),
            DocumentCacheSetting::Disabled => None,
            DocumentCacheSetting::Config(cfg) => Some(Arc::new(DocumentCache::with_config(cfg))),
            DocumentCacheSetting::Shared(cache) => Some(cache),
        };
        let mut user_instrumentations = self.instrumentations;
        if let Some(opts) = self.cache_control {
            user_instrumentations.push(Arc::new(CacheControlInstrumentation::with_options(opts)));
        }
        let pipeline = assemble(
            self.federated_tracing.is_some(),
            PersistedHooks::of(persisted_operations.as_deref()),
            document_cache.is_some(),
            UserHooks::of(&user_instrumentations),
        );
        let instrumentations = assemble_instrumentations(
            self.federated_tracing,
            persisted_operations.as_ref(),
            document_cache.as_ref(),
            user_instrumentations,
        );
        let cache_only_inst = if pipeline.execute_route() == crate::pipeline::Route::Resolve {
            document_cache
                .as_ref()
                .map(|c| Arc::new([Arc::clone(c) as Arc<dyn Instrumentation>]) as _)
        } else {
            None
        };
        let event_loaders: Option<Arc<dyn artemis_core::EventScope>> = (!shared.loaders.is_empty())
            .then(|| {
                Arc::new(crate::subscription::EventLoaders::new(shared.server_id))
                    as Arc<dyn artemis_core::EventScope>
            });
        Server::from_inner(ServerInner {
            built,
            shared,
            event_loaders,
            instrumentations,
            inst_stripes: [const { std::sync::OnceLock::new() }; INST_STRIPES],
            cache_only_inst,
            document_cache,
            persisted_operations,
            pipeline,
            parse_options: self.parse_options.0,
            max_depth: self.max_depth.0,
            timeout: self.timeout,
            timer: self.timer,
        })
    }
}

/// Inputs handed to [`ServerBuilder::build_executable_schema`].
struct SchemaBuildInputs {
    docs: Vec<ast::Document>,
    transformed: Option<TransformedSubgraph>,
    registry: ResolverRegistry,
    keep_scalars: Vec<bool>,
    keep_entities: Vec<bool>,
}

/// Per-registration validity masks produced by [`ServerBuilder::verify_registrations`].
struct VerifiedMasks {
    fields: Vec<bool>,
    subscribe_resolvers: Vec<bool>,
    type_resolvers: Vec<bool>,
    scalars: Vec<bool>,
    entities: Vec<bool>,
    wirings: Vec<bool>,
}

/// Stage 1: parse every SDL source (AST sources pass through directly),
/// collecting every syntax diagnostic and reporting whether all sources loaded
/// and parsed cleanly.
fn parse_sources(
    sources: Vec<SchemaInput>,
    mut diags: Vec<Diagnostic>,
) -> (Vec<ast::Document>, Vec<Diagnostic>, bool) {
    let every_source_read = diags.is_empty();
    if sources.is_empty() && diags.is_empty() {
        diags.push(Diagnostic::new(
            DiagnosticCode::NoSchema,
            "no SDL was added (use ServerBuilder::sdl or ServerBuilder::sdl_path)",
        ));
    }

    let mut docs = Vec::with_capacity(sources.len());
    let mut syntax_ok = true;
    for (idx, src) in sources.into_iter().enumerate() {
        match src {
            SchemaInput::Ast(doc) => docs.push(doc),
            SchemaInput::Sdl(src) => match ast::parse_type_system(&src.text).into_result() {
                Ok(doc) => docs.push(doc),
                Err(errors) => {
                    syntax_ok = false;
                    let name = src.name.unwrap_or_else(|| format!("sdl #{}", idx + 1));
                    for e in errors {
                        diags.push(
                            Diagnostic::new(
                                DiagnosticCode::SdlSyntax,
                                format!(
                                    "{} ({}:{})",
                                    e.message, e.location.line, e.location.column
                                ),
                            )
                            .at(name.clone()),
                        );
                    }
                }
            },
        }
    }
    // The build's state is one `Stage` (see `lifecycle.rs` and
    // `spec/Build.tla`): it decides which checks can run. A source that
    // did not load or parse leaves the schema `Incomplete`, and checking
    // registrations against the rest would only produce noise.
    let complete = every_source_read && syntax_ok && !docs.is_empty();
    (docs, diags, complete)
}

/// Inject the built-in `@cacheControl` directive (and `CacheControlScope` enum
/// if not already declared) into a complete set of parsed SDL documents.
fn inject_cache_control(docs: &mut Vec<ast::Document>) {
    let mut has_directive = false;
    let mut has_scope_enum = false;
    for doc in docs.iter() {
        for def in &doc.definitions {
            match def {
                ast::Definition::Directive(d)
                    if d.name.as_str() == CACHE_CONTROL_DIRECTIVE_NAME =>
                {
                    has_directive = true;
                }
                ast::Definition::Type(t) if t.name().as_str() == "CacheControlScope" => {
                    has_scope_enum = true;
                }
                _ => {}
            }
        }
    }
    if !has_directive {
        // A schema declaring only `enum CacheControlScope` gets just
        // the directive, which refers to it.
        let sdl = if has_scope_enum {
            let at = CACHE_CONTROL_DIRECTIVE_SDL
                .find("directive")
                .expect("built-in @cacheControl SDL declares the directive");
            &CACHE_CONTROL_DIRECTIVE_SDL[at..]
        } else {
            CACHE_CONTROL_DIRECTIVE_SDL
        };
        let cc_doc = ast::parse_type_system(sdl)
            .into_result()
            .expect("built-in @cacheControl SDL is valid");
        docs.push(cc_doc);
    }
}

/// Stage 2: run the federation subgraph transform when `stage == Stage::Subgraph`.
///
/// The transform consumes the documents: a subgraph that transforms is built
/// from its result, and one that does not builds nothing.
fn apply_federation(
    stage: Stage,
    docs: &mut Vec<ast::Document>,
    diags: &mut Vec<Diagnostic>,
) -> (Stage, Option<TransformedSubgraph>) {
    if stage == Stage::Subgraph {
        match TransformedSubgraph::from_documents(std::mem::take(docs)) {
            Ok(t) => (advance(stage, BuildEvent::TransformSucceeded), Some(t)),
            Err(e) => {
                push_federation_diags(diags, e);
                (advance(stage, BuildEvent::TransformFailed), None)
            }
        }
    } else {
        (stage, None)
    }
}

fn verify_mappers(
    registered: Vec<(&'static str, RegisteredMapper)>,
    diags: &mut Vec<Diagnostic>,
) -> Vec<RegisteredMapper> {
    let mut mappers = Vec::with_capacity(registered.len());
    if !registered.is_empty() {
        let mut seen_mappers: FastHashSet<TypeId> =
            FastHashSet::with_capacity_and_hasher(registered.len(), FnvBuildHasher);
        for (name, mapper) in registered {
            if seen_mappers.insert(mapper.type_id) {
                mappers.push(mapper);
            } else {
                diags.push(Diagnostic::new(
                    DiagnosticCode::DuplicateErrorMapper,
                    format!("more than one error mapper is registered for `{name}`"),
                ));
            }
        }
    }
    mappers
}

/// Assemble the runtime instrumentation slice outermost first. Avoids an
/// intermediate `Vec` + copy in the common built-ins-only configurations.
fn assemble_instrumentations(
    federated_tracing: Option<FederatedTracingOptions>,
    persisted_operations: Option<&Arc<PersistedOperations>>,
    document_cache: Option<&Arc<DocumentCache>>,
    user_instrumentations: Vec<Arc<dyn Instrumentation>>,
) -> Option<Arc<[Arc<dyn Instrumentation>]>> {
    if user_instrumentations.is_empty() {
        match (federated_tracing, persisted_operations, document_cache) {
            (None, None, None) => None,
            (None, None, Some(cache)) => {
                Some(Arc::new([Arc::clone(cache) as Arc<dyn Instrumentation>]))
            }
            (None, Some(persisted), None) => {
                Some(Arc::new(
                    [Arc::clone(persisted) as Arc<dyn Instrumentation>],
                ))
            }
            (None, Some(persisted), Some(cache)) => Some(Arc::new([
                Arc::clone(persisted) as Arc<dyn Instrumentation>,
                Arc::clone(cache) as Arc<dyn Instrumentation>,
            ])),
            (Some(opts), None, None) => {
                Some(Arc::new([
                    Arc::new(FederatedTracingInstrumentation::with_options(opts))
                        as Arc<dyn Instrumentation>,
                ]))
            }
            (Some(opts), None, Some(cache)) => Some(Arc::new([
                Arc::new(FederatedTracingInstrumentation::with_options(opts))
                    as Arc<dyn Instrumentation>,
                Arc::clone(cache) as Arc<dyn Instrumentation>,
            ])),
            (Some(opts), Some(persisted), None) => Some(Arc::new([
                Arc::new(FederatedTracingInstrumentation::with_options(opts))
                    as Arc<dyn Instrumentation>,
                Arc::clone(persisted) as Arc<dyn Instrumentation>,
            ])),
            (Some(opts), Some(persisted), Some(cache)) => Some(Arc::new([
                Arc::new(FederatedTracingInstrumentation::with_options(opts))
                    as Arc<dyn Instrumentation>,
                Arc::clone(persisted) as Arc<dyn Instrumentation>,
                Arc::clone(cache) as Arc<dyn Instrumentation>,
            ])),
        }
    } else {
        let extra = usize::from(federated_tracing.is_some())
            + usize::from(persisted_operations.is_some())
            + usize::from(document_cache.is_some());
        let mut insts = Vec::with_capacity(user_instrumentations.len() + extra);
        if let Some(opts) = federated_tracing {
            // Place federated tracing outermost so its duration covers the
            // full request and its `on_request_end` runs after inner hooks.
            // It does not observe PARSE or VALIDATE, so persisted operations
            // and `document_cache` remain the outermost parse/validation
            // instrumentations.
            insts.push(
                Arc::new(FederatedTracingInstrumentation::with_options(opts))
                    as Arc<dyn Instrumentation>,
            );
        }
        if let Some(persisted) = persisted_operations {
            insts.push(Arc::clone(persisted) as Arc<dyn Instrumentation>);
        }
        if let Some(cache) = document_cache {
            insts.push(Arc::clone(cache) as Arc<dyn Instrumentation>);
        }
        insts.extend(user_instrumentations);
        Some(Arc::from(insts))
    }
}

/// Take one step of the build's lifecycle (`lifecycle::transition`); the
/// build only sends events its stage accepts.
fn advance(stage: Stage, event: BuildEvent) -> Stage {
    transition(stage, event)
        .unwrap_or_else(|| unreachable!("build event {event:?} in stage {stage:?}"))
}

fn push_federation_diags(diags: &mut Vec<Diagnostic>, e: FederationError) {
    for d in e.diagnostics {
        if d.code == artemis_federation::DiagnosticCode::InvalidSchema {
            diags.push(Diagnostic::new(DiagnosticCode::InvalidSchema, d.message));
        } else {
            diags.push(Diagnostic::new(
                DiagnosticCode::Federation,
                format!("[{}] {}", d.code.as_str(), d.message),
            ));
        }
    }
}

fn apply_wirings(
    schema: &mut Schema,
    federated: bool,
    wirings: &[(String, Arc<dyn DirectiveWiring>)],
    diags: &mut Vec<Diagnostic>,
) {
    let wiring_for = |name: &str| wirings.iter().find(|(n, _)| n == name).map(|(_, w)| w);
    let query = schema.query_type_name().to_owned();
    let subscription = schema.subscription_type_name().map(str::to_owned);
    let mut updates = Vec::new();
    let mut arg_sites = Vec::new();
    for (type_name, def) in schema.types() {
        let TypeDef::Object(object) = def else {
            continue;
        };
        if is_introspection_type(type_name) {
            continue;
        }
        for field in object.fields.values() {
            if federated
                && *type_name == query
                && matches!(field.name.as_str(), "_service" | "_entities")
            {
                continue;
            }
            arg_sites.clear();
            for arg in field.arguments.values() {
                for d in &arg.directives {
                    if let Some(w) = wiring_for(&d.name) {
                        arg_sites.push((d, arg, w));
                    }
                }
            }
            // Wrap innermost-to-outermost: Field -> Argument (reversed so
            // declaration order runs outside-in on entry) -> Object.
            // Request entry therefore runs Object -> Argument -> Field -> FieldResolver.
            let sites = field
                .directives
                .iter()
                .filter_map(|d| {
                    wiring_for(&d.name).map(|w| (d, DirectiveTarget::FieldDefinition, None, w))
                })
                .chain(
                    arg_sites
                        .iter()
                        .rev()
                        .map(|&(d, arg, w)| (d, DirectiveTarget::ArgumentDefinition, Some(arg), w)),
                )
                .chain(object.directives.iter().filter_map(|d| {
                    wiring_for(&d.name).map(|w| (d, DirectiveTarget::Object, None, w))
                }));
            let mut resolver: Option<Arc<dyn FieldResolver>> = None;
            for (directive, location, argument, wiring) in sites {
                let current = resolver.take().unwrap_or_else(|| {
                    schema
                        .resolvers()
                        .field_resolver(type_name, &field.name)
                        .cloned()
                        .unwrap_or_else(|| {
                            if subscription.as_deref() == Some(type_name.as_str()) {
                                // Without an event resolver the event is the
                                // root subscription field's value.
                                Arc::new(EventValue)
                            } else {
                                Arc::new(PropertyResolver)
                            }
                        })
                });
                let site = DirectiveSite {
                    schema,
                    type_name,
                    field,
                    argument,
                    directive,
                    location,
                };
                match wiring.wire_field(&site, current) {
                    Ok(r) => resolver = Some(r),
                    Err(message) => {
                        diags.push(
                            Diagnostic::new(DiagnosticCode::DirectiveWiringFailed, message)
                                .at(format!("@{} on {}", directive.name, site.coordinate())),
                        );
                        break;
                    }
                }
            }
            if let Some(r) = resolver {
                updates.push((type_name.clone(), field.name.clone(), r));
            }
        }
    }
    drop(arg_sites);
    let registry = schema.resolvers_mut();
    // `register_resolver_impl` atomically replaces any `FieldEntry::ListStream` entry
    // with the directive-wrapped `FieldEntry::Field` (which wraps the prior
    // `CollectListStream` fallback), so `@stream` runs the directive rather
    // than bypassing it.
    for (t, f, r) in updates {
        registry.register_resolver_impl(t, f, r);
    }
}

/// The default event resolver a root subscription field has without a
/// registered event resolver: the event (the parent value) is the field's
/// value. Directive wirings on root subscription fields wrap it.
struct EventValue;

impl FieldResolver for EventValue {
    #[inline]
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::ready_value(Ok(ctx.parent.clone()))
    }

    #[inline]
    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        Some(ResolveFuture::ready_value(Ok(ctx.parent.clone())))
    }
}

/// Registration checks against the SDL index and federation metadata.
struct Verifier<'a> {
    index: &'a SchemaIndex,
    known: bool,
    federated: bool,
    metadata: Option<&'a SubgraphMetadata>,
    diags: &'a mut Vec<Diagnostic>,
}

impl<'a> Verifier<'a> {
    fn resolve_target<'t>(&mut self, target: &'t Target, field: &str) -> Option<&'t str>
    where
        'a: 't,
    {
        match target {
            Target::Type(t) => Some(t),
            Target::Root(op) => {
                if let Some(t) = self.index.root(*op) {
                    Some(t)
                } else {
                    if self.known {
                        self.diags.push(
                            Diagnostic::new(
                                DiagnosticCode::UnknownType,
                                format!("the schema has no {} root type", op.as_str()),
                            )
                            .at(format!("{}.{field}", target.describe())),
                        );
                    }
                    None
                }
            }
        }
    }

    /// `true` if `type_name.field` is an object field resolvers may target.
    fn check_field(&mut self, type_name: &str, field: &str) -> bool {
        if !self.known {
            return true;
        }
        let coordinate = || format!("{type_name}.{field}");
        let is_query = self.index.root(OperationType::Query) == Some(type_name);
        if self.federated && is_query && matches!(field, "_service" | "_entities") {
            self.diags.push(
                Diagnostic::new(
                    DiagnosticCode::ReservedField,
                    "this field is provided by the federation support; register entity \
                     resolvers with ServerBuilder::entity* instead",
                )
                .at(coordinate()),
            );
            return false;
        }
        let Some(t) = self.index.get(type_name) else {
            self.diags.push(
                Diagnostic::new(
                    DiagnosticCode::UnknownType,
                    format!(
                        "the schema has no type \"{type_name}\".{}",
                        hint(type_name, self.index.type_names())
                    ),
                )
                .at(coordinate()),
            );
            return false;
        };
        if t.kind != Kind::Object {
            let mut message = format!(
                "\"{type_name}\" is {}; field resolvers are registered on object types",
                t.kind.describe()
            );
            if t.kind == Kind::Interface {
                let implementers: Vec<_> = self.index.implementers(type_name).collect();
                if !implementers.is_empty() {
                    let _ = write!(
                        message,
                        " (register it on the implementing types: {})",
                        implementers.join(", ")
                    );
                }
            }
            self.diags
                .push(Diagnostic::new(DiagnosticCode::NotAnObjectType, message).at(coordinate()));
            return false;
        }
        if self.index.field(t, field).is_none() {
            self.diags.push(
                Diagnostic::new(
                    DiagnosticCode::UnknownField,
                    format!(
                        "type \"{type_name}\" has no field \"{field}\".{}",
                        hint(
                            field,
                            self.index.type_fields(t).map(|f| self.index.field_name(f))
                        )
                    ),
                )
                .at(coordinate()),
            );
            return false;
        }
        true
    }

    /// `true` unless a field registration of `kind` contradicts whether
    /// `type_name` is the subscription root.
    fn check_field_kind(&mut self, type_name: &str, field: &str, kind: FieldKind) -> bool {
        if !self.known {
            return true;
        }
        let on_subscription_root = self.index.root(OperationType::Subscription) == Some(type_name);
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
        self.diags
            .push(Diagnostic::new(code, message).at(format!("{type_name}.{field}")));
        false
    }

    /// `true` if `type_name.field` (a known object field) is a list field.
    fn check_list(&mut self, type_name: &str, field: &str) -> bool {
        if !self.known {
            return true;
        }
        let is_list = self
            .index
            .get(type_name)
            .and_then(|t| self.index.field(t, field))
            .is_some_and(|f| f.is_list);
        if !is_list {
            self.diags.push(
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

    /// `true` if `type_name` is the subscription root (where subscribe
    /// resolvers belong).
    fn check_subscription_root(&mut self, type_name: &str, field: &str) -> bool {
        if !self.known || self.index.root(OperationType::Subscription) == Some(type_name) {
            return true;
        }
        let message = match self.index.root(OperationType::Subscription) {
            Some(root) => format!(
                "subscribe resolvers are registered on root subscription fields (type \
                 \"{root}\"); this field is not one (register a field resolver instead)"
            ),
            None => "subscribe resolvers are registered on root subscription fields, and the \
                     schema has no subscription root type (register a field resolver instead)"
                .to_owned(),
        };
        self.diags.push(
            Diagnostic::new(DiagnosticCode::NotASubscriptionField, message)
                .at(format!("{type_name}.{field}")),
        );
        false
    }

    fn is_external(&self, f: &crate::sdl::IndexedField) -> bool {
        if !self.federated {
            return false;
        }
        self.index.field_directives(f).any(|d| match self.metadata {
            Some(m) => m.spec.directive_for_local_name(d) == Some(FederationDirective::External),
            None => d == "external",
        })
    }

    fn check_required(
        &mut self,
        req: Requirements,
        has_resolver: &dyn Fn(&str, &str) -> bool,
        has_subscribe_resolver: &dyn Fn(&str, &str) -> bool,
        defaulted: &FastHashSet<(&str, &str)>,
    ) {
        let subscription_root = self.index.root(OperationType::Subscription);
        for (type_name, t) in self.index.types() {
            if t.kind != Kind::Object {
                continue;
            }
            if subscription_root == Some(type_name) {
                // Root subscription fields need a subscribe resolver, not a
                // field resolver (a field resolver there is reported by
                // `check_field_kind`).
                if !req.root_fields {
                    continue;
                }
                for f in self.index.type_fields(t) {
                    let fname = self.index.field_name(f);
                    if !has_subscribe_resolver(type_name, fname) {
                        self.diags.push(
                            Diagnostic::new(
                                DiagnosticCode::MissingSubscribeResolver,
                                "no subscribe resolver is registered: a subscription field's \
                                 events come from a source stream (register one with \
                                 ServerBuilder::subscription)",
                            )
                            .at(format!("{type_name}.{fname}")),
                        );
                    }
                }
                continue;
            }
            let is_root = self.index.is_root(type_name);
            for f in self.index.type_fields(t) {
                // Most fields can never be required: decide that before
                // looking the field up.
                let reason = if is_root && req.root_fields {
                    "root fields have no parent object for the default property resolver to read"
                } else if f.has_arguments && req.fields_with_arguments {
                    "the field declares arguments, which the default property resolver ignores"
                } else {
                    continue;
                };
                let fname = self.index.field_name(f);
                if has_resolver(type_name, fname)
                    || defaulted.contains(&(type_name, fname))
                    || self.is_external(f)
                {
                    continue;
                }
                self.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::MissingResolver,
                        format!(
                            "no resolver is registered: {reason} (register one, or declare the \
                             field with ServerBuilder::property_field)"
                        ),
                    )
                    .at(format!("{type_name}.{fname}")),
                );
            }
        }
    }

    fn check_abstract(&mut self, name: &str) -> bool {
        if !self.known {
            return true;
        }
        match self.index.get(name) {
            Some(t) if matches!(t.kind, Kind::Interface | Kind::Union) => true,
            Some(t) => {
                self.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::NotAnAbstractType,
                        format!(
                            "\"{name}\" is {}; type resolvers are registered on interfaces and unions",
                            t.kind.describe()
                        ),
                    )
                    .at(name),
                );
                false
            }
            None => {
                self.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::UnknownType,
                        format!(
                            "the schema has no type \"{name}\".{}",
                            hint(name, self.index.type_names())
                        ),
                    )
                    .at(name),
                );
                false
            }
        }
    }

    fn check_scalar(&mut self, name: &str) -> bool {
        if !self.known {
            return true;
        }
        let problem = if is_builtin_scalar(name) {
            Some(format!(
                "\"{name}\" is a built-in scalar and cannot be replaced"
            ))
        } else {
            match self.index.get(name) {
                Some(t) if t.kind == Kind::Scalar => None,
                Some(t) => Some(format!("\"{name}\" is {}, not a scalar", t.kind.describe())),
                None => Some(format!(
                    "the schema declares no scalar \"{name}\".{}",
                    hint(
                        name,
                        self.index
                            .types()
                            .filter(|(_, t)| t.kind == Kind::Scalar)
                            .map(|(n, _)| n)
                    )
                )),
            }
        };
        if let Some(message) = problem {
            self.diags
                .push(Diagnostic::new(DiagnosticCode::NotACustomScalar, message).at(name));
            false
        } else {
            true
        }
    }

    fn check_scalars_implemented(&mut self, implemented: &FastHashSet<&str>) {
        for (name, t) in self.index.types() {
            let federation_scalar = self.federated
                && (name.starts_with('_')
                    || name.starts_with("link__")
                    || name.starts_with("federation__")
                    || name == "FieldSet");
            if t.kind == Kind::Scalar
                && !is_builtin_scalar(name)
                && !federation_scalar
                && !implemented.contains(name)
            {
                self.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::MissingScalar,
                        "no implementation is registered for this custom scalar (register one \
                         with ServerBuilder::scalar)",
                    )
                    .at(name),
                );
            }
        }
    }

    fn check_entity(&mut self, name: &str) -> bool {
        let Some(metadata) = self.metadata else {
            return true;
        };
        match metadata.entity(name) {
            Some(e) if e.is_resolvable() => true,
            Some(_) => {
                self.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::NotAnEntityType,
                        "all of this entity's keys are resolvable: false, so the router never \
                         sends its representations to this subgraph",
                    )
                    .at(name),
                );
                false
            }
            None => {
                let what = match self.index.get(name) {
                    Some(_) => format!("\"{name}\" is not an entity type (it has no @key)"),
                    None => format!("the schema has no type \"{name}\""),
                };
                self.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::NotAnEntityType,
                        format!(
                            "{what}.{}",
                            hint(name, metadata.entities.keys().map(String::as_str))
                        ),
                    )
                    .at(name),
                );
                false
            }
        }
    }

    fn check_entity_key(&mut self, type_name: &str, key_field: &str) -> bool {
        let Some(entity) = self.metadata.and_then(|m| m.entity(type_name)) else {
            return true;
        };
        if entity
            .keys
            .iter()
            .filter(|k| k.resolvable)
            .any(|k| field_set_has_top_field(k.fields.selections(), key_field))
        {
            return true;
        }
        let has_unresolvable = entity.keys.iter().any(|k| !k.resolvable);
        let available_keys = entity
            .keys
            .iter()
            .filter(|k| k.resolvable)
            .map(|k| format!("@key(fields: \"{}\")", k.fields.source()))
            .collect::<Vec<_>>()
            .join(", ");
        let mut candidates = Vec::new();
        for k in entity.keys.iter().filter(|k| k.resolvable) {
            collect_top_fields(k.fields.selections(), &mut candidates);
        }
        let qualifier = if has_unresolvable {
            "resolvable @key"
        } else {
            "@key"
        };
        self.diags.push(
            Diagnostic::new(
                DiagnosticCode::NotAnEntityKey,
                format!(
                    "\"{key_field}\" is not part of any {qualifier} on \"{type_name}\" \
                     (available keys: {available_keys}).{}",
                    hint(key_field, candidates),
                ),
            )
            .at(format!("{type_name}.{key_field}")),
        );
        false
    }

    fn check_entities_resolved(&mut self, registered: &FastHashSet<&str>) {
        let Some(metadata) = self.metadata else {
            return;
        };
        for e in metadata.entities.values() {
            if e.is_resolvable() && !registered.contains(e.name.as_str()) {
                self.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::MissingEntityResolver,
                        "this entity type has a resolvable @key but no entity resolver (register \
                         one with ServerBuilder::entity / entity_batch / entity_loader, or \
                         entity_from_representation if its fields come from the representation)",
                    )
                    .at(e.name.clone()),
                );
            }
        }
    }
}

fn field_set_has_top_field(selections: &[FieldSetSelection], field: &str) -> bool {
    selections.iter().any(|s| match s {
        FieldSetSelection::Field { name, .. } => name == field,
        FieldSetSelection::InlineFragment { selections, .. } => {
            field_set_has_top_field(selections, field)
        }
    })
}

fn collect_top_fields<'a>(selections: &'a [FieldSetSelection], out: &mut Vec<&'a str>) {
    for s in selections {
        match s {
            FieldSetSelection::Field { name, .. } => out.push(name.as_str()),
            FieldSetSelection::InlineFragment { selections, .. } => {
                collect_top_fields(selections, out);
            }
        }
    }
}
