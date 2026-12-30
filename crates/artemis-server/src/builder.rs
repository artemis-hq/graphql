//! [`ServerBuilder`]: SDL, registrations, and startup verification.

mod build;
mod register;
mod registrations;
mod verify;
mod wire;

pub use wire::SchemaWiringContext;

use std::any::{TypeId, type_name};
use std::collections::{HashMap, HashSet};
use std::error::Error as StdError;
use std::future::Future;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use artemis_core::incremental::ListStreamResolver;
use artemis_core::{
    ApqConfig, CacheControlOptions, DEFAULT_MAX_DEPTH, DEFAULT_PARSE_OPTIONS, DocumentCache,
    DocumentCacheConfig, FieldDef, FieldError, FieldResolver, Instrumentation, ObjectType,
    ParseOptions, PersistedOperations, ResolverRegistry, Schema, SchemaBuilder,
    SchemaValidationOptions, Stream, SubscriptionResolver, Timer, TrustedOperationsConfig,
};
#[cfg(doc)]
use artemis_core::{CACHE_CONTROL_DIRECTIVE_SDL, CacheControlInstrumentation};
#[cfg(doc)]
use artemis_dataloader::DataLoader;
use artemis_dataloader::{BatchLoader, LoaderObserver};
use artemis_federation::{
    EntityResolver, FederatedTracingOptions, FederationValidationOptions, SubgraphMetadata,
    TransformedSubgraph,
};
use artemis_parser::{self as ast, OperationType};

#[cfg(doc)]
use crate::context::EntityCtx;
use crate::context::{AppData, Ctx, LoaderObserverFactory, Shared};
use crate::diagnostics::Diagnostic;
use crate::directive::DirectiveWiring;
use crate::entity::{EntityKey, LoaderEntity};
use crate::error::{
    Error, ErrorOrigin, FallbackErrorMapper, FieldErrorTransformer, InternalErrorHook,
    RegisteredMapper, ToFieldError, UnmappedErrorContext, mapper_for,
};
use crate::handler::{
    AsyncCtxFn, AsyncEntityCtxFn, FieldItem, FieldOutput, build_entity_async_fn,
    build_subscription_async_fn, marker,
};
use crate::loaders::{LoaderFactory, LoaderLookup, LoaderType};
use crate::local::IntoResolvedValue;
use crate::registration::Registration;
use crate::sdl::{FnvBuildHasher, SdlSource, read_path};
#[cfg(doc)]
use crate::server::Server;
use crate::subscription::IntoEvent;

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

    /// Skip startup requirement checks for schema elements carrying
    /// `@tag(name: tag)` (including federated aliases such as `@federation__tag`).
    ///
    /// A `@tag` on a base type definition or a fieldless `extend type` applies
    /// to the whole type; a `@tag` on a field-bearing `extend type ... { ... }`
    /// is scoped to the fields (and `@key`s) declared in that extension block
    /// rather than masking sibling extensions or base fields. An entity is
    /// ignored when the type itself is tagged or when every resolvable `@key`
    /// on it comes from a tagged block.
    #[must_use]
    pub fn ignore_tag(self, tag: impl Into<String>) -> FilteredRequirements {
        FilteredRequirements::from(self).ignore_tag(tag)
    }

    /// Skip startup requirement checks for the named type (fields on that type,
    /// entity resolvers for it, or a custom scalar of that name).
    #[must_use]
    pub fn ignore_type(self, type_name: impl Into<String>) -> FilteredRequirements {
        FilteredRequirements::from(self).ignore_type(type_name)
    }

    /// Skip startup requirement checks for any field where `predicate(object, field)`
    /// returns `true`.
    #[must_use]
    pub fn ignore_field_when<F>(self, predicate: F) -> FilteredRequirements
    where
        F: Fn(&ObjectType, &FieldDef) -> bool + Send + Sync + 'static,
    {
        FilteredRequirements::from(self).ignore_field_when(predicate)
    }

    /// Skip startup requirement checks for any object entity where
    /// `predicate(object)` returns `true`.
    #[must_use]
    pub fn ignore_entity_when<F>(self, predicate: F) -> FilteredRequirements
    where
        F: Fn(&ObjectType) -> bool + Send + Sync + 'static,
    {
        FilteredRequirements::from(self).ignore_entity_when(predicate)
    }

    /// Skip startup requirement checks for any field where
    /// `predicate(ctx, object, field)` returns `true`.
    ///
    /// Unlike [`Self::ignore_field_when`], the predicate receives a
    /// [`RequirementContext`] providing the built [`Schema`] and optional
    /// federation [`SubgraphMetadata`], allowing predicates to inspect a
    /// field's return type, directives, or entity resolvability without
    /// parsing the SDL twice.
    #[must_use]
    pub fn ignore_field_with_schema<F>(self, predicate: F) -> FilteredRequirements
    where
        F: Fn(&RequirementContext<'_>, &ObjectType, &FieldDef) -> bool + Send + Sync + 'static,
    {
        FilteredRequirements::from(self).ignore_field_with_schema(predicate)
    }

    /// Skip startup requirement checks for any object entity where
    /// `predicate(ctx, object)` returns `true`.
    ///
    /// Unlike [`Self::ignore_entity_when`], the predicate receives a
    /// [`RequirementContext`] providing the built [`Schema`] and optional
    /// federation [`SubgraphMetadata`].
    #[must_use]
    pub fn ignore_entity_with_schema<F>(self, predicate: F) -> FilteredRequirements
    where
        F: Fn(&RequirementContext<'_>, &ObjectType) -> bool + Send + Sync + 'static,
    {
        FilteredRequirements::from(self).ignore_entity_with_schema(predicate)
    }
}

/// Context passed to schema-aware [`FilteredRequirements`] predicates
/// ([`FilteredRequirements::ignore_field_with_schema`] and
/// [`FilteredRequirements::ignore_entity_with_schema`]).
#[derive(Debug, Clone, Copy)]
pub struct RequirementContext<'a> {
    schema: &'a Schema,
    federation_metadata: Option<&'a SubgraphMetadata>,
}

impl<'a> RequirementContext<'a> {
    #[inline]
    pub(crate) const fn new(
        schema: &'a Schema,
        federation_metadata: Option<&'a SubgraphMetadata>,
    ) -> Self {
        Self {
            schema,
            federation_metadata,
        }
    }

    /// The merged, validated executable [`Schema`].
    #[inline]
    pub const fn schema(&self) -> &'a Schema {
        self.schema
    }

    /// Federation subgraph metadata (`Some` for federation subgraphs, `None`
    /// for plain GraphQL schemas).
    #[inline]
    pub const fn federation_metadata(&self) -> Option<&'a SubgraphMetadata> {
        self.federation_metadata
    }
}

type FieldReqPredicate = Arc<dyn Fn(&ObjectType, &FieldDef) -> bool + Send + Sync>;
type EntityReqPredicate = Arc<dyn Fn(&ObjectType) -> bool + Send + Sync>;
type SchemaFieldReqPredicate =
    Arc<dyn Fn(&RequirementContext<'_>, &ObjectType, &FieldDef) -> bool + Send + Sync>;
type SchemaEntityReqPredicate =
    Arc<dyn Fn(&RequirementContext<'_>, &ObjectType) -> bool + Send + Sync>;

/// Startup [`Requirements`] extended with composable tag, type, and predicate
/// filters so shared multi-subgraph schemas keep strict build-time validation
/// on owned fields and entities while ignoring unowned ones.
///
/// Created directly via [`FilteredRequirements::default`] /
/// [`FilteredRequirements::from`] or fluently from [`Requirements`] (for
/// example `Requirements::default().ignore_tag("internal").ignore_type("Mutation")`).
///
/// Filters only silence missing-registration diagnostics: a registration that
/// does not match the schema still fails the build. Tag and predicate filters
/// are evaluated against the built schema, so if the SDL itself is invalid,
/// [`ServerBuilder::build`] reports those errors first and any missing
/// registrations once the schema builds.
#[derive(Clone, Default)]
pub struct FilteredRequirements {
    pub(crate) base: Requirements,
    pub(crate) ignored_tags: Vec<String>,
    pub(crate) ignored_types: Vec<String>,
    pub(crate) field_predicates: Vec<FieldReqPredicate>,
    pub(crate) entity_predicates: Vec<EntityReqPredicate>,
    pub(crate) schema_field_predicates: Vec<SchemaFieldReqPredicate>,
    pub(crate) schema_entity_predicates: Vec<SchemaEntityReqPredicate>,
}

impl std::fmt::Debug for FilteredRequirements {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FilteredRequirements")
            .field("base", &self.base)
            .field("ignored_tags", &self.ignored_tags)
            .field("ignored_types", &self.ignored_types)
            .field("field_predicate_count", &self.field_predicates.len())
            .field("entity_predicate_count", &self.entity_predicates.len())
            .field(
                "schema_field_predicate_count",
                &self.schema_field_predicates.len(),
            )
            .field(
                "schema_entity_predicate_count",
                &self.schema_entity_predicates.len(),
            )
            .finish()
    }
}

impl From<Requirements> for FilteredRequirements {
    fn from(base: Requirements) -> Self {
        Self {
            base,
            ignored_tags: Vec::new(),
            ignored_types: Vec::new(),
            field_predicates: Vec::new(),
            entity_predicates: Vec::new(),
            schema_field_predicates: Vec::new(),
            schema_entity_predicates: Vec::new(),
        }
    }
}

impl FilteredRequirements {
    /// Return the underlying [`Requirements`] flags.
    #[inline]
    pub const fn requirements(&self) -> Requirements {
        self.base
    }

    /// Set whether root operation fields require resolvers.
    #[must_use]
    pub const fn root_fields(mut self, required: bool) -> Self {
        self.base.root_fields = required;
        self
    }

    /// Set whether object fields declaring arguments require resolvers.
    #[must_use]
    pub const fn fields_with_arguments(mut self, required: bool) -> Self {
        self.base.fields_with_arguments = required;
        self
    }

    /// Set whether resolvable entity types require entity resolvers.
    #[must_use]
    pub const fn entity_resolvers(mut self, required: bool) -> Self {
        self.base.entity_resolvers = required;
        self
    }

    /// Set whether custom scalars require implementations.
    #[must_use]
    pub const fn scalars(mut self, required: bool) -> Self {
        self.base.scalars = required;
        self
    }

    /// Skip startup requirement checks for schema elements carrying
    /// `@tag(name: tag)` (including federated aliases such as `@federation__tag`).
    ///
    /// A `@tag` on a base type definition or a fieldless `extend type` applies
    /// to the whole type; a `@tag` on a field-bearing `extend type ... { ... }`
    /// is scoped to the fields (and `@key`s) declared in that extension block
    /// rather than masking sibling extensions or base fields. An entity is
    /// ignored when the type itself is tagged or when every resolvable `@key`
    /// on it comes from a tagged block.
    #[must_use]
    pub fn ignore_tag(mut self, tag: impl Into<String>) -> Self {
        self.ignored_tags.push(tag.into());
        self
    }

    /// Skip startup requirement checks for the named type (fields on that type,
    /// entity resolvers for it, or a custom scalar of that name).
    #[must_use]
    pub fn ignore_type(mut self, type_name: impl Into<String>) -> Self {
        self.ignored_types.push(type_name.into());
        self
    }

    /// Skip startup requirement checks for any field where `predicate(object, field)`
    /// returns `true`.
    #[must_use]
    pub fn ignore_field_when<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&ObjectType, &FieldDef) -> bool + Send + Sync + 'static,
    {
        self.field_predicates.push(Arc::new(predicate));
        self
    }

    /// Skip startup requirement checks for any object entity where
    /// `predicate(object)` returns `true`.
    #[must_use]
    pub fn ignore_entity_when<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&ObjectType) -> bool + Send + Sync + 'static,
    {
        self.entity_predicates.push(Arc::new(predicate));
        self
    }

    /// Skip startup requirement checks for any field where
    /// `predicate(ctx, object, field)` returns `true`.
    ///
    /// Unlike [`Self::ignore_field_when`], the predicate receives a
    /// [`RequirementContext`] providing the built [`Schema`] and optional
    /// federation [`SubgraphMetadata`], allowing predicates to inspect a
    /// field's return type, directives, or entity resolvability without
    /// parsing the SDL twice.
    #[must_use]
    pub fn ignore_field_with_schema<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&RequirementContext<'_>, &ObjectType, &FieldDef) -> bool + Send + Sync + 'static,
    {
        self.schema_field_predicates.push(Arc::new(predicate));
        self
    }

    /// Skip startup requirement checks for any object entity where
    /// `predicate(ctx, object)` returns `true`.
    ///
    /// Unlike [`Self::ignore_entity_when`], the predicate receives a
    /// [`RequirementContext`] providing the built [`Schema`] and optional
    /// federation [`SubgraphMetadata`].
    #[must_use]
    pub fn ignore_entity_with_schema<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&RequirementContext<'_>, &ObjectType) -> bool + Send + Sync + 'static,
    {
        self.schema_entity_predicates.push(Arc::new(predicate));
        self
    }

    /// `true` if a filter can only be evaluated against the built schema.
    #[inline]
    pub(crate) const fn needs_schema(&self) -> bool {
        !self.ignored_tags.is_empty()
            || !self.field_predicates.is_empty()
            || !self.entity_predicates.is_empty()
            || !self.schema_field_predicates.is_empty()
            || !self.schema_entity_predicates.is_empty()
    }

    #[inline]
    pub(crate) fn ignores_type(&self, type_name: &str) -> bool {
        self.ignored_types.iter().any(|t| t == type_name)
    }

    #[inline]
    pub(crate) fn ignores_field(
        &self,
        ctx: &RequirementContext<'_>,
        obj: &ObjectType,
        field: &FieldDef,
    ) -> bool {
        self.field_predicates.iter().any(|p| p(obj, field))
            || self
                .schema_field_predicates
                .iter()
                .any(|p| p(ctx, obj, field))
    }

    #[inline]
    pub(crate) fn ignores_entity(&self, ctx: &RequirementContext<'_>, obj: &ObjectType) -> bool {
        self.entity_predicates.iter().any(|p| p(obj))
            || self.schema_entity_predicates.iter().any(|p| p(ctx, obj))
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
type SchemaWirer = Box<dyn FnOnce(&mut SchemaWiringContext<'_>)>;

/// Whether a registered scalar implementation must be declared in the schema
/// or should be installed only when declared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScalarRegistrationMode {
    /// The schema must declare the custom scalar
    /// ([`ServerBuilder::scalar`], [`ServerBuilder::scalar_impl`]).
    Required,
    /// Install if the schema declares the custom scalar; silently skip when no
    /// type with that name is declared ([`ServerBuilder::scalar_if_declared`],
    /// [`ServerBuilder::scalar_impl_if_declared`]).
    IfDeclared,
}

/// A custom scalar coercer registration on [`ServerBuilder`].
pub(crate) struct ScalarRegistration {
    pub(crate) name: String,
    pub(crate) mode: ScalarRegistrationMode,
    pub(crate) install: InstallScalar,
}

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

struct MultiEntityRegistration {
    type_names: Vec<String>,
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
/// `introspection` to `true`.
struct IntrospectionSetting(bool);

impl Default for IntrospectionSetting {
    fn default() -> Self {
        Self(true)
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

/// Explicit persisted-operations configuration state on [`ServerBuilder`]
/// (`DecidePersisted` in `spec/Pipeline.tla`), replacing three independent
/// `Option` fields with one sum type.
#[derive(Default)]
enum PersistedConfig {
    #[default]
    None,
    Explicit(Arc<PersistedOperations>),
    Trusted(TrustedOperationsConfig),
    Apq(ApqConfig),
    TrustedAndApq(TrustedOperationsConfig, ApqConfig),
    /// `persisted_operations(...)` combined with `apq(...)` or
    /// `trusted_operations(...)`.
    ConflictExplicitCombined,
}

impl PersistedConfig {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn with_apq(self, apq: ApqConfig) -> Self {
        match self {
            Self::None | Self::Apq(_) => Self::Apq(apq),
            Self::Trusted(trusted) | Self::TrustedAndApq(trusted, _) => {
                Self::TrustedAndApq(trusted, apq)
            }
            Self::Explicit(_) | Self::ConflictExplicitCombined => Self::ConflictExplicitCombined,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn with_trusted(self, trusted: TrustedOperationsConfig) -> Self {
        match self {
            Self::None | Self::Trusted(_) => Self::Trusted(trusted),
            Self::Apq(apq) | Self::TrustedAndApq(_, apq) => Self::TrustedAndApq(trusted, apq),
            Self::Explicit(_) | Self::ConflictExplicitCombined => Self::ConflictExplicitCombined,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn with_explicit(self, persisted: Arc<PersistedOperations>) -> Self {
        match self {
            Self::None | Self::Explicit(_) => Self::Explicit(persisted),
            Self::Trusted(_)
            | Self::Apq(_)
            | Self::TrustedAndApq(_, _)
            | Self::ConflictExplicitCombined => Self::ConflictExplicitCombined,
        }
    }
}

/// Explicit state of [`ServerBuilder::transformed_subgraph`] input (avoids
/// pairing `Option<TransformedSubgraph>` with a separate count).
#[derive(Default)]
enum TransformedInput {
    #[default]
    None,
    One(Box<TransformedSubgraph>),
    Multiple,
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
///   `subscription_event`, `entity`, `entity_batch`, `type_resolver`,
///   `default_type_resolver`, `scalar`, `map_error`): closure form; for
///   non-closure registrations (`loader`, `app_data`, `instrumentation`,
///   `document_cache`, `directive`), the primary owned or config form.
/// - **`sync_`** (`sync_resolver`, `sync_resolver_impl`): the synchronous-only
///   counterpart of the method without the prefix; `sync_resolver_impl` takes
///   a [`SyncFieldResolver`](crate::SyncFieldResolver).
/// - **`detached_`** (`detached_resolver_impl`): takes an `artemis-core`
///   [`DetachedCoreFieldResolver`](crate::DetachedCoreFieldResolver) returning
///   [`ResolveFuture`](crate::ResolveFuture) on the executor's detached fast
///   path.
/// - **`_async_fn`** (`resolver_async_fn`, `query_async_fn`,
///   `mutation_async_fn`, `subscription_async_fn`,
///   `subscription_event_async_fn`, `entity_async_fn`,
///   `entity_batch_async_fn`): takes a named `async fn` borrowing `&Ctx<'_>`
///   (or `&EntityCtx<'_>`) across `.await`, adapting it directly to the
///   borrowing async resolver path (`AsyncFieldResolver`, `AsyncStreamResolver`,
///   `AsyncEntityResolver`).
/// - **`_impl`** (`resolver_impl`, `query_impl`, `mutation_impl`,
///   `list_stream_impl`, `subscription_impl`, `subscription_event_impl`,
///   `entity_impl`, `type_resolver_impl`, `default_type_resolver_impl`,
///   `scalar_impl`, `scalar_impl_if_declared`, `map_error_impl`): takes a trait
///   implementation instead of a closure.
/// - **`_if_declared`** (`scalar_if_declared`, `scalar_impl_if_declared`):
///   installs the registration only if the schema declares the custom scalar,
///   silently skipping absent names while still rejecting built-in scalars and
///   non-scalar type names.
/// - **`_arc`** (`app_data_arc`): takes an already `Arc`-wrapped typed data
///   value (keyed by `TypeId::of::<T>()`, where `T` vs `Arc<T>` cannot be
///   disambiguated without annotations). Trait-object setters such as
///   [`instrumentation`](ServerBuilder::instrumentation) accept owned values,
///   `Arc<T>`, and `Arc<dyn Trait>` directly without a separate `_arc` method.
/// - **`_factory`** (`loader_factory`, `loader_factory_named`,
///   `loader_factory_with_data`, `loader_factory_with_context`,
///   `loader_factory_named_with_data`, `loader_factory_named_with_context`):
///   takes a per-request factory closure returning [`DataLoader`] instead of a
///   cloneable [`BatchLoader`].
/// - **`_named`** (`sdl_named`, `default_sdl_named`, `loader_factory_named`,
///   `entity_loader_named`, `entity_loader_named_typed`,
///   `entity_loader_named_with_key`, `entity_loader_named_try_with_key`):
///   registers under a string name.
/// - **`_typed`** (`entity_typed`, `entity_typed_async_fn`,
///   `entity_batch_typed`, `entity_batch_typed_async_fn`, `entity_loader_typed`,
///   `entity_loader_named_typed`): deserializes each federation
///   [`Representation`](artemis_federation::Representation) via
///   [`FromRepresentation`](crate::FromRepresentation) before invoking the
///   resolver or dataloader.
/// - **`_with_*` / `_try_with_*`** (`loader_with_config`,
///   `loader_factory_with_data`, `loader_factory_with_context`,
///   `entity_loader_with_key`, `entity_loader_named_with_key`,
///   `entity_loader_try_with_key`, `entity_loader_named_try_with_key`): takes
///   an extra configuration or closure (such as a custom or fallible key
///   projection for compound keys).
#[derive(Default)]
#[must_use]
pub struct ServerBuilder {
    sources: Vec<SchemaInput>,
    default_sources: Vec<SdlSource>,
    transformed: TransformedInput,
    read_errors: Vec<Diagnostic>,
    federation: FederationMode,
    requirements: FilteredRequirements,
    registrations: registrations::ResolverRegistrations,
    scalars: Vec<ScalarRegistration>,
    directives: Vec<(String, Arc<dyn DirectiveWiring>)>,
    schema_wirers: Vec<SchemaWirer>,
    loaders: Vec<LoaderFactory>,
    loader_observers: Vec<Arc<dyn LoaderObserver>>,
    loader_observer_factories: Vec<LoaderObserverFactory>,
    app: AppData,
    app_types: Vec<(TypeId, &'static str)>,
    mappers: Vec<(&'static str, RegisteredMapper)>,
    expose_internal: bool,
    internal_hook: Option<Arc<InternalErrorHook>>,
    fallback_error_mapper: Option<Arc<FallbackErrorMapper>>,
    field_error_transformers: Vec<Arc<FieldErrorTransformer>>,
    outer_instrumentations: Vec<Arc<dyn Instrumentation>>,
    instrumentations: Vec<Arc<dyn Instrumentation>>,
    document_cache: DocumentCacheSetting,
    federated_tracing: Option<FederatedTracingOptions>,
    cache_control: Option<CacheControlOptions>,
    persisted_config: PersistedConfig,
    parse_options: ParseOptionsSetting,
    max_depth: MaxDepthSetting,
    introspection: IntrospectionSetting,
    incremental_delivery: bool,
    schema_validation_options: SchemaValidationOptions,
    federation_validation_options: FederationValidationOptions,
    timeout: Option<Duration>,
    timer: Option<Arc<dyn Timer>>,
}

impl registrations::RegistrationSink for ServerBuilder {
    fn record_built_field(&mut self, target: Target, field: String, built: marker::BuiltField) {
        self.registrations.fields.push(FieldRegistration {
            target,
            field,
            kind: built.kind,
            make: built.make,
        });
    }

    fn record_built_subscribe(
        &mut self,
        target: Target,
        field: String,
        built: marker::BuiltSubscribeResolver,
    ) {
        self.registrations
            .subscribe_resolvers
            .push(SubscribeRegistration {
                target,
                field,
                make: built.make,
            });
    }

    fn record_default(&mut self, target: Target, field: String) {
        self.registrations.defaults.push((target, field));
    }

    fn record_type_resolver(&mut self, name: String, install: InstallTypeResolver) {
        self.registrations.type_resolvers.push((name, install));
    }

    fn record_default_type_resolver(&mut self, install: InstallTypeResolver) {
        self.registrations.default_type_resolvers.push(install);
    }

    fn record_entity(&mut self, type_name: String, make: EntityMake) {
        self.registrations
            .entities
            .push(EntityRegistration { type_name, make });
    }

    fn record_multi_entity(&mut self, type_names: Vec<String>, make: EntityMake) {
        self.registrations
            .multi_entities
            .push(MultiEntityRegistration { type_names, make });
    }

    fn record_default_entity(&mut self, make: EntityMake) {
        self.registrations.default_entities.push(make);
    }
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

    /// Add a default/base SDL document supplying fallback `scalar` and
    /// `directive` definitions (and optional federation `@link`).
    ///
    /// Unlike [`sdl`](Self::sdl) — which strictly rejects duplicate definitions
    /// across user sources — any `scalar` or `directive` definition in
    /// `default_sdl` is injected **only if not already declared** by the user's
    /// [`sdl`](Self::sdl) / [`sdl_named`](Self::sdl_named) /
    /// [`sdl_path`](Self::sdl_path) / [`sdl_paths`](Self::sdl_paths) /
    /// [`sdl_document`](Self::sdl_document) (including code-first
    /// [`Registration`]s) or an earlier `default_sdl` call.
    ///
    /// Registration order relative to user SDL calls does not matter: user
    /// declarations always win. A user `type`, `interface`, `union`, `enum`, or
    /// `input` with the same name as a default `scalar` also wins.
    ///
    /// Every other definition in a default SDL document (`type`, `interface`,
    /// `union`, `enum`, `input`, and all `extend ...` / `schema` definitions) is
    /// always included, so a clash with a user definition (or with another
    /// `default_sdl` document) of the same name is reported as a duplicate, as
    /// it is between two [`sdl`](Self::sdl) sources. A syntax error in a
    /// default SDL document fails the build like one in user SDL.
    ///
    /// If the default SDL contains a federation
    /// `@link`, it is merged with any user federation `@link` via
    /// [`artemis_federation::merge_federation_links_in_documents`].
    pub fn default_sdl(mut self, sdl: impl Into<String>) -> Self {
        self.default_sources.push(SdlSource {
            name: None,
            text: sdl.into(),
        });
        self
    }

    /// Add a named default/base SDL document (see [`default_sdl`](Self::default_sdl));
    /// `name` is used in syntax diagnostics if the SDL fails to parse.
    pub fn default_sdl_named(mut self, name: impl Into<String>, sdl: impl Into<String>) -> Self {
        self.default_sources.push(SdlSource {
            name: Some(name.into()),
            text: sdl.into(),
        });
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

    /// Supply a pre-transformed federation [`TransformedSubgraph`] (from
    /// [`TransformedSubgraph::from_sdl`] or
    /// [`TransformedSubgraph::from_documents`]), skipping SDL re-parsing and
    /// federation re-transformation during [`ServerBuilder::build`].
    ///
    /// Matches [`artemis_federation::SubgraphBuilder::add_transformed`]: useful
    /// when a caller inspects [`artemis_federation::SubgraphMetadata`]
    /// externally before building the server. Cannot be combined with
    /// [`sdl`](Self::sdl) / [`sdl_named`](Self::sdl_named) /
    /// [`sdl_document`](Self::sdl_document) / [`sdl_path`](Self::sdl_path) /
    /// [`sdl_paths`](Self::sdl_paths) / [`default_sdl`](Self::default_sdl),
    /// with a second `transformed_subgraph` call, or with
    /// [`FederationMode::Off`].
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn transformed_subgraph(mut self, transformed: TransformedSubgraph) -> Self {
        self.transformed = match self.transformed {
            TransformedInput::None => TransformedInput::One(Box::new(transformed)),
            TransformedInput::One(_) | TransformedInput::Multiple => TransformedInput::Multiple,
        };
        self
    }

    /// Register a schema-aware programmatic wiring callback that runs once
    /// during [`ServerBuilder::build`], right after the merged, validated
    /// [`artemis_core::Schema`] (and optional
    /// [`artemis_federation::SubgraphMetadata`]) has been constructed and
    /// before [`Requirements`] / [`FilteredRequirements`] verification and
    /// [`DirectiveWiring`] wrapping run.
    ///
    /// Callbacks compose in registration order and receive a
    /// [`SchemaWiringContext`] for inspecting the real merged schema
    /// (`ctx.schema().object_types()`, `field.has_tag(...)`, custom directives,
    /// `TypeRef`, etc.) and registering field, sync, subscription, type,
    /// default-type, and entity resolvers in a single build pass without
    /// parsing or validating the SDL twice.
    ///
    /// Zero overhead when unused.
    pub fn wire_schema<F>(mut self, f: F) -> Self
    where
        F: FnOnce(&mut SchemaWiringContext<'_>) + 'static,
    {
        self.schema_wirers.push(Box::new(f));
        self
    }

    /// Fallible variant of [`wire_schema`](Self::wire_schema): returning
    /// `Err(e)` records a
    /// [`DiagnosticCode::SchemaWiringFailed`](crate::DiagnosticCode::SchemaWiringFailed)
    /// diagnostic in [`crate::BuildError`] while continuing to collect any
    /// other startup diagnostics.
    pub fn try_wire_schema<F, E>(mut self, f: F) -> Self
    where
        F: FnOnce(&mut SchemaWiringContext<'_>) -> Result<(), E> + 'static,
        E: std::fmt::Display,
    {
        self.schema_wirers.push(Box::new(move |ctx| {
            if let Err(err) = f(ctx) {
                ctx.report_error(err.to_string());
            }
        }));
        self
    }

    /// Add an SDL file, or every `.graphql` / `.graphqls` / `.gql` file
    /// under a directory (recursively, in path order). Read errors are
    /// reported by [`ServerBuilder::build`] as
    /// [`DiagnosticCode::SdlRead`](crate::DiagnosticCode::SdlRead).
    ///
    /// Symlinked files and directories are followed. Within one call, each
    /// directory and file is read at most once by canonical path (the first
    /// path reaching it in sorted order wins), so symlink cycles terminate
    /// and a directory or file linked from several places is not loaded
    /// twice. Broken symlinks named like SDL files are read errors; other
    /// non-SDL entries are ignored.
    pub fn sdl_path(mut self, path: impl AsRef<Path>) -> Self {
        let mut loaded = Vec::new();
        read_path(path.as_ref(), &mut loaded, &mut self.read_errors);
        self.sources
            .extend(loaded.into_iter().map(SchemaInput::Sdl));
        self
    }

    /// Add several SDL files or directories, each read as by
    /// [`sdl_path`](Self::sdl_path) (deduplication applies within each path,
    /// not across them).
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

    /// Choose which fields, entities, and scalars must have resolvers or
    /// implementations (accepts either [`Requirements`] or
    /// [`FilteredRequirements`]).
    pub fn requirements(mut self, requirements: impl Into<FilteredRequirements>) -> Self {
        self.requirements = requirements.into();
        self
    }

    /// Configure GraphQL schema validation options for both standalone and
    /// federated schemas (default: strict specification compliance via
    /// [`SchemaValidationOptions::default`]).
    pub fn schema_validation_options(mut self, options: SchemaValidationOptions) -> Self {
        self.schema_validation_options = options;
        self
    }

    /// Configure Apollo Federation validation options for federated schemas
    /// (default: strict Federation v2 validation via
    /// [`FederationValidationOptions::default`]).
    pub fn federation_validation_options(mut self, options: FederationValidationOptions) -> Self {
        self.federation_validation_options = options;
        self
    }

    /// Convenience setter for
    /// [`FederationValidationOptions::allow_nested_external_requires`].
    ///
    /// When `true`, `@requires(fields: ...)` may traverse non-`@external`,
    /// non-`@key` composite fields as long as every selected leaf reaches an
    /// `@external` field (or type) along the path (default: `false`).
    pub fn allow_nested_external_requires(mut self, allow: bool) -> Self {
        self.federation_validation_options
            .allow_nested_external_requires = allow;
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
    ///
    /// When a [`fallback_error_mapper`](Self::fallback_error_mapper) is
    /// registered it builds the message instead, and this flag only reaches it
    /// as [`UnmappedErrorContext::expose_internal_errors`].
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

    /// Customize the [`FieldError`] returned to clients when an internal error
    /// is not claimed by any [`map_error`](Self::map_error) or
    /// [`map_error_impl`](Self::map_error_impl) mapper.
    ///
    /// [`on_internal_error`](Self::on_internal_error) still runs before this
    /// mapper, and calling this method again replaces the previous fallback
    /// mapper. When unset, Artemis returns `"Internal server error"` (or
    /// `error.to_string()` if [`expose_internal_errors`](Self::expose_internal_errors)
    /// is enabled) with `extensions.code = "INTERNAL_SERVER_ERROR"`. A fallback
    /// mapper replaces that error completely: no `extensions.code` is added
    /// unless the mapper (or the throw site) sets one.
    ///
    /// ```
    /// use artemis_server::{FieldError, Request, Server, Value};
    ///
    /// let server = Server::builder()
    ///     .sdl("type Query { boom: String }")
    ///     .fallback_error_mapper(|ctx| {
    ///         let msg = if ctx.expose_internal_errors {
    ///             ctx.error.to_string()
    ///         } else {
    ///             "Service unavailable".to_owned()
    ///         };
    ///         FieldError::new(msg).with_extension("errorType", Value::from("UNAVAILABLE"))
    ///     })
    ///     .query("boom", |_| -> Result<String, artemis_server::Error> {
    ///         Err(std::io::Error::other("secret").into())
    ///     })
    ///     .build()
    ///     .unwrap();
    ///
    /// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// let res = rt.block_on(server.execute(Request::new("{ boom }")));
    /// assert_eq!(res.errors[0].message, "Service unavailable");
    /// assert_eq!(
    ///     res.errors[0].extensions.get("errorType"),
    ///     Some(&Value::from("UNAVAILABLE"))
    /// );
    /// ```
    pub fn fallback_error_mapper<F>(mut self, f: F) -> Self
    where
        F: Fn(&UnmappedErrorContext<'_>) -> FieldError + Send + Sync + 'static,
    {
        self.fallback_error_mapper = Some(Arc::new(f));
        self
    }

    /// Transform or observe every [`FieldError`] the server's [`ErrorPolicy`](crate::ErrorPolicy)
    /// produces, after error mapping.
    ///
    /// Hooks run in registration order for [`ErrorOrigin::Public`],
    /// [`ErrorOrigin::Mapped`], and [`ErrorOrigin::UnmappedInternal`] errors,
    /// after any throw-site [`Error::with_extension`] / [`Error::with_code`]
    /// entries are merged.
    ///
    /// Errors that never pass through the policy do not reach these hooks, so
    /// do not rely on them alone to redact a whole response:
    ///
    /// - errors the executor creates itself (request errors, null in a non-null
    ///   field, built-in scalar coercion, timeouts, `_entities` input
    ///   or results the federation layer rejects);
    /// - [`FieldError`]s returned by `artemis-core`-level resolvers
    ///   ([`FieldResolver`], [`sync_resolver_impl`](Self::sync_resolver_impl)),
    ///   [`ScalarCoercer`](crate::ScalarCoercer)s and directive wirings.
    ///
    /// For a custom scalar's input errors, only the transformed message reaches
    /// the client: input coercion does not carry extensions.
    ///
    /// ```
    /// use artemis_server::{Error, ErrorOrigin, Request, Server, Value};
    ///
    /// let server = Server::builder()
    ///     .sdl("type Query { fail: String }")
    ///     .transform_field_error(|err, origin| {
    ///         let label = match origin {
    ///             ErrorOrigin::Public => "public",
    ///             ErrorOrigin::Mapped => "mapped",
    ///             ErrorOrigin::UnmappedInternal => "internal",
    ///         };
    ///         if !err.extensions.contains_key("origin") {
    ///             err.extensions
    ///                 .insert("origin".to_owned(), Value::from(label));
    ///         }
    ///     })
    ///     .query("fail", |_| -> Result<String, Error> { Err(Error::new("nope")) })
    ///     .build()
    ///     .unwrap();
    ///
    /// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// let res = rt.block_on(server.execute(Request::new("{ fail }")));
    /// assert_eq!(
    ///     res.errors[0].extensions.get("origin"),
    ///     Some(&Value::from("public"))
    /// );
    /// ```
    pub fn transform_field_error<F>(mut self, f: F) -> Self
    where
        F: Fn(&mut FieldError, ErrorOrigin) + Send + Sync + 'static,
    {
        self.field_error_transformers.push(Arc::new(f));
        self
    }

    /// Add an `artemis-core` [`Instrumentation`] (owned, `Arc<I>`, or
    /// `Arc<dyn Instrumentation>`) to every request, placed inside the built-in
    /// layers (`federated_tracing`, `persisted_operations`, and
    /// [`DocumentCache`]).
    ///
    /// Because inner instrumentations sit inside [`DocumentCache`], their
    /// `wrap_parse` hook and any
    /// [`ValidationCacheability::DocumentOnly`](artemis_core::ValidationCacheability::DocumentOnly)
    /// validation hooks are skipped on cache hits. To observe cache-hit parse
    /// and validation lifecycles (for example in a latency profiler or
    /// request-level telemetry wrapper), register the instrumentation with
    /// [`outer_instrumentation`](Self::outer_instrumentation) instead.
    pub fn instrumentation(mut self, instrumentation: impl Instrumentation + 'static) -> Self {
        self.instrumentations.push(instrumentation.into_shared());
        self
    }

    /// Register an `artemis-core` [`Instrumentation`] (owned, `Arc<I>`, or
    /// `Arc<dyn Instrumentation>`) in the outer ring — outside built-in
    /// federated tracing, persisted-operation resolution, and
    /// [`DocumentCache`].
    ///
    /// The assembled instrumentation onion runs outermost-to-innermost in this
    /// order:
    ///
    /// 1. `outer_instrumentation(...)` (in registration order)
    /// 2. `federated_tracing(...)` (if enabled)
    /// 3. persisted operations (`apq`, `trusted_operations`, or
    ///    `persisted_operations`, if enabled)
    /// 4. `document_cache` (if enabled)
    /// 5. `instrumentation(...)` (in registration order) and
    ///    `cache_control(...)` (if enabled)
    ///
    /// # Observing cache hits
    ///
    /// Placing a timing or telemetry observer in the outer ring lets it measure
    /// full request, parse/cache-lookup, and validation latency without
    /// interfering with [`DocumentCache`] or [`PersistedOperations`] storage:
    ///
    /// - **`wrap_parse`** runs on both misses and hits; inspect
    ///   [`ParseResult::is_validated`](artemis_core::ParseResult::is_validated)
    ///   on the result returned by `next.run(ctx)` (`false` on a fresh parse,
    ///   `true` on a validated cache or persisted-operation hit). To
    ///   distinguish [`DocumentCache`] hits specifically from
    ///   [`PersistedOperations`] hits or early rejections, inspect
    ///   [`RequestEndContext::document_cache_hit`](artemis_core::RequestEndContext::document_cache_hit),
    ///   [`ExecutionInfo::document_cache_hit`](artemis_core::ExecutionInfo::document_cache_hit),
    ///   or [`ExecuteContext::document_cache_hit`](artemis_core::ExecuteContext::document_cache_hit).
    /// - **`wrap_validate`** (when the instrumentation includes
    ///   [`InstrumentationPhases::VALIDATE`](artemis_core::InstrumentationPhases::VALIDATE))
    ///   still runs on cache hits with
    ///   [`ValidateContext::already_validated`](artemis_core::ValidateContext::already_validated)
    ///   returning `true`, while the built-in GraphQL validator and inner
    ///   [`ValidationCacheability::DocumentOnly`](artemis_core::ValidationCacheability::DocumentOnly)
    ///   hooks are skipped. Pure parse/request observers that do not need
    ///   per-hit validation callbacks can omit `InstrumentationPhases::VALIDATE`
    ///   from [`Instrumentation::phases`], or check `ctx.already_validated()`
    ///   inside `wrap_validate`.
    /// - If an outer instrumentation returns `true` from
    ///   [`Instrumentation::supplies_documents`],
    ///   [`Server::handles_persisted_requests`] reflects it just like an inner
    ///   instrumentation.
    pub fn outer_instrumentation(
        mut self,
        instrumentation: impl Instrumentation + 'static,
    ) -> Self {
        self.outer_instrumentations
            .push(instrumentation.into_shared());
        self
    }

    /// Conditionally add an inner `artemis-core` [`Instrumentation`] (owned,
    /// `Arc<I>`, or `Arc<dyn Instrumentation>`) when `instrumentation` is
    /// `Some`.
    ///
    /// When `None` is passed, this is a zero-cost no-op: nothing is pushed to
    /// the instrumentation list, preserving the uninstrumented fast path when
    /// no other hooks are installed.
    ///
    /// ```
    /// # use artemis_core::{Instrumentation, InstrumentationPhases};
    /// # use artemis_server::Server;
    /// struct Profiler;
    /// impl Instrumentation for Profiler {
    ///     fn phases(&self) -> InstrumentationPhases {
    ///         InstrumentationPhases::REQUEST
    ///     }
    /// }
    ///
    /// let enabled = false;
    /// let server = Server::builder()
    ///     .sdl("type Query { ok: Boolean! }")
    ///     .query("ok", |_| Ok(true))
    ///     .document_cache(None)
    ///     .optional_instrumentation(enabled.then_some(Profiler))
    ///     .build()
    ///     .unwrap();
    /// assert!(!server.has_instrumentations());
    /// ```
    pub fn optional_instrumentation<I: Instrumentation + 'static>(
        self,
        instrumentation: Option<I>,
    ) -> Self {
        match instrumentation {
            Some(i) => self.instrumentation(i),
            None => self,
        }
    }

    /// Conditionally add an outer `artemis-core` [`Instrumentation`] (owned,
    /// `Arc<I>`, or `Arc<dyn Instrumentation>`) when `instrumentation` is
    /// `Some` (see [`outer_instrumentation`](Self::outer_instrumentation) for
    /// ring ordering).
    ///
    /// When `None` is passed, this is a zero-cost no-op: nothing is pushed to
    /// the outer instrumentation list, preserving the uninstrumented fast path
    /// when no other hooks are installed.
    pub fn optional_outer_instrumentation<I: Instrumentation + 'static>(
        self,
        instrumentation: Option<I>,
    ) -> Self {
        match instrumentation {
            Some(i) => self.outer_instrumentation(i),
            None => self,
        }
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

    /// Enable or disable GraphQL introspection (`__schema` and `__type` on the
    /// query root type) for every request (default `true`).
    ///
    /// When set to `false`, any operation selecting `__schema` or `__type`
    /// (directly, aliased, inside inline fragments, or via reachable named
    /// fragments) is rejected before execution with
    /// [`codes::INTROSPECTION_DISABLED`](crate::codes::INTROSPECTION_DISABLED).
    /// `__typename` is always allowed.
    ///
    /// Enforced across [`Server::execute`], [`Server::subscribe`], and
    /// [`Server::execute_incremental`], including on [`DocumentCache`] hits,
    /// with zero overhead when enabled.
    pub fn introspection(mut self, enabled: bool) -> Self {
        self.introspection = IntrospectionSetting(enabled);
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
    /// When enabled, the cache is installed outside inner
    /// [`ServerBuilder::instrumentation`] hooks (and inside any
    /// [`ServerBuilder::outer_instrumentation`] hooks) so inner document-only
    /// validators (such as [`artemis_core::MaxDepthInstrumentation`] and
    /// [`artemis_core::MaxComplexityInstrumentation`]) run before a document is
    /// stored and are skipped on a hit, while outer hooks, per-request
    /// validation hooks
    /// ([`artemis_core::ValidationCacheability::PerRequest`], the default for
    /// custom instrumentations), and [`ServerBuilder::max_depth`] still run on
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
        self.persisted_config = std::mem::take(&mut self.persisted_config).with_apq(config);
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
        self.persisted_config = std::mem::take(&mut self.persisted_config).with_trusted(config);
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
        self.persisted_config = std::mem::take(&mut self.persisted_config).with_explicit(persisted);
        self
    }

    // ------------------------------------------------------------------
    // Primary registration entrypoints (kept in builder.rs so compiler
    // bound diagnostics report `ServerBuilder::<method>` at `builder.rs`)
    // ------------------------------------------------------------------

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
    // `query`, `query_async_fn`, `subscription_async_fn` and `entity_async_fn` take
    // `self`, not `mut self`: rustc quotes their signatures in users' errors
    // (`tests/ui`).
    pub fn query<F, Out, M>(self, field_name: impl Into<String>, f: F) -> Self
    where
        F: Fn(Ctx<'_>) -> Out + Send + Sync + 'static,
        M: marker::Sealed,
        Out: FieldOutput<M>,
    {
        use registrations::RegistrationSink as _;
        let mut this = self;
        this.record_built_field(
            Target::Root(OperationType::Query),
            field_name.into(),
            Out::into_built(f, marker::Token(())),
        );
        this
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
        use registrations::RegistrationSink as _;
        let mut this = self;
        this.record_built_field(
            Target::Root(OperationType::Query),
            field_name.into(),
            T::build_borrowing_async(f, marker::Token(())),
        );
        this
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
        use registrations::RegistrationSink as _;
        let mut this = self;
        this.record_built_subscribe(
            Target::Root(OperationType::Subscription),
            field_name.into(),
            build_subscription_async_fn(f),
        );
        this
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
        use registrations::RegistrationSink as _;
        let mut this = self;
        this.record_entity(type_name.into(), build_entity_async_fn(f).make);
        this
    }
}
