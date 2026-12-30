//! [`SubgraphBuilder`] and [`Subgraph`]: building an executable federated
//! subgraph schema from SDL, resolvers, and entity resolvers.

use std::borrow::Cow;
use std::future::Future;
use std::sync::Arc;

use artemis_core::{
    FieldError, FieldResolver, RequestData, ResolveContext, ResolverRegistry, ScalarCoercer,
    Schema, SchemaBuilder, SchemaValidationOptions, SyncFieldResolver, TypeResolver, Value,
};
use artemis_parser as ast;

use crate::entity::{
    AnyCoercer, EntitiesResolver, EntityBatchResult, EntityContext, EntityResolver,
    EntityResolverRegistry, Representation,
};
use crate::error::{Diagnostic, DiagnosticCode, FederationError};
use crate::field_set::FederationValidationOptions;
use crate::metadata::SubgraphMetadata;
use crate::transform::{TransformedSubgraph, parse_sdl};
use crate::validate::{check_unknown_directives_ast, validate_subgraph};

const DUPLICATE_TRANSFORMED_MSG: &str = "SubgraphBuilder::add_transformed can only be called once";
const MIXED_SOURCE_MSG: &str = "cannot combine add_sdl/add_ast with add_transformed on the same \
                                SubgraphBuilder; pass all SDL to \
                                TransformedSubgraph::from_documents instead";

/// Explicit state machine for [`SubgraphBuilder`]'s schema inputs.
///
/// Replaces the coupled `(docs, diagnostics, transformed)` fields so illegal
/// combinations (silently overwriting a first `TransformedSubgraph`, retaining
/// unused AST documents alongside parse errors or conflicts, or carrying parse
/// errors when no SDL was added) are unrepresentable.
///
/// The enum does not enforce that the `Raw` and `ParseFailed` vectors are
/// non-empty. `transition_schema_source` never builds an empty `Raw`, and
/// `parse_sdl` only fails with at least one diagnostic. An empty `ParseFailed`
/// would still fail the build.
///
/// Model-checked by `spec/SubgraphBuilder.tla` and pinned row-by-row by
/// `subgraph::tests::schema_source_transition_table_matches_spec`.
#[derive(Default)]
enum SchemaSource {
    /// No SDL, AST, or pre-transformed subgraph has been added yet.
    #[default]
    Empty,
    /// One or more valid SDL/AST documents, with no parse errors and no
    /// pre-transformed subgraph.
    Raw(Vec<ast::Document>),
    /// At least one `add_sdl` call failed to parse (possibly alongside valid
    /// `add_sdl` / `add_ast` calls), with no `add_transformed` call.
    ParseFailed(Vec<Diagnostic>),
    /// Exactly one pre-transformed subgraph, with no `add_sdl` / `add_ast`.
    Transformed(Box<TransformedSubgraph>),
    /// `add_transformed` was called more than once, with no `add_sdl` / `add_ast`.
    DuplicateTransformed,
    /// One `add_transformed` call was combined with `add_sdl` / `add_ast`
    /// (carrying any parse errors collected from `add_sdl`).
    MixedWithSdl { parse_errors: Vec<Diagnostic> },
    /// Multiple `add_transformed` calls were combined with `add_sdl` / `add_ast`
    /// (carrying any parse errors collected from `add_sdl`).
    DuplicateAndMixedWithSdl { parse_errors: Vec<Diagnostic> },
}

/// Input events that advance [`SchemaSource`].
enum SchemaSourceEvent {
    /// A valid SDL or AST document (`add_sdl` `Ok` or `add_ast`).
    Document(ast::Document),
    /// Parse diagnostics from an invalid `add_sdl` call.
    ParseErrors(Vec<Diagnostic>),
    /// A pre-transformed subgraph (`add_transformed`).
    Transformed(Box<TransformedSubgraph>),
}

/// Pure transition function for [`SchemaSource`] (`Transition` in
/// `spec/SubgraphBuilder.tla`).
#[deny(clippy::wildcard_enum_match_arm)]
fn transition_schema_source(state: SchemaSource, event: SchemaSourceEvent) -> SchemaSource {
    use SchemaSource as S;
    use SchemaSourceEvent as E;
    match state {
        S::Empty => match event {
            E::Document(doc) => S::Raw(vec![doc]),
            E::ParseErrors(errs) => S::ParseFailed(errs),
            E::Transformed(transformed) => S::Transformed(transformed),
        },
        S::Raw(mut docs) => match event {
            E::Document(doc) => {
                docs.push(doc);
                S::Raw(docs)
            }
            E::ParseErrors(errs) => S::ParseFailed(errs),
            E::Transformed(_) => S::MixedWithSdl {
                parse_errors: Vec::new(),
            },
        },
        S::ParseFailed(mut parse_errors) => match event {
            E::Document(_) => S::ParseFailed(parse_errors),
            E::ParseErrors(errs) => {
                parse_errors.extend(errs);
                S::ParseFailed(parse_errors)
            }
            E::Transformed(_) => S::MixedWithSdl { parse_errors },
        },
        S::Transformed(_) => match event {
            E::Document(_) => S::MixedWithSdl {
                parse_errors: Vec::new(),
            },
            E::ParseErrors(parse_errors) => S::MixedWithSdl { parse_errors },
            E::Transformed(_) => S::DuplicateTransformed,
        },
        S::DuplicateTransformed => match event {
            E::Document(_) => S::DuplicateAndMixedWithSdl {
                parse_errors: Vec::new(),
            },
            E::ParseErrors(parse_errors) => S::DuplicateAndMixedWithSdl { parse_errors },
            E::Transformed(_) => S::DuplicateTransformed,
        },
        S::MixedWithSdl { mut parse_errors } => match event {
            E::Document(_) => S::MixedWithSdl { parse_errors },
            E::ParseErrors(errs) => {
                parse_errors.extend(errs);
                S::MixedWithSdl { parse_errors }
            }
            E::Transformed(_) => S::DuplicateAndMixedWithSdl { parse_errors },
        },
        S::DuplicateAndMixedWithSdl { mut parse_errors } => match event {
            E::ParseErrors(errs) => {
                parse_errors.extend(errs);
                S::DuplicateAndMixedWithSdl { parse_errors }
            }
            E::Document(_) | E::Transformed(_) => S::DuplicateAndMixedWithSdl { parse_errors },
        },
    }
}

impl SchemaSource {
    /// Resolve accumulated schema inputs into a [`TransformedSubgraph`] or
    /// all collected source/parse diagnostics (`Build` in
    /// `spec/SubgraphBuilder.tla`).
    #[deny(clippy::wildcard_enum_match_arm)]
    fn resolve(self) -> Result<TransformedSubgraph, FederationError> {
        match self {
            Self::Empty => TransformedSubgraph::from_documents(Vec::new()),
            Self::Raw(docs) => TransformedSubgraph::from_documents(docs),
            Self::ParseFailed(diagnostics) => Err(FederationError::new(diagnostics)),
            Self::Transformed(transformed) => Ok(*transformed),
            Self::DuplicateTransformed => Err(FederationError::single(
                DiagnosticCode::ConflictingSchemaSource,
                DUPLICATE_TRANSFORMED_MSG,
            )),
            Self::MixedWithSdl { parse_errors } => {
                let mut diagnostics = Vec::with_capacity(parse_errors.len() + 1);
                diagnostics.push(Diagnostic::new(
                    DiagnosticCode::ConflictingSchemaSource,
                    MIXED_SOURCE_MSG,
                ));
                diagnostics.extend(parse_errors);
                Err(FederationError::new(diagnostics))
            }
            Self::DuplicateAndMixedWithSdl { parse_errors } => {
                let mut diagnostics = Vec::with_capacity(parse_errors.len() + 2);
                diagnostics.push(Diagnostic::new(
                    DiagnosticCode::ConflictingSchemaSource,
                    DUPLICATE_TRANSFORMED_MSG,
                ));
                diagnostics.push(Diagnostic::new(
                    DiagnosticCode::ConflictingSchemaSource,
                    MIXED_SOURCE_MSG,
                ));
                diagnostics.extend(parse_errors);
                Err(FederationError::new(diagnostics))
            }
        }
    }
}

/// Builds a [`Subgraph`].
///
/// ```
/// use artemis_core::{ExecutionRequest, Value, execute};
/// use artemis_federation::SubgraphBuilder;
///
/// let subgraph = SubgraphBuilder::new()
///     .add_sdl(r#"
///         extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
///         type Query { me: User }
///         type User @key(fields: "id") { id: ID! name: String }
///     "#)
///     .sync_entity_resolver("User", |_ctx, rep| {
///         let id = rep.get("id").cloned().unwrap_or(Value::Null);
///         Ok(Value::object([("id", id), ("name", Value::from("Ada"))]))
///     })
///     .build()
///     .expect("valid subgraph");
///
/// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// let response = rt.block_on(execute(
///     subgraph.schema(),
///     ExecutionRequest::new(
///         r#"{ _entities(representations: [{ __typename: "User", id: "1" }]) { ... on User { name } } }"#,
///     ),
/// ));
/// assert_eq!(
///     response.data.unwrap().to_json_string(),
///     r#"{"_entities":[{"name":"Ada"}]}"#
/// );
/// ```
#[derive(Default)]
pub struct SubgraphBuilder {
    source: SchemaSource,
    schema_builder: SchemaBuilder,
    entity_resolvers: EntityResolverRegistry,
    require_entity_resolvers: bool,
    federation_validation_options: FederationValidationOptions,
}

impl SubgraphBuilder {
    /// An empty builder.
    pub fn new() -> Self {
        Self::default()
    }

    fn apply_source_event(&mut self, event: SchemaSourceEvent) {
        let state = std::mem::take(&mut self.source);
        self.source = transition_schema_source(state, event);
    }

    /// Add an SDL document (may be called several times for multi-file schemas).
    pub fn add_sdl(mut self, sdl: &str) -> Self {
        let event = match parse_sdl(sdl) {
            Ok(doc) => SchemaSourceEvent::Document(doc),
            Err(e) => SchemaSourceEvent::ParseErrors(e.diagnostics),
        };
        self.apply_source_event(event);
        self
    }

    /// Add an already-parsed SDL document.
    pub fn add_ast(mut self, doc: ast::Document) -> Self {
        self.apply_source_event(SchemaSourceEvent::Document(doc));
        self
    }

    /// Build from a [`TransformedSubgraph`] (from [`TransformedSubgraph::from_sdl`]
    /// or [`TransformedSubgraph::from_documents`]) instead of transforming SDL
    /// at build time, for callers that need the [`SubgraphMetadata`] before
    /// building (for example to check their own registrations against the
    /// entities) and would otherwise run the transform twice.
    ///
    /// The builder then takes its SDL from `transformed` only: also adding
    /// SDL with [`add_sdl`](Self::add_sdl) or [`add_ast`](Self::add_ast), or
    /// calling `add_transformed` more than once, fails the build with
    /// [`DiagnosticCode::ConflictingSchemaSource`].
    ///
    /// ```
    /// use artemis_federation::{SubgraphBuilder, TransformedSubgraph};
    ///
    /// let transformed = TransformedSubgraph::from_sdl(r#"
    ///     extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
    ///     type Query { me: User }
    ///     type User @key(fields: "id") { id: ID! }
    /// "#).expect("valid subgraph SDL");
    /// assert!(transformed.metadata.entity("User").is_some());
    /// let subgraph = SubgraphBuilder::new()
    ///     .add_transformed(transformed)
    ///     .sync_entity_resolver("User", |_ctx, rep| Ok(rep.into_value()))
    ///     .build()
    ///     .expect("valid subgraph");
    /// assert!(subgraph.sdl().contains("type User"));
    /// ```
    pub fn add_transformed(mut self, transformed: TransformedSubgraph) -> Self {
        self.apply_source_event(SchemaSourceEvent::Transformed(Box::new(transformed)));
        self
    }

    /// Replace the base [`SchemaBuilder`] used to build the executable
    /// schema. Use it to carry resolvers, type resolvers, and scalar
    /// coercers; SDL must be added to this builder instead, so that the
    /// federation transform sees it.
    pub fn schema_builder(mut self, builder: SchemaBuilder) -> Self {
        self.schema_builder = builder;
        self
    }

    /// Apply `f` to the base [`SchemaBuilder`].
    pub fn map_schema_builder(mut self, f: impl FnOnce(SchemaBuilder) -> SchemaBuilder) -> Self {
        self.schema_builder = f(std::mem::take(&mut self.schema_builder));
        self
    }

    /// Attach a pre-populated [`ResolverRegistry`].
    pub fn resolvers(self, resolvers: ResolverRegistry) -> Self {
        self.map_schema_builder(|b| b.resolvers(resolvers))
    }

    /// Register a [`FieldResolver`] for `type_name.field_name`.
    pub fn resolver_impl(
        self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl FieldResolver + 'static,
    ) -> Self {
        self.map_schema_builder(|b| b.resolver_impl(type_name, field_name, resolver))
    }

    /// Register a [`SyncFieldResolver`] (owned, `Arc<R>`, or
    /// `Arc<dyn SyncFieldResolver>`) for `type_name.field_name`.
    pub fn sync_resolver_impl(
        self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl SyncFieldResolver + 'static,
    ) -> Self {
        self.map_schema_builder(|b| b.sync_resolver_impl(type_name, field_name, resolver))
    }

    /// Register a synchronous field resolver closure.
    pub fn sync_resolver<F>(
        self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
    where
        F: Fn(ResolveContext<'_>) -> Result<Value, FieldError> + Send + Sync + 'static,
    {
        self.map_schema_builder(|b| b.sync_resolver(type_name, field_name, f))
    }

    /// Register an async field resolver closure.
    pub fn async_resolver<F, Fut>(
        self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
    where
        F: Fn(ResolveContext<'_>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, FieldError>> + Send + 'static,
    {
        self.map_schema_builder(|b| b.async_resolver(type_name, field_name, f))
    }

    /// Register a [`TypeResolver`] for an interface or union.
    pub fn type_resolver_impl(
        self,
        abstract_type: impl Into<String>,
        resolver: impl TypeResolver + 'static,
    ) -> Self {
        self.map_schema_builder(|b| b.type_resolver_impl(abstract_type, resolver))
    }

    /// Register a fallback closure as the default [`TypeResolver`] used for any
    /// interface or union without an explicit per-type resolver (or whose
    /// per-type resolver returns `None`).
    ///
    /// Federation's synthetic `_Entity` union is exempt: unless an explicit
    /// per-type `"_Entity"` resolver is registered, `_entities` always resolves
    /// concrete entity types via `__typename` /
    /// [`TypedObject::type_name`](artemis_core::TypedObject::type_name).
    pub fn default_type_resolver<F>(self, f: F) -> Self
    where
        F: Fn(&Value, &str, &RequestData) -> Option<String> + Send + Sync + 'static,
    {
        self.map_schema_builder(|b| b.default_type_resolver(f))
    }

    /// Register a fallback [`TypeResolver`] used for any interface or union
    /// without an explicit per-type resolver (or whose per-type resolver
    /// returns `None`).
    ///
    /// Federation's synthetic `_Entity` union is exempt: unless an explicit
    /// per-type `"_Entity"` resolver is registered, `_entities` always resolves
    /// concrete entity types via `__typename` /
    /// [`TypedObject::type_name`](artemis_core::TypedObject::type_name).
    pub fn default_type_resolver_impl(self, resolver: impl TypeResolver + 'static) -> Self {
        self.map_schema_builder(|b| b.default_type_resolver_impl(resolver))
    }

    /// Register a custom scalar coercer.
    pub fn scalar_coercer(
        self,
        scalar_name: impl Into<String>,
        coercer: impl ScalarCoercer + 'static,
    ) -> Self {
        self.map_schema_builder(|b| b.scalar_coercer(scalar_name, coercer))
    }

    /// Configure GraphQL schema validation options (default: strict
    /// specification compliance via [`SchemaValidationOptions::default`]).
    pub fn validation_options(self, options: SchemaValidationOptions) -> Self {
        self.map_schema_builder(|b| b.validation_options(options))
    }

    /// Configure Apollo Federation validation options (default: strict
    /// Federation v2 validation via [`FederationValidationOptions::default`]).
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

    /// Register an [`EntityResolver`] (owned, `Arc<R>`, or
    /// `Arc<dyn EntityResolver>`) for entity type `type_name`.
    pub fn entity_resolver_impl(
        mut self,
        type_name: impl Into<String>,
        resolver: impl EntityResolver + 'static,
    ) -> Self {
        self.entity_resolvers.register_impl(type_name, resolver);
        self
    }

    /// Register one shared [`EntityResolver`] (owned, `Arc<R>`, or
    /// `Arc<dyn EntityResolver>`) for every entity type in `types`.
    pub fn entity_resolver_for_types<I, S>(
        mut self,
        types: I,
        resolver: impl EntityResolver + 'static,
    ) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.entity_resolvers.register_for_types(types, resolver);
        self
    }

    /// Register a fallback default [`EntityResolver`] used for any resolvable
    /// entity type without an explicit per-type registration.
    ///
    /// Explicit registrations always take precedence over the default resolver,
    /// and a registered default satisfies [`Self::require_entity_resolvers`].
    pub fn default_entity_resolver(mut self, resolver: impl EntityResolver + 'static) -> Self {
        self.entity_resolvers.set_default(resolver);
        self
    }

    /// Register a synchronous per-representation entity resolver closure.
    pub fn sync_entity_resolver<F>(mut self, type_name: impl Into<String>, f: F) -> Self
    where
        F: Fn(EntityContext<'_>, Representation) -> Result<Value, FieldError>
            + Send
            + Sync
            + 'static,
    {
        self.entity_resolvers.register_sync(type_name, f);
        self
    }

    /// Register an async batch entity resolver closure.
    pub fn async_entity_batch_resolver<F, Fut>(mut self, type_name: impl Into<String>, f: F) -> Self
    where
        F: Fn(EntityContext<'_>, Vec<Representation>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = EntityBatchResult> + Send + 'static,
    {
        self.entity_resolvers.register_async_batch(type_name, f);
        self
    }

    /// Replace the entity resolver registry.
    pub fn entity_resolvers(mut self, registry: EntityResolverRegistry) -> Self {
        self.entity_resolvers = registry;
        self
    }

    /// When `true`, [`SubgraphBuilder::build`] fails if a resolvable entity
    /// type has no entity resolver. Off by default: such types then fail
    /// per representation at request time with a clear error.
    pub fn require_entity_resolvers(mut self, require: bool) -> Self {
        self.require_entity_resolvers = require;
        self
    }

    /// Transform the SDL, build the executable schema, and validate it.
    pub fn build(self) -> Result<Subgraph, FederationError> {
        let transformed = self.source.resolve()?;
        let metadata = Arc::new(transformed.metadata);
        let sdl = Arc::new(transformed.sdl);

        let mut diagnostics = Vec::new();
        Self::check_entity_resolvers(
            &self.entity_resolvers,
            self.require_entity_resolvers,
            &metadata,
            &mut diagnostics,
        );

        if metadata.spec.is_v2() {
            let before = diagnostics.len();
            check_unknown_directives_ast(&transformed.document, &metadata, &mut diagnostics);
            if diagnostics.len() > before {
                return Err(FederationError::new(diagnostics));
            }
        }

        let query = metadata.query_type.clone();
        let service_sdl = Arc::clone(&sdl);
        let mut builder = self
            .schema_builder
            .add_ast(transformed.document)
            .scalar_coercer("_Any", AnyCoercer)
            .sync_resolver(query.clone(), "_service", move |_| {
                Ok(Value::object([(
                    "sdl",
                    Value::String((*service_sdl).clone()),
                )]))
            });
        if metadata.has_entity_union() {
            builder = builder.resolver_impl(
                query,
                "_entities",
                EntitiesResolver {
                    registry: Arc::new(self.entity_resolvers),
                    metadata: Arc::clone(&metadata),
                },
            );
            // Exempt federation's synthetic `_Entity` union from schema-wide
            // and request-wide `default_type_resolver` fallbacks unless the
            // caller explicitly registered a per-type `_Entity` resolver.
            if !builder.has_type_resolver("_Entity") {
                builder = builder.type_resolver_impl("_Entity", EntityUnionTypeResolver);
            }
        }
        let schema = match builder.build() {
            Ok(schema) => schema,
            Err(err) => {
                diagnostics.extend(FederationError::from(err).diagnostics);
                return Err(FederationError::new(diagnostics));
            }
        };

        diagnostics.extend(validate_subgraph(
            &schema,
            &metadata,
            self.federation_validation_options,
        ));
        if !diagnostics.is_empty() {
            return Err(FederationError::new(diagnostics));
        }
        Ok(Subgraph {
            schema,
            sdl,
            metadata,
        })
    }

    fn check_entity_resolvers(
        entity_resolvers: &EntityResolverRegistry,
        require_entity_resolvers: bool,
        metadata: &SubgraphMetadata,
        diagnostics: &mut Vec<Diagnostic>,
    ) {
        for type_name in entity_resolvers.type_names() {
            match metadata.entity(type_name) {
                Some(e) if e.is_resolvable() => {}
                Some(_) => diagnostics.push(Diagnostic::new(
                    DiagnosticCode::UnknownEntityType,
                    format!(
                        "An entity resolver is registered for \"{type_name}\", but all of its \
                         keys are resolvable: false"
                    ),
                )),
                None => diagnostics.push(Diagnostic::new(
                    DiagnosticCode::UnknownEntityType,
                    format!(
                        "An entity resolver is registered for \"{type_name}\", which is not an \
                         entity type (no @key) in this subgraph"
                    ),
                )),
            }
        }
        if require_entity_resolvers {
            for e in metadata.entities.values() {
                if e.is_resolvable() && entity_resolvers.get(&e.name).is_none() {
                    diagnostics.push(Diagnostic::new(
                        DiagnosticCode::MissingEntityResolver,
                        format!("Entity type \"{}\" has no entity resolver", e.name),
                    ));
                }
            }
        }
    }
}

/// Built-in [`TypeResolver`] for Apollo Federation's synthetic `_Entity` union.
///
/// Always resolves via [`artemis_core::default_type_resolver`] (`__typename` /
/// [`TypedObject::type_name`](artemis_core::TypedObject::type_name)) without
/// allocating, preventing a schema-wide or request-wide `default_type_resolver`
/// inspecting domain discriminator fields (such as `"kind"`) from hijacking
/// `_entities` resolution.
struct EntityUnionTypeResolver;

impl TypeResolver for EntityUnionTypeResolver {
    #[inline]
    fn resolve_type(
        &self,
        value: &Value,
        _abstract_type: &str,
        _data: &RequestData,
    ) -> Option<String> {
        artemis_core::default_type_resolver(value).map(str::to_owned)
    }

    #[inline]
    fn resolve_type_cow<'v>(
        &self,
        value: &'v Value,
        _abstract_type: &str,
        _data: &RequestData,
    ) -> Option<Cow<'v, str>> {
        artemis_core::default_type_resolver(value).map(Cow::Borrowed)
    }
}

/// An executable federated subgraph: the transformed [`Schema`] (execute it
/// with [`artemis_core::execute`]), its `_service { sdl }`, and federation
/// metadata.
#[derive(Debug, Clone)]
pub struct Subgraph {
    schema: Schema,
    sdl: Arc<String>,
    metadata: Arc<SubgraphMetadata>,
}

impl Subgraph {
    /// Start a [`SubgraphBuilder`].
    pub fn builder() -> SubgraphBuilder {
        SubgraphBuilder::new()
    }

    /// The executable schema.
    pub const fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Mutably access the executable schema's attached [`ResolverRegistry`].
    ///
    /// Lets callers wire or wrap field, subscription, and type resolvers on a
    /// built subgraph without cloning its composition SDL or metadata.
    pub fn resolvers_mut(&mut self) -> &mut ResolverRegistry {
        self.schema.resolvers_mut()
    }

    /// Replace the [`EntityResolverRegistry`] backing `Query._entities`.
    ///
    /// No-op when the subgraph has no resolvable entities (no `_Entity` union).
    ///
    /// Unlike [`SubgraphBuilder::build`], this does not check that every
    /// registered name is a resolvable entity type, nor apply
    /// [`SubgraphBuilder::require_entity_resolvers`]: check the names against
    /// [`Self::metadata`] first.
    pub fn set_entity_resolvers(&mut self, registry: EntityResolverRegistry) {
        if self.metadata.has_entity_union() {
            self.schema.resolvers_mut().register_resolver_impl(
                self.metadata.query_type.clone(),
                "_entities",
                EntitiesResolver {
                    registry: Arc::new(registry),
                    metadata: Arc::clone(&self.metadata),
                },
            );
        }
    }

    /// Consume into the executable schema.
    pub fn into_schema(self) -> Schema {
        self.schema
    }

    /// The SDL returned by `_service { sdl }`.
    pub fn sdl(&self) -> &str {
        &self.sdl
    }

    /// Federation metadata (version, links, entities).
    pub fn metadata(&self) -> &SubgraphMetadata {
        &self.metadata
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `parse_sdl` never fails without a diagnostic, but an empty list must
    /// still fail the build rather than pass for "no SDL added".
    #[test]
    fn empty_parse_errors_still_fail_the_build() {
        let doc = parse_sdl("type Query { ok: Boolean }").expect("valid doc");
        let state = transition_schema_source(
            SchemaSource::Empty,
            SchemaSourceEvent::ParseErrors(Vec::new()),
        );
        let state = transition_schema_source(state, SchemaSourceEvent::Document(doc));
        assert!(matches!(state, SchemaSource::ParseFailed(_)));
        assert!(state.resolve().is_err());
    }
}
