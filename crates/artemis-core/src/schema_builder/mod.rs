//! SDL and programmatic [`Schema`] construction plus GraphQL specification
//! schema validation (`validate_schema`).

mod convert;
mod validation;

use std::collections::HashMap;
use std::sync::Arc;

use artemis_parser as ast;

use self::convert::{
    BorrowedAst, IngestState, OwnedAst, apply_directive_extension, apply_schema_extensions,
    apply_type_extension, ingest_definitions,
};
use self::validation::validate_schema;
use crate::coerce::{
    coerce_ast_value, coerce_ast_value_with_default_resolver, coerce_input_value,
    coerce_input_value_with_default_resolver,
};
use crate::error::{GraphQLError, SchemaError};
use crate::introspection::introspection_types;
use crate::map::OrderedMap;
use crate::resolver::{
    DetachedCoreFieldResolver, FieldResolver, ResolverRegistry, SyncFieldResolver, TypeResolver,
};
use crate::types::{
    AppliedDirective, DirectiveDef, InputValueDef, ScalarCoercer, Schema, TypeDef,
    TypeDirectiveProvenance, builtin_directive_defs, builtin_scalar_bit, builtin_scalar_defs,
    incremental_directive_defs, is_builtin_scalar, is_introspection_type,
};
use crate::value::Value;

/// Build and validate a [`Schema`] from a GraphQL SDL source string.
pub(crate) fn build_schema_from_sdl(sdl: &str) -> Result<Schema, SchemaError> {
    let doc = ast::parse_type_system(sdl).into_result().map_err(|errs| {
        SchemaError::new(errs.iter().map(GraphQLError::from_parse_error).collect())
    })?;
    SchemaBuilder::new().add_ast(doc).build()
}

/// Build and validate a [`Schema`] from a parsed [`ast::Document`] without
/// cloning the AST.
pub(crate) fn build_schema_from_ast(document: &ast::Document) -> Result<Schema, SchemaError> {
    let estimated_defs = document.definitions.len() + 13;
    let mut state: IngestState<'_, BorrowedAst<'_>> = IngestState {
        description: None,
        explicit_schema_def: false,
        query_type: None,
        mutation_type: None,
        subscription_type: None,
        schema_directives: Vec::new(),
        types: OrderedMap::with_capacity(estimated_defs),
        directives: OrderedMap::with_capacity(8),
        type_extensions: Vec::new(),
        schema_extensions: Vec::new(),
        directive_extensions: Vec::new(),
        type_directive_provenance: OrderedMap::new(),
        pending_dir_args: Vec::new(),
        errors: Vec::new(),
    };

    ingest_definitions::<BorrowedAst<'_>>(document.definitions.as_slice(), &mut state);
    apply_schema_extensions(&mut state);
    register_builtin_scalars(&mut state.types);

    for ext in state.type_extensions {
        apply_type_extension::<BorrowedAst<'_>>(
            &mut state.types,
            &mut state.type_directive_provenance,
            ext,
            &mut state.pending_dir_args,
            &mut state.errors,
        );
    }

    register_builtin_directives(&mut state.directives);

    for ext in state.directive_extensions {
        apply_directive_extension::<BorrowedAst<'_>>(
            &mut state.directives,
            ext,
            &mut state.pending_dir_args,
            &mut state.errors,
        );
    }

    finalize_schema(
        SchemaAssembly {
            description: state.description,
            explicit_schema_def: state.explicit_schema_def,
            query_type: state.query_type,
            mutation_type: state.mutation_type,
            subscription_type: state.subscription_type,
            schema_directives: state.schema_directives,
            types: state.types,
            directives: state.directives,
            type_directive_provenance: state.type_directive_provenance,
            resolvers: ResolverRegistry::new(),
            incremental_delivery: false,
            validation_options: SchemaValidationOptions::default(),
            errors: state.errors,
        },
        &state.pending_dir_args,
    )
}

/// Configuration options for GraphQL schema validation
/// ([`SchemaBuilder::validation_options`]).
///
/// [`Default::default()`] enforces strict GraphQL specification validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct SchemaValidationOptions {
    allow_implementer_deprecation: bool,
}

impl SchemaValidationOptions {
    /// Create validation options with strict GraphQL specification defaults.
    pub const fn new() -> Self {
        Self {
            allow_implementer_deprecation: false,
        }
    }

    /// Allow an implementing object or interface field to carry `@deprecated`
    /// even when the parent interface field is not deprecated (default `false`).
    #[must_use]
    pub const fn allow_implementer_deprecation(mut self, allow: bool) -> Self {
        self.allow_implementer_deprecation = allow;
        self
    }

    /// Return `true` if implementer-only `@deprecated` fields are permitted.
    #[inline]
    pub const fn allows_implementer_deprecation(&self) -> bool {
        self.allow_implementer_deprecation
    }
}

/// Programmatic and SDL-driven builder for constructing a validated [`Schema`].
#[derive(Default)]
pub struct SchemaBuilder {
    sdl_docs: Vec<ast::Document>,
    parse_errors: Vec<GraphQLError>,
    description: Option<String>,
    query_type: Option<String>,
    mutation_type: Option<String>,
    subscription_type: Option<String>,
    programmatic_types: Vec<TypeDef>,
    programmatic_directives: Vec<DirectiveDef>,
    scalar_coercers: HashMap<String, Arc<dyn ScalarCoercer>>,
    resolvers: ResolverRegistry,
    incremental_delivery: bool,
    validation_options: SchemaValidationOptions,
}

impl SchemaBuilder {
    /// Create an empty `SchemaBuilder`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a GraphQL SDL document string (may be called multiple times for multi-file schemas).
    pub fn add_sdl(mut self, sdl: &str) -> Self {
        match ast::parse_type_system(sdl).into_result() {
            Ok(doc) => self.sdl_docs.push(doc),
            Err(errs) => {
                self.parse_errors
                    .extend(errs.iter().map(GraphQLError::from_parse_error));
            }
        }
        self
    }

    /// Add an already-parsed [`ast::Document`] containing type system definitions/extensions.
    pub fn add_ast(mut self, doc: ast::Document) -> Self {
        self.sdl_docs.push(doc);
        self
    }

    /// Set the schema description programmatically.
    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Set the root query object type name programmatically.
    pub fn query_type(mut self, name: impl Into<String>) -> Self {
        self.query_type = Some(name.into());
        self
    }

    /// Set the root mutation object type name programmatically.
    pub fn mutation_type(mut self, name: impl Into<String>) -> Self {
        self.mutation_type = Some(name.into());
        self
    }

    /// Set the root subscription object type name programmatically.
    pub fn subscription_type(mut self, name: impl Into<String>) -> Self {
        self.subscription_type = Some(name.into());
        self
    }

    /// Add a type definition programmatically.
    pub fn add_type(mut self, type_def: TypeDef) -> Self {
        self.programmatic_types.push(type_def);
        self
    }

    /// Add a directive definition programmatically.
    pub fn add_directive(mut self, directive: DirectiveDef) -> Self {
        self.programmatic_directives.push(directive);
        self
    }

    /// Register a custom [`ScalarCoercer`] for the named scalar type.
    pub fn scalar_coercer(
        mut self,
        scalar_name: impl Into<String>,
        coercer: impl ScalarCoercer + 'static,
    ) -> Self {
        self.scalar_coercers
            .insert(scalar_name.into(), Arc::new(coercer));
        self
    }

    /// Register a [`FieldResolver`] for `type_name.field_name`.
    pub fn resolver_impl(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl FieldResolver + 'static,
    ) -> Self {
        self.resolvers
            .register_resolver_impl(type_name, field_name, resolver);
        self
    }

    /// Register a [`SyncFieldResolver`] (owned, `Arc<R>`, or
    /// `Arc<dyn SyncFieldResolver>`) for `type_name.field_name`.
    pub fn sync_resolver_impl(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl SyncFieldResolver + 'static,
    ) -> Self {
        self.resolvers
            .register_sync_resolver_impl(type_name, field_name, resolver);
        self
    }

    /// Register a [`DetachedCoreFieldResolver`] (owned, `Arc<R>`, or
    /// `Arc<dyn DetachedCoreFieldResolver>`) for `type_name.field_name`.
    pub fn detached_resolver_impl(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl DetachedCoreFieldResolver + 'static,
    ) -> Self {
        self.resolvers
            .register_detached_resolver_impl(type_name, field_name, resolver);
        self
    }

    /// Register a synchronous field resolver closure for `type_name.field_name`.
    pub fn sync_resolver<F>(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
    where
        F: Fn(crate::resolver::ResolveContext<'_>) -> Result<Value, crate::error::FieldError>
            + Send
            + Sync
            + 'static,
    {
        self.resolvers
            .register_sync_resolver(type_name, field_name, f);
        self
    }

    /// Register a synchronous field resolver closure returning [`crate::ResolvedValue`]
    /// (with optional local-context updates) for `type_name.field_name`.
    pub fn sync_scoped_resolver<F>(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
    where
        F: Fn(
                crate::resolver::ResolveContext<'_>,
            ) -> Result<crate::local_context::ResolvedValue, crate::error::FieldError>
            + Send
            + Sync
            + 'static,
    {
        self.resolvers
            .register_sync_scoped_resolver(type_name, field_name, f);
        self
    }

    /// Register an async field resolver closure for `type_name.field_name`.
    pub fn async_resolver<F, Fut>(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
    where
        F: Fn(crate::resolver::ResolveContext<'_>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Value, crate::error::FieldError>> + Send + 'static,
    {
        self.resolvers
            .register_async_resolver(type_name, field_name, f);
        self
    }

    /// Register an async field resolver closure returning [`crate::ResolvedValue`]
    /// (with optional local-context updates) for `type_name.field_name`.
    pub fn async_scoped_resolver<F, Fut>(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
    where
        F: Fn(crate::resolver::ResolveContext<'_>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<
                Output = Result<crate::local_context::ResolvedValue, crate::error::FieldError>,
            > + Send
            + 'static,
    {
        self.resolvers
            .register_async_scoped_resolver(type_name, field_name, f);
        self
    }

    /// Register a [`SubscriptionResolver`](crate::SubscriptionResolver) for
    /// the root subscription field `type_name.field_name` (see
    /// [`ResolverRegistry::register_subscription_impl`]).
    pub fn subscription_impl(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl crate::subscription::SubscriptionResolver + 'static,
    ) -> Self {
        self.resolvers
            .register_subscription_impl(type_name, field_name, resolver);
        self
    }

    /// Register a synchronous subscribe closure for the root subscription
    /// field `type_name.field_name`.
    pub fn sync_subscription<F>(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
    where
        F: Fn(
                crate::resolver::ResolveContext<'_>,
            ) -> Result<crate::subscription::EventStream, crate::error::FieldError>
            + Send
            + Sync
            + 'static,
    {
        self.resolvers
            .register_sync_subscription(type_name, field_name, f);
        self
    }

    /// Register an async subscribe closure for the root subscription field
    /// `type_name.field_name`.
    pub fn async_subscription<F, Fut>(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
    where
        F: Fn(crate::resolver::ResolveContext<'_>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<
                Output = Result<crate::subscription::EventStream, crate::error::FieldError>,
            > + Send
            + 'static,
    {
        self.resolvers
            .register_async_subscription(type_name, field_name, f);
        self
    }

    /// Register a [`ListStreamResolver`](crate::incremental::ListStreamResolver)
    /// for the list field `type_name.field_name` (a list stream; see
    /// [`ResolverRegistry::register_list_stream_impl`]).
    pub fn list_stream_impl(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        resolver: impl crate::incremental::ListStreamResolver + 'static,
    ) -> Self {
        self.resolvers
            .register_list_stream_impl(type_name, field_name, resolver);
        self
    }

    /// Register a synchronous closure returning the item stream of the list
    /// field `type_name.field_name`.
    pub fn sync_list_stream<F>(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
    where
        F: Fn(
                crate::resolver::ResolveContext<'_>,
            ) -> Result<crate::incremental::ItemStream, crate::error::FieldError>
            + Send
            + Sync
            + 'static,
    {
        self.resolvers
            .register_sync_list_stream(type_name, field_name, f);
        self
    }

    /// Register an async closure returning the item stream of the list field
    /// `type_name.field_name`.
    pub fn async_list_stream<F, Fut>(
        mut self,
        type_name: impl Into<String>,
        field_name: impl Into<String>,
        f: F,
    ) -> Self
    where
        F: Fn(crate::resolver::ResolveContext<'_>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<
                Output = Result<crate::incremental::ItemStream, crate::error::FieldError>,
            > + Send
            + 'static,
    {
        self.resolvers
            .register_async_list_stream(type_name, field_name, f);
        self
    }

    /// Register a [`TypeResolver`] for an abstract type (interface or union).
    pub fn type_resolver_impl(
        mut self,
        abstract_type: impl Into<String>,
        resolver: impl TypeResolver + 'static,
    ) -> Self {
        self.resolvers
            .register_type_resolver_impl(abstract_type, resolver);
        self
    }

    /// Return `true` if a per-type [`TypeResolver`] has been registered for
    /// `abstract_type`.
    #[inline]
    pub fn has_type_resolver(&self, abstract_type: &str) -> bool {
        self.resolvers.type_resolver(abstract_type).is_some()
    }

    /// Register a fallback closure as the default [`TypeResolver`] used for any
    /// abstract type without a matching per-type resolver (or whose per-type
    /// resolver returns `None`).
    pub fn default_type_resolver<F>(mut self, f: F) -> Self
    where
        F: Fn(&Value, &str, &crate::resolver::RequestData) -> Option<String>
            + Send
            + Sync
            + 'static,
    {
        self.resolvers.register_default_type_resolver(f);
        self
    }

    /// Register a fallback [`TypeResolver`] used for any abstract type without
    /// a matching per-type resolver (or whose per-type resolver returns `None`).
    pub fn default_type_resolver_impl(mut self, resolver: impl TypeResolver + 'static) -> Self {
        self.resolvers.register_default_type_resolver_impl(resolver);
        self
    }

    /// Enable or disable incremental delivery (default: disabled).
    ///
    /// When enabled, the schema declares the built-in `@defer` and `@stream`
    /// directives of the incremental delivery proposal, so documents may use
    /// them and introspection lists them; [`crate::execute_incremental`] (and
    /// [`crate::subscribe`] for queries and mutations) then deliver deferred
    /// fragments and streamed list items as separate payloads, while
    /// [`crate::execute`] returns the same data merged into one response.
    /// When disabled (the default), the directives do not exist: a document
    /// using them fails validation ("Unknown directive") and introspection
    /// does not advertise them.
    ///
    /// An SDL that declares its own `@defer` or `@stream` conflicts with the
    /// built-ins and is rejected when incremental delivery is enabled.
    ///
    /// ```
    /// use artemis_core::SchemaBuilder;
    ///
    /// let schema = SchemaBuilder::new()
    ///     .add_sdl("type Query { list: [Int] }")
    ///     .incremental_delivery(true)
    ///     .build()
    ///     .unwrap();
    /// assert!(schema.supports_incremental_delivery());
    /// ```
    pub fn incremental_delivery(mut self, enabled: bool) -> Self {
        self.incremental_delivery = enabled;
        self
    }

    /// Attach a pre-populated [`ResolverRegistry`].
    pub fn resolvers(mut self, resolvers: ResolverRegistry) -> Self {
        self.resolvers = resolvers;
        self
    }

    /// Configure schema validation options (default: strict specification
    /// compliance via [`SchemaValidationOptions::default`]).
    pub fn validation_options(mut self, options: SchemaValidationOptions) -> Self {
        self.validation_options = options;
        self
    }

    /// Assemble and validate the [`Schema`].
    pub fn build(self) -> Result<Schema, SchemaError> {
        let errors = self.parse_errors;
        if !errors.is_empty() {
            return Err(SchemaError::new(errors));
        }

        let estimated_defs: usize = self
            .sdl_docs
            .iter()
            .map(|d| d.definitions.len())
            .sum::<usize>()
            + self.programmatic_types.len()
            + 13;

        let mut state: IngestState<'static, OwnedAst> = IngestState {
            description: self.description,
            explicit_schema_def: false,
            query_type: self.query_type,
            mutation_type: self.mutation_type,
            subscription_type: self.subscription_type,
            schema_directives: Vec::new(),
            types: OrderedMap::with_capacity(estimated_defs),
            directives: OrderedMap::with_capacity(8),
            type_extensions: Vec::new(),
            schema_extensions: Vec::new(),
            directive_extensions: Vec::new(),
            type_directive_provenance: OrderedMap::new(),
            pending_dir_args: Vec::new(),
            errors,
        };

        // Collect all SDL definitions by moving out of owned AST nodes (deferring extensions until base types exist).
        for doc in self.sdl_docs {
            ingest_definitions::<OwnedAst>(doc.definitions, &mut state);
        }

        // Programmatic types & directives.
        register_programmatic_items(
            self.programmatic_types,
            self.programmatic_directives,
            &mut state.types,
            &mut state.directives,
            &mut state.pending_dir_args,
            &mut state.errors,
        );

        // Apply schema extensions.
        apply_schema_extensions(&mut state);

        // Apply built-in scalars.
        register_builtin_scalars(&mut state.types);

        // Apply type extensions (after built-in scalars exist so `extend scalar` works).
        for ext in state.type_extensions {
            apply_type_extension::<OwnedAst>(
                &mut state.types,
                &mut state.type_directive_provenance,
                ext,
                &mut state.pending_dir_args,
                &mut state.errors,
            );
        }

        // Attach custom scalar coercers.
        for (name, coercer) in self.scalar_coercers {
            match state.types.get_mut(&name) {
                Some(TypeDef::Scalar(s)) => s.coercer = Some(coercer),
                _ => state.errors.push(GraphQLError::new(format!(
                    "Cannot attach scalar coercer: \"{name}\" is not a scalar type in the schema."
                ))),
            }
        }

        // Incremental delivery directives (opt-in built-ins).
        if self.incremental_delivery {
            for dir in incremental_directive_defs() {
                if state.directives.contains_key(&dir.name) {
                    state.errors.push(GraphQLError::new(format!(
                        "Directive \"@{}\" is built in when incremental delivery is enabled: \
                         remove its definition from the schema or disable incremental delivery.",
                        dir.name
                    )));
                    continue;
                }
                let key = dir.name.clone();
                state.directives.push_unique(key, dir);
            }
        }

        // Register built-in directives before applying directive extensions so extending
        // a built-in directive resolves against its definition.
        register_builtin_directives(&mut state.directives);

        for ext in state.directive_extensions {
            apply_directive_extension::<OwnedAst>(
                &mut state.directives,
                ext,
                &mut state.pending_dir_args,
                &mut state.errors,
            );
        }

        // Register introspection types, roots, defaults & validation.
        finalize_schema(
            SchemaAssembly {
                description: state.description,
                explicit_schema_def: state.explicit_schema_def,
                query_type: state.query_type,
                mutation_type: state.mutation_type,
                subscription_type: state.subscription_type,
                schema_directives: state.schema_directives,
                types: state.types,
                directives: state.directives,
                type_directive_provenance: state.type_directive_provenance,
                resolvers: self.resolvers,
                incremental_delivery: self.incremental_delivery,
                validation_options: self.validation_options,
                errors: state.errors,
            },
            &state.pending_dir_args,
        )
    }
}

fn register_builtin_scalars(types: &mut OrderedMap<String, TypeDef>) {
    for scalar in builtin_scalar_defs() {
        if !types.contains_key(&scalar.name) {
            let key = scalar.name.clone();
            types.push_unique(key, TypeDef::Scalar(scalar));
        }
    }
}

fn register_programmatic_items(
    programmatic_types: Vec<TypeDef>,
    programmatic_directives: Vec<DirectiveDef>,
    types: &mut OrderedMap<String, TypeDef>,
    directives: &mut OrderedMap<String, DirectiveDef>,
    pending_dir_args: &mut Vec<PendingDirectiveArgs<'static>>,
    errors: &mut Vec<GraphQLError>,
) {
    for td in programmatic_types {
        let name = td.name();
        if types.contains_key(name) {
            errors.push(GraphQLError::new(format!(
                "There can be only one type named \"{name}\"."
            )));
            continue;
        }
        if is_builtin_scalar(name) {
            errors.push(GraphQLError::new(format!(
                "Type \"{name}\" cannot redefine built-in scalar type."
            )));
            continue;
        }
        if is_introspection_type(name) || name.starts_with("__") {
            errors.push(GraphQLError::new(format!(
                "Name \"{name}\" must not begin with \"__\", which is reserved by GraphQL introspection."
            )));
            continue;
        }
        collect_programmatic_type_directives(&td, pending_dir_args);
        let key = td.name().to_owned();
        types.push_unique(key, td);
    }
    for dd in programmatic_directives {
        let name = dd.name.as_str();
        if directives.contains_key(name) {
            errors.push(GraphQLError::new(format!(
                "There can be only one directive named \"@{name}\"."
            )));
            continue;
        }
        if name.starts_with("__") {
            errors.push(GraphQLError::new(format!(
                "Directive name \"@{name}\" must not begin with \"__\", which is reserved by GraphQL introspection."
            )));
            continue;
        }
        collect_programmatic_directive_directives(&dd, pending_dir_args);
        let key = dd.name.clone();
        directives.push_unique(key, dd);
    }
}

pub(super) enum PendingArgValues<'a> {
    AstBorrowed(&'a [ast::Argument]),
    AstOwned(Vec<ast::Argument>),
    Programmatic(OrderedMap<String, Value>),
}

pub(super) struct PendingDirectiveArgs<'a> {
    pub(super) directive_name: String,
    pub(super) arguments: PendingArgValues<'a>,
}

fn register_builtin_directives(directives: &mut OrderedMap<String, DirectiveDef>) {
    for dir in builtin_directive_defs() {
        if !directives.contains_key(&dir.name) {
            let key = dir.name.clone();
            directives.push_unique(key, dir);
        }
    }
}

fn collect_programmatic_directives(
    directives: &[AppliedDirective],
    out: &mut Vec<PendingDirectiveArgs<'static>>,
) {
    for d in directives {
        out.push(PendingDirectiveArgs {
            directive_name: d.name.clone(),
            arguments: PendingArgValues::Programmatic(d.arguments.clone()),
        });
    }
}

fn collect_programmatic_type_directives(
    td: &TypeDef,
    out: &mut Vec<PendingDirectiveArgs<'static>>,
) {
    match td {
        TypeDef::Scalar(s) => collect_programmatic_directives(&s.directives, out),
        TypeDef::Object(o) => {
            collect_programmatic_directives(&o.directives, out);
            for f in o.fields.values() {
                collect_programmatic_directives(&f.directives, out);
                for a in f.arguments.values() {
                    collect_programmatic_directives(&a.directives, out);
                }
            }
        }
        TypeDef::Interface(i) => {
            collect_programmatic_directives(&i.directives, out);
            for f in i.fields.values() {
                collect_programmatic_directives(&f.directives, out);
                for a in f.arguments.values() {
                    collect_programmatic_directives(&a.directives, out);
                }
            }
        }
        TypeDef::Union(u) => collect_programmatic_directives(&u.directives, out),
        TypeDef::Enum(e) => {
            collect_programmatic_directives(&e.directives, out);
            for v in e.values.values() {
                collect_programmatic_directives(&v.directives, out);
            }
        }
        TypeDef::InputObject(io) => {
            collect_programmatic_directives(&io.directives, out);
            for f in io.fields.values() {
                collect_programmatic_directives(&f.directives, out);
            }
        }
    }
}

fn collect_programmatic_directive_directives(
    dd: &DirectiveDef,
    out: &mut Vec<PendingDirectiveArgs<'static>>,
) {
    collect_programmatic_directives(&dd.directives, out);
    for a in dd.arguments.values() {
        collect_programmatic_directives(&a.directives, out);
    }
}

struct SchemaAssembly {
    description: Option<String>,
    explicit_schema_def: bool,
    query_type: Option<String>,
    mutation_type: Option<String>,
    subscription_type: Option<String>,
    schema_directives: Vec<AppliedDirective>,
    types: OrderedMap<String, TypeDef>,
    directives: OrderedMap<String, DirectiveDef>,
    type_directive_provenance: OrderedMap<String, TypeDirectiveProvenance>,
    resolvers: ResolverRegistry,
    incremental_delivery: bool,
    validation_options: SchemaValidationOptions,
    errors: Vec<GraphQLError>,
}

fn finalize_schema(
    assembly: SchemaAssembly,
    pending_dir_args: &[PendingDirectiveArgs<'_>],
) -> Result<Schema, SchemaError> {
    let SchemaAssembly {
        description,
        explicit_schema_def,
        mut query_type,
        mut mutation_type,
        mut subscription_type,
        schema_directives,
        mut types,
        directives,
        type_directive_provenance,
        resolvers,
        incremental_delivery,
        validation_options,
        mut errors,
    } = assembly;

    // Register built-in introspection types.
    let no_user_dunder_errors = errors.is_empty();
    for intro_ty in introspection_types() {
        let name = intro_ty.name().to_owned();
        if no_user_dunder_errors {
            types.push_unique(name, intro_ty);
        } else {
            types.insert(name, intro_ty);
        }
    }

    // Default root operation types when no explicit `schema { ... }` block was provided.
    if !explicit_schema_def {
        if query_type.is_none() && types.contains_key("Query") {
            query_type = Some("Query".to_owned());
        }
        if mutation_type.is_none() && types.contains_key("Mutation") {
            mutation_type = Some("Mutation".to_owned());
        }
        if subscription_type.is_none() && types.contains_key("Subscription") {
            subscription_type = Some("Subscription".to_owned());
        }
    }

    let Some(query_type_name) = query_type else {
        errors.push(GraphQLError::new("Query root type must be provided."));
        return Err(SchemaError::new(errors));
    };

    // Compute possible types for unions & interfaces.
    let (implementations_objects, implementations_interfaces, possible_type_sets) =
        compute_implementations(&types);

    let referenced_builtin_scalars = compute_referenced_builtin_scalars(&types, &directives);

    let mut schema = Schema {
        description,
        query_type: query_type_name,
        mutation_type,
        subscription_type,
        types,
        directives,
        applied_directives: schema_directives,
        implementations_objects,
        implementations_interfaces,
        possible_type_sets,
        type_directive_provenance,
        resolvers,
        incremental_delivery,
        referenced_builtin_scalars,
    };

    // Coerce AST default values for all input values once the schema types are assembled.
    coerce_schema_defaults(&mut schema, &mut errors);

    // Run comprehensive spec schema validation.
    validate_schema(&schema, pending_dir_args, validation_options, &mut errors);

    if errors.is_empty() {
        Ok(schema)
    } else {
        Err(SchemaError::new(errors))
    }
}

/// Compute the bitmask of built-in scalars referenced by any field, argument,
/// input field, or directive argument in the schema (including introspection
/// types and built-in directives).
fn compute_referenced_builtin_scalars(
    types: &OrderedMap<String, TypeDef>,
    directives: &OrderedMap<String, DirectiveDef>,
) -> u8 {
    let mut referenced: u8 = 0;
    let mut mark = |name: &str| {
        if let Some(bit) = builtin_scalar_bit(name) {
            referenced |= bit;
        }
    };

    for ty in types.values() {
        match ty {
            TypeDef::Object(o) => {
                for field in o.fields.values() {
                    mark(field.ty.type_name());
                    for arg in field.arguments.values() {
                        mark(arg.ty.type_name());
                    }
                }
            }
            TypeDef::Interface(i) => {
                for field in i.fields.values() {
                    mark(field.ty.type_name());
                    for arg in field.arguments.values() {
                        mark(arg.ty.type_name());
                    }
                }
            }
            TypeDef::InputObject(io) => {
                for field in io.fields.values() {
                    mark(field.ty.type_name());
                }
            }
            TypeDef::Scalar(_) | TypeDef::Union(_) | TypeDef::Enum(_) => {}
        }
    }

    for dir in directives.values() {
        for arg in dir.arguments.values() {
            mark(arg.ty.type_name());
        }
    }

    // Meta-fields (`__typename: String!`, `__type(name: String!)`) always reference `String`.
    mark("String");

    referenced
}

type ImplementationsResult = (
    OrderedMap<String, Vec<String>>,
    OrderedMap<String, Vec<String>>,
    OrderedMap<String, OrderedMap<String, ()>>,
);

fn compute_implementations(types: &OrderedMap<String, TypeDef>) -> ImplementationsResult {
    let mut impl_objects: OrderedMap<String, Vec<String>> = OrderedMap::new();
    let mut impl_interfaces: OrderedMap<String, Vec<String>> = OrderedMap::new();

    for (name, ty) in types {
        match ty {
            TypeDef::Object(o) => {
                for iface in &o.interfaces {
                    if let Some(list) = impl_objects.get_mut(iface.as_str()) {
                        list.push(name.clone());
                    } else {
                        impl_objects.push_unique(iface.clone(), vec![name.clone()]);
                    }
                }
            }
            TypeDef::Interface(i) => {
                for iface in &i.interfaces {
                    if let Some(list) = impl_interfaces.get_mut(iface.as_str()) {
                        list.push(name.clone());
                    } else {
                        impl_interfaces.push_unique(iface.clone(), vec![name.clone()]);
                    }
                }
            }
            TypeDef::Union(u) => {
                impl_objects.insert(name.clone(), u.possible_types.clone());
            }
            _ => {}
        }
    }

    // Only build O(1) membership sets for abstract types with > 12 possible types;
    // smaller abstract types use linear scan over `implementations_objects`.
    let mut possible_sets: OrderedMap<String, OrderedMap<String, ()>> = OrderedMap::new();
    for (abs_name, members) in &impl_objects {
        if members.len() > 12 {
            let mut set = OrderedMap::with_capacity(members.len());
            for m in members {
                set.insert(m.clone(), ());
            }
            possible_sets.push_unique(abs_name.clone(), set);
        }
    }

    (impl_objects, impl_interfaces, possible_sets)
}

/// Explicit 3-state DFS coercion state for input-object field defaults
/// (`Unvisited` [absent from map] -> `InProgress` -> `Resolved`).
///
/// Guarantees every input-object field default is coerced at most once in
/// topological order and circular defaults (e.g. `input Node { child: Node = {} }`)
/// are rejected cleanly in O(V + E) time instead of expanding exponentially.
#[derive(Clone)]
enum DefaultCoercionState {
    InProgress,
    Resolved(Result<Option<Value>, String>),
}

fn resolve_input_field_default_by_idx(
    schema: &Schema,
    type_idx: usize,
    field_idx: usize,
    empty_vars: &OrderedMap<String, Value>,
    states: &mut OrderedMap<(usize, usize), DefaultCoercionState>,
) -> Result<Option<Value>, String> {
    let key = (type_idx, field_idx);
    let (type_name, td) = &schema.types.as_slice()[type_idx];
    let Some(io) = td.as_input_object() else {
        return Ok(None);
    };
    let (field_name, fdef) = &io.fields.as_slice()[field_idx];

    match states.get(&key) {
        Some(DefaultCoercionState::Resolved(res)) => return res.clone(),
        Some(DefaultCoercionState::InProgress) => {
            return Err(format!(
                "Circular default value for input field \"{type_name}.{field_name}\"."
            ));
        }
        None => {}
    }

    if fdef.default_value_ast.is_none() && fdef.default_value.is_none() {
        states.push_unique(key, DefaultCoercionState::Resolved(Ok(None)));
        return Ok(None);
    }

    states.push_unique(key, DefaultCoercionState::InProgress);

    let coerced = if let Some(ast_val) = &fdef.default_value_ast {
        coerce_ast_value_with_default_resolver(
            schema,
            ast_val,
            &fdef.ty,
            empty_vars,
            &mut |dep_type, dep_field| {
                resolve_input_field_default_by_name(schema, dep_type, dep_field, empty_vars, states)
            },
        )
        .map(Some)
        .map_err(|e| e.message)
    } else if let Some(raw_val) = &fdef.default_value {
        let path = format!("{type_name}.{field_name}");
        coerce_input_value_with_default_resolver(
            schema,
            raw_val,
            &fdef.ty,
            &path,
            &mut |dep_type, dep_field| {
                resolve_input_field_default_by_name(schema, dep_type, dep_field, empty_vars, states)
            },
        )
        .map(Some)
        .map_err(|errs| errs.join("; "))
    } else {
        Ok(None)
    };

    states.insert(key, DefaultCoercionState::Resolved(coerced.clone()));
    coerced
}

fn resolve_input_field_default_by_name(
    schema: &Schema,
    type_name: &str,
    field_name: &str,
    empty_vars: &OrderedMap<String, Value>,
    states: &mut OrderedMap<(usize, usize), DefaultCoercionState>,
) -> Result<Option<Value>, String> {
    let Some((type_idx, TypeDef::InputObject(io))) = schema.types.get_full(type_name) else {
        return Ok(None);
    };
    let Some((field_idx, _)) = io.fields.get_full(field_name) else {
        return Ok(None);
    };
    resolve_input_field_default_by_idx(schema, type_idx, field_idx, empty_vars, states)
}

fn coerce_input_value_def(
    schema: &Schema,
    def: &InputValueDef,
    label: impl FnOnce() -> String,
    empty_vars: &OrderedMap<String, Value>,
) -> Result<Option<Value>, String> {
    if let Some(ast_val) = &def.default_value_ast {
        coerce_ast_value(schema, ast_val, &def.ty, empty_vars).map(Some)
    } else if let Some(raw_val) = &def.default_value {
        let lbl = label();
        coerce_input_value(schema, raw_val, &def.ty, &lbl)
            .map(Some)
            .map_err(|errs| errs.join("; "))
    } else {
        Ok(None)
    }
}

#[expect(clippy::too_many_lines)]
fn coerce_schema_defaults(schema: &mut Schema, errors: &mut Vec<GraphQLError>) {
    let empty_vars = OrderedMap::new();

    // 1. Coerce all InputObject field defaults in one O(V + E) topological DFS
    //    pass with explicit cycle detection, indexed by `(type_idx, field_idx)`.
    let mut input_targets: Vec<(usize, usize)> = Vec::new();
    for (type_idx, (tname, ty)) in schema.types.as_slice().iter().enumerate() {
        if is_introspection_type(tname) || is_builtin_scalar(tname) {
            continue;
        }
        if let TypeDef::InputObject(io) = ty {
            for (field_idx, (_, f)) in io.fields.as_slice().iter().enumerate() {
                if f.default_value_ast.is_some() || f.default_value.is_some() {
                    input_targets.push((type_idx, field_idx));
                }
            }
        }
    }

    if !input_targets.is_empty() {
        let mut states: OrderedMap<(usize, usize), DefaultCoercionState> =
            OrderedMap::with_capacity(input_targets.len());
        let mut resolved_input_defaults: Vec<(usize, usize, Result<Option<Value>, String>)> =
            Vec::with_capacity(input_targets.len());

        for (type_idx, field_idx) in input_targets {
            let res = resolve_input_field_default_by_idx(
                schema,
                type_idx,
                field_idx,
                &empty_vars,
                &mut states,
            );
            resolved_input_defaults.push((type_idx, field_idx, res));
        }

        let types_slice = schema.types.as_mut_slice();
        for (type_idx, field_idx, res) in resolved_input_defaults {
            match res {
                Ok(Some(val)) => {
                    if let TypeDef::InputObject(io) = &mut types_slice[type_idx].1 {
                        io.fields.as_mut_slice()[field_idx].1.default_value = Some(val);
                    }
                }
                Ok(None) => {}
                Err(msg) => {
                    let tname = &types_slice[type_idx].0;
                    let fname = match &types_slice[type_idx].1 {
                        TypeDef::InputObject(io) => io.fields.as_slice()[field_idx].0.as_str(),
                        _ => "",
                    };
                    errors.push(GraphQLError::new(format!(
                        "Invalid default value for input field \"{tname}.{fname}\": {msg}"
                    )));
                }
            }
        }
    }

    // 2. Coerce Object / Interface field argument defaults and Directive argument
    //    defaults against the finalized InputObject defaults (zero String clones).
    let mut field_arg_updates: Vec<(usize, usize, usize, Value)> = Vec::new();
    for (type_idx, (tname, ty)) in schema.types.as_slice().iter().enumerate() {
        if is_introspection_type(tname) || is_builtin_scalar(tname) {
            continue;
        }
        let Some(fields) = ty.fields() else {
            continue;
        };
        for (field_idx, (fname, field)) in fields.as_slice().iter().enumerate() {
            if field.arguments.is_empty() {
                continue;
            }
            for (arg_idx, (aname, arg)) in field.arguments.as_slice().iter().enumerate() {
                if arg.default_value_ast.is_none() && arg.default_value.is_none() {
                    continue;
                }
                match coerce_input_value_def(
                    schema,
                    arg,
                    || format!("{tname}.{fname}({aname}:)"),
                    &empty_vars,
                ) {
                    Ok(Some(val)) => {
                        field_arg_updates.push((type_idx, field_idx, arg_idx, val));
                    }
                    Ok(None) => {}
                    Err(msg) => errors.push(GraphQLError::new(format!(
                        "Invalid default value for argument \"{tname}.{fname}({aname}:)\": {msg}"
                    ))),
                }
            }
        }
    }

    let mut dir_arg_updates: Vec<(usize, usize, Value)> = Vec::new();
    for (dir_idx, (dname, dir)) in schema.directives.as_slice().iter().enumerate() {
        for (arg_idx, (aname, arg)) in dir.arguments.as_slice().iter().enumerate() {
            if arg.default_value_ast.is_none() && arg.default_value.is_none() {
                continue;
            }
            match coerce_input_value_def(schema, arg, || format!("@{dname}({aname}:)"), &empty_vars)
            {
                Ok(Some(val)) => {
                    dir_arg_updates.push((dir_idx, arg_idx, val));
                }
                Ok(None) => {}
                Err(msg) => errors.push(GraphQLError::new(format!(
                    "Invalid default value for directive argument \"@{dname}({aname}:)\": {msg}"
                ))),
            }
        }
    }

    let types_slice = schema.types.as_mut_slice();
    for (type_idx, field_idx, arg_idx, val) in field_arg_updates {
        match &mut types_slice[type_idx].1 {
            TypeDef::Object(o) => {
                o.fields.as_mut_slice()[field_idx]
                    .1
                    .arguments
                    .as_mut_slice()[arg_idx]
                    .1
                    .default_value = Some(val);
            }
            TypeDef::Interface(i) => {
                i.fields.as_mut_slice()[field_idx]
                    .1
                    .arguments
                    .as_mut_slice()[arg_idx]
                    .1
                    .default_value = Some(val);
            }
            _ => {}
        }
    }

    let dirs_slice = schema.directives.as_mut_slice();
    for (dir_idx, arg_idx, val) in dir_arg_updates {
        dirs_slice[dir_idx].1.arguments.as_mut_slice()[arg_idx]
            .1
            .default_value = Some(val);
    }
}
