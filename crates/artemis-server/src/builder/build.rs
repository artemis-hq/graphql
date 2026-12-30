//! Schema assembly, federation transform, directive wiring, and final [`Server`]
//! construction in [`ServerBuilder::build`].

use std::sync::Arc;

use artemis_core::{
    CACHE_CONTROL_DIRECTIVE_NAME, CACHE_CONTROL_DIRECTIVE_SDL, CacheControlInstrumentation,
    DocumentCache, FieldResolver, Instrumentation, PersistedOperations, ResolveContext,
    ResolveFuture, ResolverRegistry, SchemaBuilder, TypeDef, is_introspection_type,
};
use artemis_federation::{
    EntityResolverRegistry, FederatedTracingInstrumentation, FederatedTracingOptions,
    FederationError, SubgraphBuilder, TransformedSubgraph,
};
use artemis_parser as ast;

use crate::context::{LoaderObserverConfig, Shared};
use crate::diagnostics::{BuildError, Diagnostic, DiagnosticCode, hint};
use crate::directive::{DirectiveSite, DirectiveTarget, DirectiveWiring};
use crate::error::ErrorPolicy;
use crate::lifecycle::{
    BuildEvent, Detection, DirectiveKnowledge, Federation, Stage, builtin_directives,
    decide_federation, transition,
};
use crate::pipeline::{
    PersistedDecision, PersistedHooks, TrustedSetting, UserHooks, assemble, decide_persisted,
};
use crate::resolver::PropertyResolver;
use crate::sdl::{FnvBuildHasher, SchemaIndex, SdlSource};
use crate::server::{
    AlignedInstStripe, BuiltSchema, INST_STRIPES, Server, ServerInner, StripedInstrumentations,
};

use super::registrations::{install_field_resolver, install_subscribe_resolver};
use super::{
    DocumentCacheSetting, EntityMake, FastHashSet, FederationMode, InstallScalar,
    InstallTypeResolver, Make, MultiEntityRegistration, PersistedConfig, SchemaInput,
    ServerBuilder, SubscribeResolverMake, TransformedInput,
};

impl ServerBuilder {
    /// Build the schema, verify every registration against it, and return
    /// the [`Server`] — or a [`BuildError`] listing every problem found.
    pub fn build(mut self) -> Result<Server, BuildError> {
        // 1 & 2. Load SDL sources (or accept a pre-transformed subgraph),
        //        build `SchemaIndex`, decide federation, and run the
        //        federation transform when needed.
        let (stage, docs, index, transformed, mut diags) = self.load_and_transform();
        let federated = stage.federation() == Federation::On;
        let has_schema_wirers = !self.schema_wirers.is_empty();

        // 3. Verify static registrations.
        let verified = self.verify_registrations(
            &index,
            stage,
            transformed.as_ref(),
            has_schema_wirers,
            &mut diags,
        );

        // 4. Build the executable schema with the valid registrations, so
        //    schema errors are reported alongside registration errors.
        let loader_observer = LoaderObserverConfig::from_parts(
            std::mem::take(&mut self.loader_observers),
            std::mem::take(&mut self.loader_observer_factories),
        );
        let shared = Arc::new(Shared::new(
            std::mem::take(&mut self.app),
            ErrorPolicy::new(
                verified.mappers,
                self.expose_internal,
                self.internal_hook.take(),
                self.fallback_error_mapper.take(),
                std::mem::take(&mut self.field_error_transformers),
            ),
            std::mem::take(&mut self.loaders),
            loader_observer,
        ));
        let registry = build_resolver_registry(
            &shared,
            verified.fields,
            verified.subscribe_resolvers,
            verified.type_resolvers,
            verified.default_type_resolver,
        );

        // Release `SchemaIndex` before Step 4 allocates the executable `Schema`,
        // keeping startup peak live heap lower. Only retain declared directive
        // names when directive wirings actually need to check against them.
        let declared_directives: Vec<String> = if verified.directives.is_empty() {
            Vec::new()
        } else {
            index.directive_definitions().map(str::to_owned).collect()
        };
        drop(index);

        let (stage, mut built, static_entity_registry) = self.build_executable_schema(
            stage,
            SchemaBuildInputs {
                docs,
                transformed,
                registry,
                scalars: verified.scalars,
                entities: verified.entities,
                multi_entities: verified.multi_entities,
                default_entity: verified.default_entity,
                defer_entity_install: has_schema_wirers,
            },
            &shared,
            &mut diags,
        );

        // 4a. Schema-aware programmatic wiring (`wire_schema` / `try_wire_schema`):
        //     runs once the merged, validated `Schema` is built, before
        //     missing-registration requirements are finalized and before
        //     directive wirings wrap field resolvers. Zero cost when unused.
        let wired_coverage = if let Some(static_wiring) = verified.static_wiring
            && let Some(built_schema) = built.as_mut()
        {
            Some(super::wire::apply_schema_wirers(
                std::mem::take(&mut self.schema_wirers),
                built_schema,
                &shared,
                static_wiring,
                static_entity_registry,
                &mut diags,
            ))
        } else {
            None
        };

        // 4b. Finalize held missing-registration diagnostics against the built
        //     schema, any `wire_schema` registrations, and `FilteredRequirements`.
        //     Without a schema the held diagnostics are dropped: reporting an
        //     element a filter or wiring hook would satisfy would be wrong,
        //     and the build already fails with the schema's own errors.
        if let Some(built) = &built {
            super::verify::report_held(
                verified.held,
                &self.requirements,
                built.schema(),
                built.federation_metadata(),
                wired_coverage.as_ref(),
                &mut diags,
            );
        }

        // 5. Directive wiring: a name is only reported unknown when the
        //    stage knows every directive the schema declares. Runs after
        //    `wire_schema` so directive wirings wrap wired resolvers too.
        self.wire_directives(
            stage,
            &mut built,
            verified.directives,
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

    #[deny(clippy::wildcard_enum_match_arm)]
    fn load_and_transform(
        &mut self,
    ) -> (
        Stage,
        Vec<ast::Document>,
        SchemaIndex,
        Option<TransformedSubgraph>,
        Vec<Diagnostic>,
    ) {
        match std::mem::take(&mut self.transformed) {
            TransformedInput::None => {
                let has_default_sources = !self.default_sources.is_empty();
                let (mut docs, mut diags, complete) = parse_sources(
                    std::mem::take(&mut self.sources),
                    std::mem::take(&mut self.default_sources),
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
                if has_default_sources && complete && federation == Federation::On {
                    // Fold a `default_sdl` federation `@link` into the user's so the
                    // served subgraph SDL carries a single merged link. On failure the
                    // documents are left untouched and the federation transform below
                    // re-resolves the same links (`FederationSpec::from_links`) and
                    // reports the incompatibility, so the diagnostics are not lost.
                    let _ = artemis_federation::merge_federation_links_in_documents(&mut docs);
                }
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

                let (stage, transformed) = apply_federation(stage, &mut docs, &mut diags);
                (stage, docs, index, transformed, diags)
            }
            TransformedInput::One(transformed) => self.load_pre_transformed(Some(*transformed)),
            TransformedInput::Multiple => self.load_pre_transformed(None),
        }
    }

    fn load_pre_transformed(
        &mut self,
        transformed: Option<TransformedSubgraph>,
    ) -> (
        Stage,
        Vec<ast::Document>,
        SchemaIndex,
        Option<TransformedSubgraph>,
        Vec<Diagnostic>,
    ) {
        let mut diags = std::mem::take(&mut self.read_errors);
        let has_other_sources =
            !self.sources.is_empty() || !self.default_sources.is_empty() || !diags.is_empty();
        self.sources.clear();
        self.default_sources.clear();
        if transformed.is_none() {
            diags.push(Diagnostic::new(
                DiagnosticCode::ConflictingSchemaSource,
                "ServerBuilder::transformed_subgraph can only be called once",
            ));
        }
        if has_other_sources {
            diags.push(Diagnostic::new(
                DiagnosticCode::ConflictingSchemaSource,
                "cannot combine ServerBuilder::transformed_subgraph with sdl / \
                 sdl_named / sdl_document / sdl_path / default_sdl",
            ));
        }
        let fed_off = self.federation == FederationMode::Off;
        if fed_off {
            diags.push(Diagnostic::new(
                DiagnosticCode::FederationDisabled,
                "ServerBuilder::transformed_subgraph supplies a federation subgraph \
                 and cannot be combined with FederationMode::Off",
            ));
        }
        if let Some(mut transformed) = transformed
            && !has_other_sources
            && !fed_off
        {
            if self.cache_control.is_some() {
                inject_cache_control_into_transformed(&mut transformed);
            }
            let index = SchemaIndex::new(std::slice::from_ref(&transformed.document));
            let stage = advance(Stage::Loading, BuildEvent::PreTransformed);
            return (stage, Vec::new(), index, Some(transformed), diags);
        }
        let fed = if fed_off {
            Federation::Off
        } else {
            Federation::On
        };
        let stage = advance(Stage::Loading, BuildEvent::SourcesIncomplete(fed));
        (stage, Vec::new(), SchemaIndex::default(), None, diags)
    }

    fn build_executable_schema(
        &mut self,
        mut stage: Stage,
        inputs: SchemaBuildInputs,
        shared: &Arc<Shared>,
        diags: &mut Vec<Diagnostic>,
    ) -> (Stage, Option<BuiltSchema>, EntityResolverRegistry) {
        if !stage.builds_schema() {
            return (stage, None, EntityResolverRegistry::new());
        }
        let SchemaBuildInputs {
            docs,
            transformed,
            registry,
            scalars,
            entities,
            multi_entities,
            default_entity,
            defer_entity_install,
        } = inputs;
        let mut built: Option<BuiltSchema> = None;
        let mut deferred_entities = EntityResolverRegistry::new();
        if stage == Stage::Linked {
            let mut sb = SubgraphBuilder::new()
                .add_transformed(transformed.expect("a linked subgraph has its transform"));
            let scalar_shared = Arc::clone(shared);
            let incremental = self.incremental_delivery;
            sb = sb
                .resolvers(registry)
                .validation_options(self.schema_validation_options)
                .federation_validation_options(self.federation_validation_options)
                .map_schema_builder(move |mut b| {
                    b = b.incremental_delivery(incremental);
                    for install in scalars {
                        b = install(&scalar_shared, b);
                    }
                    b
                });
            let entity_registry =
                build_entity_registry(shared, entities, multi_entities, default_entity);
            if defer_entity_install {
                deferred_entities = entity_registry;
            } else {
                sb = sb.entity_resolvers(entity_registry);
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
            for install in scalars {
                sb = install(shared, sb);
            }
            match sb
                .resolvers(registry)
                .incremental_delivery(self.incremental_delivery)
                .validation_options(self.schema_validation_options)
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
        (stage, built, deferred_entities)
    }

    fn wire_directives(
        &self,
        stage: Stage,
        built: &mut Option<BuiltSchema>,
        directives: Vec<(String, Arc<dyn DirectiveWiring>)>,
        declared_directives: &[String],
        federated: bool,
        diags: &mut Vec<Diagnostic>,
    ) {
        if directives.is_empty() {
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
        for (name, wiring) in directives {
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
            && let Some(built_schema) = built.as_mut()
        {
            apply_wirings(built_schema, federated, &valid_wirings, diags);
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn resolve_persisted_operations(
        &mut self,
        diags: &mut Vec<Diagnostic>,
    ) -> Option<Arc<PersistedOperations>> {
        let trusted_setting = |t: &artemis_core::TrustedOperationsConfig| {
            if t.is_allow_list() {
                TrustedSetting::AllowList
            } else {
                TrustedSetting::Permissive
            }
        };
        match std::mem::take(&mut self.persisted_config) {
            PersistedConfig::None => {
                debug_assert_eq!(
                    decide_persisted(false, TrustedSetting::None, false),
                    PersistedDecision::Off
                );
                None
            }
            PersistedConfig::Explicit(persisted) => {
                debug_assert_eq!(
                    decide_persisted(true, TrustedSetting::None, false),
                    PersistedDecision::Explicit
                );
                Some(persisted)
            }
            PersistedConfig::Trusted(trusted) => {
                debug_assert_eq!(
                    decide_persisted(false, trusted_setting(&trusted), false),
                    PersistedDecision::Trusted
                );
                Some(Arc::new(PersistedOperations::trusted(trusted)))
            }
            PersistedConfig::Apq(apq) => {
                debug_assert_eq!(
                    decide_persisted(false, TrustedSetting::None, true),
                    PersistedDecision::Apq
                );
                Some(Arc::new(PersistedOperations::apq(apq)))
            }
            PersistedConfig::TrustedAndApq(trusted, apq) => {
                debug_assert_eq!(
                    decide_persisted(false, trusted_setting(&trusted), true),
                    if trusted.is_allow_list() {
                        PersistedDecision::RejectAllowListWithApq
                    } else {
                        PersistedDecision::TrustedAndApq
                    }
                );
                match PersistedOperations::trusted_and_apq(trusted, apq) {
                    Ok(persisted) => Some(Arc::new(persisted)),
                    Err(message) => {
                        diags.push(Diagnostic::new(
                            DiagnosticCode::InvalidPersistedOperations,
                            message,
                        ));
                        None
                    }
                }
            }
            PersistedConfig::ConflictExplicitCombined => {
                debug_assert_eq!(
                    decide_persisted(true, TrustedSetting::None, true),
                    PersistedDecision::RejectExplicitCombined
                );
                diags.push(Diagnostic::new(
                    DiagnosticCode::InvalidPersistedOperations,
                    "ServerBuilder::persisted_operations cannot be combined with \
                     apq or trusted_operations",
                ));
                None
            }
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
        let outer_instrumentations = self.outer_instrumentations;
        let mut user_instrumentations = self.instrumentations;
        if let Some(opts) = self.cache_control {
            user_instrumentations.push(Arc::new(CacheControlInstrumentation::with_options(opts)));
        }
        let pipeline = assemble(
            self.federated_tracing.is_some(),
            PersistedHooks::of(persisted_operations.as_deref()),
            document_cache.is_some(),
            UserHooks::of(&outer_instrumentations, &user_instrumentations),
        );
        let instrumentations = assemble_instrumentations(
            outer_instrumentations,
            self.federated_tracing,
            persisted_operations.as_ref(),
            document_cache.as_ref(),
            user_instrumentations,
        );
        let cache_only_inst = if pipeline.execute_route() == crate::pipeline::Route::Resolve {
            document_cache.as_ref().map(|c| {
                StripedInstrumentations::new(Arc::new([Arc::clone(c) as Arc<dyn Instrumentation>]))
            })
        } else {
            None
        };
        let event_loaders: Option<Arc<dyn artemis_core::EventScope>> = (!shared.loaders.is_empty())
            .then(|| {
                Arc::new(crate::subscription::EventLoaders::PerEvent {
                    server_id: shared.server_id,
                }) as Arc<dyn artemis_core::EventScope>
            });
        Server::from_inner(ServerInner {
            built,
            sdl: std::sync::OnceLock::new(),
            shared,
            event_loaders,
            instrumentations,
            inst_stripes: [const { AlignedInstStripe::new() }; INST_STRIPES],
            cache_only_inst,
            document_cache,
            persisted_operations,
            pipeline,
            parse_options: self.parse_options.0,
            max_depth: self.max_depth.0,
            introspection: self.introspection.0,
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
    scalars: Vec<InstallScalar>,
    entities: Vec<(String, EntityMake)>,
    multi_entities: Vec<MultiEntityRegistration>,
    default_entity: Option<EntityMake>,
    defer_entity_install: bool,
}

fn build_resolver_registry(
    shared: &Arc<Shared>,
    fields: Vec<(String, String, Make)>,
    subscribe_resolvers: Vec<(String, String, SubscribeResolverMake)>,
    type_resolvers: Vec<InstallTypeResolver>,
    default_type_resolver: Option<InstallTypeResolver>,
) -> ResolverRegistry {
    let mut registry = ResolverRegistry::new();
    for (type_name, field, make) in fields {
        install_field_resolver(&mut registry, shared, type_name, field, make);
    }
    for (type_name, field, make) in subscribe_resolvers {
        install_subscribe_resolver(&mut registry, shared, type_name, field, make);
    }
    for install in type_resolvers {
        install(&mut registry);
    }
    if let Some(install) = default_type_resolver {
        install(&mut registry);
    }
    registry
}

fn build_entity_registry(
    shared: &Arc<Shared>,
    entities: Vec<(String, EntityMake)>,
    multi_entities: Vec<MultiEntityRegistration>,
    default_entity: Option<EntityMake>,
) -> EntityResolverRegistry {
    let mut entity_registry = EntityResolverRegistry::new();
    for (type_name, make) in entities {
        entity_registry.register_impl(type_name, make.make(shared));
    }
    for group in multi_entities {
        let resolver = group.make.make(shared);
        for type_name in group.type_names {
            entity_registry.register_impl(type_name, Arc::clone(&resolver));
        }
    }
    if let Some(default_make) = default_entity {
        entity_registry.set_default(default_make.make(shared));
    }
    entity_registry
}

/// Stage 1: parse every user and default SDL source (AST sources pass through
/// directly), collect every syntax diagnostic, merge fallback `scalar` and
/// `directive` definitions from `default_sources`, and report whether all
/// sources loaded and parsed cleanly.
fn parse_sources(
    sources: Vec<SchemaInput>,
    default_sources: Vec<SdlSource>,
    mut diags: Vec<Diagnostic>,
) -> (Vec<ast::Document>, Vec<Diagnostic>, bool) {
    let every_source_read = diags.is_empty();
    if sources.is_empty() && default_sources.is_empty() && diags.is_empty() {
        diags.push(Diagnostic::new(
            DiagnosticCode::NoSchema,
            "no SDL was added (use ServerBuilder::sdl or ServerBuilder::sdl_path)",
        ));
    }

    let mut user_docs = Vec::with_capacity(sources.len());
    let mut syntax_ok = true;
    for (idx, src) in sources.into_iter().enumerate() {
        match src {
            SchemaInput::Ast(doc) => user_docs.push(doc),
            SchemaInput::Sdl(src) => match ast::parse_type_system(&src.text).into_result() {
                Ok(doc) => user_docs.push(doc),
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

    let mut default_docs = Vec::with_capacity(default_sources.len());
    for (idx, src) in default_sources.into_iter().enumerate() {
        match ast::parse_type_system(&src.text).into_result() {
            Ok(doc) => default_docs.push(doc),
            Err(errors) => {
                syntax_ok = false;
                let name = src
                    .name
                    .unwrap_or_else(|| format!("default_sdl #{}", idx + 1));
                for e in errors {
                    diags.push(
                        Diagnostic::new(
                            DiagnosticCode::SdlSyntax,
                            format!("{} ({}:{})", e.message, e.location.line, e.location.column),
                        )
                        .at(name.clone()),
                    );
                }
            }
        }
    }

    let docs = merge_default_documents(user_docs, default_docs);

    // The build's state is one `Stage` (see `lifecycle.rs` and
    // `spec/Build.tla`): it decides which checks can run. A source that
    // did not load or parse leaves the schema `Incomplete`, and checking
    // registrations against the rest would only produce noise.
    let complete = every_source_read && syntax_ok && !docs.is_empty();
    (docs, diags, complete)
}

/// Append `default_docs` to `user_docs`, dropping any `scalar` or `directive`
/// definition from `default_docs` whose name is already declared in `user_docs`
/// or in an earlier `default_docs` entry.
///
/// User documents are never filtered, so duplicate definitions between two user
/// sources remain strictly rejected.
#[deny(clippy::wildcard_enum_match_arm)]
fn merge_default_documents(
    mut user_docs: Vec<ast::Document>,
    default_docs: Vec<ast::Document>,
) -> Vec<ast::Document> {
    if default_docs.is_empty() {
        return user_docs;
    }

    let mut declared_types: FastHashSet<String> = FastHashSet::with_hasher(FnvBuildHasher);
    let mut declared_directives: FastHashSet<String> = FastHashSet::with_hasher(FnvBuildHasher);
    for doc in &user_docs {
        for def in &doc.definitions {
            match def {
                ast::Definition::Type(td) => {
                    declared_types.insert(td.name().as_str().to_owned());
                }
                ast::Definition::Directive(dd) => {
                    declared_directives.insert(dd.name.as_str().to_owned());
                }
                ast::Definition::Schema(_)
                | ast::Definition::SchemaExtension(_)
                | ast::Definition::TypeExtension(_)
                | ast::Definition::DirectiveExtension(_)
                | ast::Definition::Operation(_)
                | ast::Definition::Fragment(_) => {}
            }
        }
    }

    user_docs.reserve(default_docs.len());
    for mut doc in default_docs {
        doc.definitions.retain(|def| match def {
            ast::Definition::Directive(dd) => {
                declared_directives.insert(dd.name.as_str().to_owned())
            }
            ast::Definition::Type(td) => match td {
                ast::TypeDefinition::Scalar(s) => declared_types.insert(s.name.as_str().to_owned()),
                ast::TypeDefinition::Object(_)
                | ast::TypeDefinition::Interface(_)
                | ast::TypeDefinition::Union(_)
                | ast::TypeDefinition::Enum(_)
                | ast::TypeDefinition::InputObject(_) => true,
            },
            ast::Definition::Schema(_)
            | ast::Definition::SchemaExtension(_)
            | ast::Definition::TypeExtension(_)
            | ast::Definition::DirectiveExtension(_)
            | ast::Definition::Operation(_)
            | ast::Definition::Fragment(_) => true,
        });
        if !doc.definitions.is_empty() {
            user_docs.push(doc);
        }
    }
    user_docs
}

/// Inject the built-in `@cacheControl` directive (and `CacheControlScope` enum
/// if not already declared) into a complete set of parsed SDL documents.
fn inject_cache_control(docs: &mut Vec<ast::Document>) {
    if let Some(cc_doc) = build_cache_control_doc(docs) {
        docs.push(cc_doc);
    }
}

/// Inject the built-in `@cacheControl` directive into an already-transformed
/// subgraph: into its executable document and into the SDL `_service { sdl }`
/// serves, which composition rejects if it applies an undeclared directive.
fn inject_cache_control_into_transformed(transformed: &mut TransformedSubgraph) {
    if let Some(cc_doc) = build_cache_control_doc(std::slice::from_ref(&transformed.document)) {
        if !transformed.sdl.is_empty() {
            transformed.sdl.push('\n');
        }
        transformed.sdl.push_str(&ast::print_document(&cc_doc));
        transformed.document.definitions.extend(cc_doc.definitions);
    }
}

fn build_cache_control_doc(docs: &[ast::Document]) -> Option<ast::Document> {
    let mut has_directive = false;
    let mut has_scope_enum = false;
    for doc in docs {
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
    if has_directive {
        return None;
    }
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
    Some(
        ast::parse_type_system(sdl)
            .into_result()
            .expect("built-in @cacheControl SDL is valid"),
    )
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

/// Assemble the runtime instrumentation slice outermost first:
/// `outer_instrumentations -> federated_tracing -> persisted_operations -> document_cache -> user_instrumentations`.
/// Avoids an intermediate `Vec` + copy in the common built-ins-only configurations.
fn assemble_instrumentations(
    outer_instrumentations: Vec<Arc<dyn Instrumentation>>,
    federated_tracing: Option<FederatedTracingOptions>,
    persisted_operations: Option<&Arc<PersistedOperations>>,
    document_cache: Option<&Arc<DocumentCache>>,
    user_instrumentations: Vec<Arc<dyn Instrumentation>>,
) -> Option<Arc<[Arc<dyn Instrumentation>]>> {
    if outer_instrumentations.is_empty() && user_instrumentations.is_empty() {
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
        let mut insts =
            Vec::with_capacity(outer_instrumentations.len() + extra + user_instrumentations.len());
        insts.extend(outer_instrumentations);
        if let Some(opts) = federated_tracing {
            // Place federated tracing outside persisted operations,
            // `document_cache`, and inner user instrumentations so its duration
            // covers them and its `on_request_end` runs after inner hooks (while
            // outer request-boundary observers wrap the full response including
            // `extensions.ftv1`). Federated tracing does not observe PARSE or
            // VALIDATE, so outer instrumentations, persisted operations, and
            // `document_cache` run in that order for parse/validation.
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
    built: &mut BuiltSchema,
    federated: bool,
    wirings: &[(String, Arc<dyn DirectiveWiring>)],
    diags: &mut Vec<Diagnostic>,
) {
    let updates = {
        let schema = built.schema();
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
                        arg_sites.iter().rev().map(|&(d, arg, w)| {
                            (d, DirectiveTarget::ArgumentDefinition, Some(arg), w)
                        }),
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
        updates
    };
    let registry = built.resolvers_mut();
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
        ResolveFuture::ok(ctx.parent.clone())
    }

    #[inline]
    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        Some(ResolveFuture::ok(ctx.parent.clone()))
    }

    #[inline]
    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        Some(ResolveFuture::ok(ctx.parent.clone()))
    }
}
