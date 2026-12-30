//! Schema-aware programmatic wiring ([`SchemaWiringContext`]) invoked via
//! [`crate::ServerBuilder::wire_schema`] and
//! [`crate::ServerBuilder::try_wire_schema`].
//!
//! Callbacks run once during [`crate::ServerBuilder::build`] right after the
//! merged, validated [`Schema`] (and optional [`SubgraphMetadata`]) is built,
//! before missing-registration [`crate::Requirements`] /
//! [`crate::FilteredRequirements`] diagnostics are finalized and before
//! [`crate::DirectiveWiring`] wraps field resolvers.

use std::sync::Arc;

use artemis_core::Schema;
use artemis_federation::{EntityResolver, EntityResolverRegistry, SubgraphMetadata};
use artemis_parser::OperationType;

use crate::context::Shared;
use crate::diagnostics::{Diagnostic, DiagnosticCode};
use crate::handler::marker;
use crate::sdl::FnvBuildHasher;
use crate::server::BuiltSchema;

#[cfg(doc)]
use super::registrations::doc_links::*;
use super::registrations::{
    RegistrationSink, ResolverRegistrations, impl_resolver_methods, install_field_resolver,
    install_subscribe_resolver,
};
use super::verify::{
    check_abstract_on, check_entity_key_against_metadata, check_entity_loader, check_entity_on,
    check_field_kind_on, check_field_on, check_list_on, check_subscription_root_on,
    federation_disabled_diag, is_federation_field,
};
use super::{
    EntityMake, EntityRegistration, FastHashMap, FastHashSet, FieldKind, FieldRegistration,
    InstallTypeResolver, Make, MultiEntityRegistration, SubscribeRegistration,
    SubscribeResolverMake, Target,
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
    registrations: ResolverRegistrations,
    ignored_fields: Vec<(String, String)>,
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

impl RegistrationSink for SchemaWiringContext<'_> {
    fn record_built_field(&mut self, target: Target, field: String, built: marker::BuiltField) {
        if let Some(type_name) = self.resolve_target_name(&target) {
            self.live_fields.insert(type_name.to_owned(), field.clone());
        }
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
        if let Some(type_name) = self.resolve_target_name(&target) {
            self.live_subscribes
                .insert(type_name.to_owned(), field.clone());
        }
        self.registrations
            .subscribe_resolvers
            .push(SubscribeRegistration {
                target,
                field,
                make: built.make,
            });
    }

    fn record_default(&mut self, target: Target, field: String) {
        if let Some(type_name) = self.resolve_target_name(&target) {
            self.live_defaults
                .insert(type_name.to_owned(), field.clone());
        }
        self.registrations.defaults.push((target, field));
    }

    fn record_type_resolver(&mut self, name: String, install: InstallTypeResolver) {
        self.live_type_resolvers.insert(name.clone());
        self.registrations.type_resolvers.push((name, install));
    }

    fn record_default_type_resolver(&mut self, install: InstallTypeResolver) {
        self.registrations.default_type_resolvers.push(install);
    }

    fn record_entity(&mut self, type_name: String, make: EntityMake) {
        self.live_entities.insert(type_name.clone());
        self.registrations
            .entities
            .push(EntityRegistration { type_name, make });
    }

    fn record_multi_entity(&mut self, type_names: Vec<String>, make: EntityMake) {
        for name in &type_names {
            self.live_entities.insert(name.clone());
        }
        self.registrations
            .multi_entities
            .push(MultiEntityRegistration { type_names, make });
    }

    fn record_default_entity(&mut self, make: EntityMake) {
        self.registrations.default_entities.push(make);
    }
}

impl_resolver_methods!(borrowed, SchemaWiringContext<'_>);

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
            registrations: ResolverRegistrations::default(),
            ignored_fields: Vec::new(),
            ignored_entities: Vec::new(),
            errors: Vec::new(),
            live_fields: CoordSet::default(),
            live_subscribes: CoordSet::default(),
            live_defaults: CoordSet::default(),
            live_type_resolvers: FastHashSet::with_hasher(FnvBuildHasher),
            live_entities: FastHashSet::with_hasher(FnvBuildHasher),
        }
    }

    fn resolve_target_name<'b>(&'b self, target: &'b Target) -> Option<&'b str> {
        match target {
            Target::Type(t) => Some(t.as_str()),
            Target::Root(OperationType::Query) => Some(self.schema.query_type_name()),
            Target::Root(OperationType::Mutation) => self.schema.mutation_type_name(),
            Target::Root(OperationType::Subscription) => self.schema.subscription_type_name(),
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
        self.static_state.has_default_type_resolver
            || !self.registrations.default_type_resolvers.is_empty()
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
        self.static_state.has_default_entity_resolver
            || !self.registrations.default_entities.is_empty()
    }

    // ------------------------------------------------------------------
    // Error reporting & requirement opt-outs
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
}

/// Verified wired registrations ready to install onto [`BuiltSchema`].
#[derive(Default)]
struct WiredInstallPlan {
    fields: Vec<(String, String, Make)>,
    subscribes: Vec<(String, String, SubscribeResolverMake)>,
    type_resolvers: Vec<InstallTypeResolver>,
    default_type_resolver: Option<InstallTypeResolver>,
    entities: Vec<(String, Arc<dyn EntityResolver>)>,
    default_entity: Option<Arc<dyn EntityResolver>>,
}

/// Run all `wire_schema` / `try_wire_schema` callbacks in registration order,
/// verify every wired registration against the built schema and static
/// registrations, install valid resolvers into `built`, and return what was
/// covered so `report_held` can filter out satisfied requirements.
pub(super) fn apply_schema_wirers(
    wirers: Vec<super::SchemaWirer>,
    built: &mut BuiltSchema,
    shared: &Arc<Shared>,
    static_state: StaticWiringState,
    entity_registry: EntityResolverRegistry,
    diags: &mut Vec<Diagnostic>,
) -> WiredCoverage {
    let (regs, ignored_fields, ignored_entities, errors) = {
        let mut ctx = SchemaWiringContext::new(
            built.schema(),
            built.federation_metadata(),
            shared,
            &static_state,
        );
        for wirer in wirers {
            wirer(&mut ctx);
        }
        (
            ctx.registrations,
            ctx.ignored_fields,
            ctx.ignored_entities,
            ctx.errors,
        )
    };
    diags.extend(errors);

    let (coverage, plan) = {
        let mut v = WireVerifier {
            schema: built.schema(),
            metadata: built.federation_metadata(),
            shared,
            static_state,
            coverage: WiredCoverage::default(),
            plan: WiredInstallPlan::default(),
            diags,
        };
        let (dup_field_reported, wired_sub_events) = v.verify_fields(regs.fields);
        v.verify_subscribes(regs.subscribe_resolvers, wired_sub_events);
        v.verify_defaults_and_ignores(regs.defaults, ignored_fields, dup_field_reported);
        v.verify_type_resolvers(regs.type_resolvers, regs.default_type_resolvers);
        v.verify_entities(
            regs.entities,
            regs.multi_entities,
            regs.default_entities,
            ignored_entities,
        );
        (v.coverage, v.plan)
    };

    install_wired_plan(built, shared, plan, entity_registry);
    coverage
}

struct WireVerifier<'a> {
    schema: &'a Schema,
    metadata: Option<&'a SubgraphMetadata>,
    shared: &'a Arc<Shared>,
    static_state: StaticWiringState,
    coverage: WiredCoverage,
    plan: WiredInstallPlan,
    diags: &'a mut Vec<Diagnostic>,
}

impl WireVerifier<'_> {
    #[inline]
    const fn federated(&self) -> bool {
        self.metadata.is_some()
    }

    fn verify_fields(
        &mut self,
        fields: Vec<FieldRegistration>,
    ) -> (CoordSet, Vec<(String, String)>) {
        let federated = self.federated();
        let mut dup_field_reported = CoordSet::default();
        let mut wired_sub_events = Vec::new();
        for reg in fields {
            let Some(type_name) =
                resolve_schema_target(self.schema, &reg.target, &reg.field, self.diags)
            else {
                continue;
            };
            let first = if self.static_state.fields.contains(type_name, &reg.field) {
                if dup_field_reported.insert(type_name.to_owned(), reg.field.clone()) {
                    self.diags.push(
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
                self.static_state
                    .fields
                    .insert(type_name.to_owned(), reg.field.clone());
                if self.static_state.defaults.contains(type_name, &reg.field) {
                    if dup_field_reported.insert(type_name.to_owned(), reg.field.clone()) {
                        self.diags.push(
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

            let valid = check_field_on(self.schema, federated, type_name, &reg.field, self.diags)
                && check_field_kind_on(self.schema, type_name, &reg.field, reg.kind, self.diags)
                && (reg.kind != FieldKind::ListStream
                    || check_list_on(self.schema, type_name, &reg.field, self.diags));

            if first {
                self.coverage
                    .fields
                    .insert(type_name.to_owned(), reg.field.clone());
                if valid {
                    if reg.kind == FieldKind::SubscriptionEvent {
                        wired_sub_events.push((type_name.to_owned(), reg.field.clone()));
                    }
                    self.plan
                        .fields
                        .push((type_name.to_owned(), reg.field, reg.make));
                }
            }
        }
        (dup_field_reported, wired_sub_events)
    }

    fn verify_subscribes(
        &mut self,
        subscribes: Vec<SubscribeRegistration>,
        wired_sub_events: Vec<(String, String)>,
    ) {
        let federated = self.federated();
        let mut dup_sub_reported = CoordSet::default();
        for reg in subscribes {
            let Some(type_name) =
                resolve_schema_target(self.schema, &reg.target, &reg.field, self.diags)
            else {
                continue;
            };
            let first = if self.static_state.subscribes.contains(type_name, &reg.field) {
                if dup_sub_reported.insert(type_name.to_owned(), reg.field.clone()) {
                    self.diags.push(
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
                self.static_state
                    .subscribes
                    .insert(type_name.to_owned(), reg.field.clone());
                true
            };

            let valid = check_field_on(self.schema, federated, type_name, &reg.field, self.diags)
                && check_subscription_root_on(self.schema, type_name, &reg.field, self.diags);
            if first {
                self.coverage
                    .subscribes
                    .insert(type_name.to_owned(), reg.field.clone());
                if valid {
                    self.plan
                        .subscribes
                        .push((type_name.to_owned(), reg.field, reg.make));
                }
            }
        }

        // An event resolver registered inside `wire_schema` requires a
        // subscribe resolver (static or wired).
        for (type_name, field) in wired_sub_events {
            if !self.static_state.subscribes.contains(&type_name, &field) {
                self.diags.push(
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
    }

    fn verify_defaults_and_ignores(
        &mut self,
        defaults: Vec<(Target, String)>,
        ignored_fields: Vec<(String, String)>,
        mut dup_field_reported: CoordSet,
    ) {
        let federated = self.federated();
        for (target, field) in defaults {
            let Some(type_name) = resolve_schema_target(self.schema, &target, &field, self.diags)
            else {
                continue;
            };
            if self.static_state.fields.contains(type_name, &field) {
                if dup_field_reported.insert(type_name.to_owned(), field.clone()) {
                    self.diags.push(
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
            if check_field_on(self.schema, federated, type_name, &field, self.diags)
                && check_field_kind_on(
                    self.schema,
                    type_name,
                    &field,
                    FieldKind::Resolver,
                    self.diags,
                )
            {
                self.static_state
                    .defaults
                    .insert(type_name.to_owned(), field.clone());
                self.coverage.defaults.insert(type_name.to_owned(), field);
            }
        }

        if !ignored_fields.is_empty() {
            let mut seen = CoordSet::default();
            for (type_name, field) in ignored_fields {
                if !seen.insert(type_name.clone(), field.clone()) {
                    continue;
                }
                if check_field_on(self.schema, federated, &type_name, &field, self.diags) {
                    self.coverage.ignored_fields.insert(type_name, field);
                }
            }
        }
    }

    fn verify_type_resolvers(
        &mut self,
        type_resolvers: Vec<(String, InstallTypeResolver)>,
        default_type_resolvers: Vec<InstallTypeResolver>,
    ) {
        for (name, install) in type_resolvers {
            if !self.static_state.type_resolvers.insert(name.clone()) {
                self.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::DuplicateTypeResolver,
                        "more than one type resolver is registered for this type",
                    )
                    .at(name),
                );
                continue;
            }
            if check_abstract_on(self.schema, &name, self.diags) {
                self.plan.type_resolvers.push(install);
            }
        }

        if !default_type_resolvers.is_empty() {
            let total = usize::from(self.static_state.has_default_type_resolver)
                + default_type_resolvers.len();
            if total > 1 {
                self.diags.push(Diagnostic::new(
                    DiagnosticCode::DuplicateTypeResolver,
                    "more than one default type resolver is registered; register at most one",
                ));
            }
            if !self.static_state.has_default_type_resolver {
                self.plan.default_type_resolver = default_type_resolvers.into_iter().next();
            }
        }
    }

    fn verify_entities(
        &mut self,
        entities: Vec<EntityRegistration>,
        multi_entities: Vec<MultiEntityRegistration>,
        default_entities: Vec<EntityMake>,
        ignored_entities: Vec<String>,
    ) {
        let has_wired_entities =
            !entities.is_empty() || !multi_entities.is_empty() || !default_entities.is_empty();
        if has_wired_entities {
            if let Some(metadata) = self.metadata {
                for reg in entities {
                    let valid = verify_one_wired_entity(
                        self.schema,
                        metadata,
                        &reg.type_name,
                        &reg.make,
                        &self.shared.loaders,
                        &mut self.static_state.entities,
                        self.diags,
                    );
                    // Covered even if invalid: its own diagnostic says what is
                    // wrong, and "no entity resolver" would be untrue.
                    self.coverage.entities.insert(reg.type_name.clone());
                    if valid {
                        self.plan
                            .entities
                            .push((reg.type_name, reg.make.make(self.shared)));
                    }
                }
                for group in multi_entities {
                    let mut valid_names = Vec::new();
                    for type_name in group.type_names {
                        let valid = verify_one_wired_entity(
                            self.schema,
                            metadata,
                            &type_name,
                            &group.make,
                            &self.shared.loaders,
                            &mut self.static_state.entities,
                            self.diags,
                        );
                        self.coverage.entities.insert(type_name.clone());
                        if valid {
                            valid_names.push(type_name);
                        }
                    }
                    if !valid_names.is_empty() {
                        let resolver = group.make.make(self.shared);
                        for type_name in valid_names {
                            self.plan.entities.push((type_name, Arc::clone(&resolver)));
                        }
                    }
                }
                if !default_entities.is_empty() {
                    let total = usize::from(self.static_state.has_default_entity_resolver)
                        + default_entities.len();
                    if total > 1 {
                        self.diags.push(Diagnostic::new(
                            DiagnosticCode::DuplicateEntityResolver,
                            "more than one default entity resolver is registered; register at \
                             most one",
                        ));
                    }
                    self.coverage.has_default_entity = true;
                    if !self.static_state.has_default_entity_resolver
                        && let Some(default_make) = default_entities.into_iter().next()
                    {
                        self.plan.default_entity = Some(default_make.make(self.shared));
                    }
                }
            } else {
                let mut names: Vec<&str> = entities.iter().map(|e| e.type_name.as_str()).collect();
                for group in &multi_entities {
                    names.extend(group.type_names.iter().map(String::as_str));
                }
                if !default_entities.is_empty() {
                    names.push("<default>");
                }
                self.diags.push(federation_disabled_diag(
                    "entity resolvers are registered",
                    &names,
                ));
            }
        }

        if !ignored_entities.is_empty() {
            if let Some(metadata) = self.metadata {
                let mut seen = FastHashSet::with_hasher(FnvBuildHasher);
                for type_name in ignored_entities {
                    if !seen.insert(type_name.clone()) {
                        continue;
                    }
                    if check_entity_on(self.schema, metadata, &type_name, false, self.diags) {
                        self.coverage.ignored_entities.insert(type_name);
                    }
                }
            } else {
                let mut seen = FastHashSet::with_hasher(FnvBuildHasher);
                let names: Vec<&str> = ignored_entities
                    .iter()
                    .map(String::as_str)
                    .filter(|n| seen.insert(*n))
                    .collect();
                self.diags.push(federation_disabled_diag(
                    "ignored entities are declared",
                    &names,
                ));
            }
        }
    }
}

fn install_wired_plan(
    built: &mut BuiltSchema,
    shared: &Arc<Shared>,
    plan: WiredInstallPlan,
    mut entity_registry: EntityResolverRegistry,
) {
    if !plan.fields.is_empty()
        || !plan.subscribes.is_empty()
        || !plan.type_resolvers.is_empty()
        || plan.default_type_resolver.is_some()
    {
        let registry = built.resolvers_mut();
        for (type_name, field, make) in plan.fields {
            install_field_resolver(registry, shared, type_name, field, make);
        }
        for (type_name, field, make) in plan.subscribes {
            install_subscribe_resolver(registry, shared, type_name, field, make);
        }
        for install in plan.type_resolvers {
            install(registry);
        }
        if let Some(install) = plan.default_type_resolver {
            install(registry);
        }
    }

    if built.is_federated() {
        for (type_name, resolver) in plan.entities {
            entity_registry.register_impl(type_name, resolver);
        }
        if let Some(default_resolver) = plan.default_entity {
            entity_registry.set_default(default_resolver);
        }
        if !entity_registry.is_empty() {
            built.set_entity_resolvers(entity_registry);
        }
    }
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

fn verify_one_wired_entity(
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
    let valid_entity = check_entity_on(schema, metadata, type_name, true, diags);
    let valid_key = !valid_entity
        || make.key_field().is_none_or(|field| {
            check_entity_key_against_metadata(metadata, type_name, field, diags)
        });
    valid_entity && valid_key
}
