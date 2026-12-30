//! Startup verification of [`ServerBuilder`] registrations against the parsed
//! schema index and federation metadata.

use std::any::TypeId;
use std::collections::hash_map::Entry;
use std::fmt::Write as _;

use artemis_core::{AppliedDirective, DirectiveScope, Schema, is_builtin_scalar};
use artemis_federation::{
    FederationDirective, FederationType, FieldSetSelection, SubgraphMetadata, TransformedSubgraph,
};
use artemis_parser::OperationType;

use crate::diagnostics::{Diagnostic, DiagnosticCode, hint};
use crate::error::RegisteredMapper;
use crate::lifecycle::{Federation, Stage};
use crate::loaders::{LoaderFactory, LoaderKey};
use crate::sdl::{FnvBuildHasher, Kind, PrimaryRoot, ResolvedRoot, SchemaIndex};

use super::wire::{StaticWiringState, WiredCoverage};
use super::{
    EntityMake, FastHashMap, FastHashSet, FieldKind, FilteredRequirements, RequirementContext,
    Requirements, ScalarRegistrationMode, ServerBuilder, Target,
};

/// Per-scalar-name registration state folded across all scalar registrations
/// before checking each distinct scalar name once against the schema.
///
/// A slot exists only once a name has at least one registration
/// ([`ScalarSlot::first`]); every later registration for the same name goes
/// through [`scalar_slot_transition`].
///
/// Precedence: one [`ScalarRegistrationMode::Required`] registration
/// overrides one [`ScalarRegistrationMode::IfDeclared`] registration in
/// either order, and the `Required` registration's coercer is the one
/// installed. Any second registration of the same mode (two `Required`, or
/// two `IfDeclared`, wherever they sit in the sequence) transitions to
/// [`ScalarSlot::Duplicate`] and emits [`DiagnosticCode::DuplicateScalar`]
/// once per name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScalarSlot {
    /// One `IfDeclared` registration at `idx`.
    IfDeclared { idx: usize },
    /// One `Required` registration at `idx` (no `IfDeclared` seen).
    Required { idx: usize },
    /// One `Required` registration at `idx` overriding one `IfDeclared`
    /// registration (in either order).
    RequiredOverridingIfDeclared { idx: usize },
    /// Duplicate same-mode registration seen; keeps the effective mode and
    /// winning registration index so schema validation still runs once.
    Duplicate {
        mode: ScalarRegistrationMode,
        idx: usize,
    },
}

impl ScalarSlot {
    /// The slot for a name's first registration.
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn first(mode: ScalarRegistrationMode, idx: usize) -> Self {
        match mode {
            ScalarRegistrationMode::Required => Self::Required { idx },
            ScalarRegistrationMode::IfDeclared => Self::IfDeclared { idx },
        }
    }

    /// The effective mode and the index of the registration to install.
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn winner(self) -> (ScalarRegistrationMode, usize) {
        match self {
            Self::IfDeclared { idx } => (ScalarRegistrationMode::IfDeclared, idx),
            Self::Required { idx } | Self::RequiredOverridingIfDeclared { idx } => {
                (ScalarRegistrationMode::Required, idx)
            }
            Self::Duplicate { mode, idx } => (mode, idx),
        }
    }
}

/// Pure transition function for [`ScalarSlot`]: fold registration `next_idx`
/// with `mode` into an existing slot.
#[deny(clippy::wildcard_enum_match_arm)]
const fn scalar_slot_transition(
    slot: ScalarSlot,
    mode: ScalarRegistrationMode,
    next_idx: usize,
) -> ScalarSlot {
    match slot {
        ScalarSlot::IfDeclared { idx } => match mode {
            ScalarRegistrationMode::Required => {
                ScalarSlot::RequiredOverridingIfDeclared { idx: next_idx }
            }
            ScalarRegistrationMode::IfDeclared => ScalarSlot::Duplicate {
                mode: ScalarRegistrationMode::IfDeclared,
                idx,
            },
        },
        ScalarSlot::Required { idx } => match mode {
            ScalarRegistrationMode::Required => ScalarSlot::Duplicate {
                mode: ScalarRegistrationMode::Required,
                idx,
            },
            ScalarRegistrationMode::IfDeclared => ScalarSlot::RequiredOverridingIfDeclared { idx },
        },
        ScalarSlot::RequiredOverridingIfDeclared { idx } => match mode {
            ScalarRegistrationMode::Required | ScalarRegistrationMode::IfDeclared => {
                ScalarSlot::Duplicate {
                    mode: ScalarRegistrationMode::Required,
                    idx,
                }
            }
        },
        ScalarSlot::Duplicate {
            mode: existing_mode,
            idx,
        } => match existing_mode {
            ScalarRegistrationMode::Required => match mode {
                ScalarRegistrationMode::Required | ScalarRegistrationMode::IfDeclared => {
                    ScalarSlot::Duplicate {
                        mode: ScalarRegistrationMode::Required,
                        idx,
                    }
                }
            },
            ScalarRegistrationMode::IfDeclared => match mode {
                ScalarRegistrationMode::Required => ScalarSlot::Duplicate {
                    mode: ScalarRegistrationMode::Required,
                    idx: next_idx,
                },
                ScalarRegistrationMode::IfDeclared => ScalarSlot::Duplicate {
                    mode: ScalarRegistrationMode::IfDeclared,
                    idx,
                },
            },
        },
    }
}

/// Outcome of checking one scalar registration against the schema index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScalarCheck {
    /// Declared as a custom scalar (or schema incomplete): keep and install.
    Install,
    /// Absent from schema with [`ScalarRegistrationMode::IfDeclared`]: omit
    /// silently without a diagnostic.
    Skip,
    /// Invalid (built-in scalar, non-scalar type, or absent with `Required`):
    /// diagnostic already emitted.
    Reject,
}

/// A schema element that is required but has no registration yet.
enum Required {
    Field {
        type_name: String,
        field: String,
    },
    SubscribeField {
        type_name: String,
        field: String,
    },
    /// A static `subscription_event` missing its paired subscribe resolver:
    /// satisfied if `wire_schema` registers a subscribe resolver, never
    /// filtered out by [`FilteredRequirements`].
    SubscribeEvent {
        type_name: String,
        field: String,
    },
    Scalar(String),
    Entity(String),
}

impl Required {
    /// The type [`FilteredRequirements::ignore_type`] matches against.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn type_name(&self) -> &str {
        match self {
            Self::Field { type_name, .. }
            | Self::SubscribeField { type_name, .. }
            | Self::SubscribeEvent { type_name, .. } => type_name,
            Self::Scalar(name) | Self::Entity(name) => name,
        }
    }

    /// `true` if `wire_schema` can satisfy this requirement after the schema is built.
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn can_be_wired(&self) -> bool {
        match self {
            Self::Field { .. }
            | Self::SubscribeField { .. }
            | Self::SubscribeEvent { .. }
            | Self::Entity(_) => true,
            Self::Scalar(_) => false,
        }
    }

    /// `true` if `wired` registered a resolver or opt-out satisfying this
    /// requirement.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn is_satisfied_by_wiring(&self, wired: &WiredCoverage) -> bool {
        match self {
            Self::Field { type_name, field } => {
                wired.fields.contains(type_name, field)
                    || wired.defaults.contains(type_name, field)
                    || wired.ignored_fields.contains(type_name, field)
            }
            Self::SubscribeField { type_name, field } => {
                wired.subscribes.contains(type_name, field)
                    || wired.ignored_fields.contains(type_name, field)
            }
            Self::SubscribeEvent { type_name, field } => {
                wired.subscribes.contains(type_name, field)
            }
            Self::Scalar(_) => false,
            Self::Entity(name) => {
                wired.has_default_entity
                    || wired.entities.contains(name)
                    || wired.ignored_entities.contains(name)
            }
        }
    }
}

/// A missing registration Stage 3 found but cannot report yet: whether a
/// `wire_schema` callback satisfies it or a tag/predicate filter ignores it is
/// only known once the [`Schema`] is built (see [`report_held`]).
pub(super) struct HeldDiagnostic {
    element: Required,
    diagnostic: Diagnostic,
}

/// Per-registration validity masks produced by [`ServerBuilder::verify_registrations`].
pub(super) struct VerifiedMasks {
    pub(super) fields: Vec<bool>,
    pub(super) subscribe_resolvers: Vec<bool>,
    pub(super) type_resolvers: Vec<bool>,
    pub(super) keep_default_type_resolver: bool,
    pub(super) scalars: Vec<bool>,
    pub(super) entities: Vec<bool>,
    pub(super) multi_entities: Vec<Vec<bool>>,
    pub(super) keep_default_entity: bool,
    pub(super) wirings: Vec<bool>,
    /// Missing registrations still subject to `wire_schema` coverage and tag/predicate filters.
    pub(super) held: Vec<HeldDiagnostic>,
    /// Snapshot of static registrations for `wire_schema` duplicate detection
    /// and `has_*` queries (`None` when no `wire_schema` callbacks are registered).
    pub(super) static_wiring: Option<StaticWiringState>,
}

impl ServerBuilder {
    /// Stage 3: verify every registration against the parsed schema index
    /// (and entity metadata when federation linked) without moving valid
    /// registrations out yet.
    pub(super) fn verify_registrations(
        &mut self,
        index: &SchemaIndex,
        stage: Stage,
        transformed: Option<&TransformedSubgraph>,
        has_schema_wirers: bool,
        diags: &mut Vec<Diagnostic>,
    ) -> (VerifiedMasks, Vec<RegisteredMapper>) {
        let schema_known = stage.index_complete();
        let mut static_wiring = has_schema_wirers.then(StaticWiringState::default);
        let mut v = Verifier {
            requirements: &self.requirements,
            defer_missing: has_schema_wirers,
            held: Vec::new(),
            index,
            known: schema_known,
            federated: stage.federation() == Federation::On,
            metadata: transformed
                .map(|t| &t.metadata)
                .filter(|_| stage.entities_known()),
            diags,
        };

        let (fields, subscribe_resolvers) = self.verify_fields_and_subscriptions(
            &mut v,
            index,
            schema_known,
            static_wiring.as_mut(),
        );
        let (type_resolvers, keep_default_type_resolver, scalars) =
            self.verify_types_scalars_and_loaders(&mut v, schema_known, static_wiring.as_mut());
        let (entities, multi_entities, keep_default_entity) =
            self.verify_entities(&mut v, stage, static_wiring.as_mut());
        let wirings = self.verify_directives(&mut v);
        self.verify_app_data(&mut v);
        let Verifier { held, diags, .. } = v;
        let mappers = verify_mappers(std::mem::take(&mut self.mappers), diags);

        (
            VerifiedMasks {
                fields,
                subscribe_resolvers,
                type_resolvers,
                keep_default_type_resolver,
                scalars,
                entities,
                multi_entities,
                keep_default_entity,
                wirings,
                held,
                static_wiring,
            },
            mappers,
        )
    }

    fn verify_fields_and_subscriptions(
        &self,
        v: &mut Verifier<'_>,
        index: &SchemaIndex,
        schema_known: bool,
        static_wiring: Option<&mut StaticWiringState>,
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
                    && v.check_root_target(&reg.target, &reg.field)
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
            if v.check_root_target(target, field)
                && v.check_field(type_name, field)
                && v.check_field_kind(type_name, field, FieldKind::Resolver)
            {
                defaulted.insert((type_name, field.as_str()));
            }
        }
        if let Some(state) = static_wiring {
            for &(type_name, field) in seen.keys() {
                state.fields.insert(type_name.to_owned(), field.to_owned());
            }
            for &(type_name, field) in subscribed.keys() {
                state
                    .subscribes
                    .insert(type_name.to_owned(), field.to_owned());
            }
            for &(type_name, field) in &defaulted {
                state
                    .defaults
                    .insert(type_name.to_owned(), field.to_owned());
            }
        }
        if schema_known {
            let has_resolver = |t: &str, f: &str| seen.contains_key(&(t, f));
            let has_subscribe_resolver = |t: &str, f: &str| subscribed.contains_key(&(t, f));
            v.check_required(
                self.requirements.base,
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
                    && v.check_root_target(&reg.target, &reg.field)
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
                    v.missing_subscription_event(
                        type_name,
                        &reg.field,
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
        mut static_wiring: Option<&mut StaticWiringState>,
    ) -> (Vec<bool>, bool, Vec<bool>) {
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
            if let Some(state) = static_wiring.as_mut() {
                state
                    .type_resolvers
                    .extend(seen_type_resolvers.into_iter().map(str::to_owned));
            }
        }
        let keep_default_type_resolver = if self.default_type_resolvers.is_empty() {
            false
        } else {
            if self.default_type_resolvers.len() > 1 {
                v.diags.push(Diagnostic::new(
                    DiagnosticCode::DuplicateTypeResolver,
                    "more than one default type resolver is registered; register at most one",
                ));
            }
            if let Some(state) = static_wiring {
                state.has_default_type_resolver = true;
            }
            true
        };

        let mut keep_scalars = vec![false; self.scalars.len()];
        {
            let mut scalar_slots: FastHashMap<&str, ScalarSlot> =
                FastHashMap::with_capacity_and_hasher(self.scalars.len(), FnvBuildHasher);
            let mut scalar_order: Vec<&str> = Vec::with_capacity(self.scalars.len());
            for (idx, reg) in self.scalars.iter().enumerate() {
                match scalar_slots.entry(reg.name.as_str()) {
                    Entry::Vacant(vacant) => {
                        scalar_order.push(reg.name.as_str());
                        vacant.insert(ScalarSlot::first(reg.mode, idx));
                    }
                    Entry::Occupied(mut occupied) => {
                        let slot = *occupied.get();
                        occupied.insert(scalar_slot_transition(slot, reg.mode, idx));
                    }
                }
            }

            let mut implemented_scalars: FastHashSet<&str> =
                FastHashSet::with_capacity_and_hasher(scalar_order.len(), FnvBuildHasher);
            for name in scalar_order {
                let slot = scalar_slots[name];
                if matches!(slot, ScalarSlot::Duplicate { .. }) {
                    v.diags.push(
                        Diagnostic::new(
                            DiagnosticCode::DuplicateScalar,
                            "more than one implementation is registered for this scalar",
                        )
                        .at(name.to_owned()),
                    );
                }
                let (mode, idx) = slot.winner();
                match v.check_scalar(name, mode) {
                    ScalarCheck::Install => {
                        keep_scalars[idx] = true;
                        implemented_scalars.insert(name);
                    }
                    ScalarCheck::Skip | ScalarCheck::Reject => {}
                }
            }
            if schema_known && self.requirements.base.scalars {
                v.check_scalars_implemented(&implemented_scalars);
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

        (
            keep_type_resolvers,
            keep_default_type_resolver,
            keep_scalars,
        )
    }

    fn verify_one_entity<'a>(
        &'a self,
        type_name: &'a str,
        make: &EntityMake,
        seen_entities: &mut FastHashSet<&'a str>,
        v: &mut Verifier<'_>,
    ) -> bool {
        if !seen_entities.insert(type_name) {
            v.diags.push(
                Diagnostic::new(
                    DiagnosticCode::DuplicateEntityResolver,
                    "more than one entity resolver is registered for this type",
                )
                .at(type_name.to_owned()),
            );
            return false;
        }
        check_entity_loader(type_name, make, &self.loaders, v.diags);
        let valid_entity = v.check_entity(type_name);
        let valid_key = !valid_entity
            || make
                .key_field()
                .is_none_or(|field| v.check_entity_key(type_name, field));
        valid_entity && valid_key
    }

    fn verify_entities(
        &self,
        v: &mut Verifier<'_>,
        stage: Stage,
        static_wiring: Option<&mut StaticWiringState>,
    ) -> (Vec<bool>, Vec<Vec<bool>>, bool) {
        let mut keep_entities = Vec::with_capacity(self.entities.len());
        let mut keep_multi = Vec::with_capacity(self.multi_entities.len());
        let mut keep_default_entity = false;
        let has_any = !self.entities.is_empty()
            || !self.multi_entities.is_empty()
            || !self.default_entities.is_empty();
        // Entity registrations without federation fail whatever the schema
        // contains; with `Federation::Unknown` (an incomplete schema in
        // `Auto` mode) only their schema-independent checks run.
        if stage.federation() == Federation::Off && has_any {
            let mut names: Vec<&str> = self.entities.iter().map(|e| e.type_name.as_str()).collect();
            for group in &self.multi_entities {
                names.extend(group.type_names.iter().map(String::as_str));
            }
            if !self.default_entities.is_empty() {
                names.push("<default>");
            }
            v.diags.push(Diagnostic::new(
                DiagnosticCode::FederationDisabled,
                format!(
                    "entity resolvers are registered ({}) but the schema is not a federation \
                     subgraph (link the federation spec with @link, or use FederationMode::Enabled)",
                    names.join(", ")
                ),
            ));
        } else {
            let mut seen_entities: FastHashSet<&str> = FastHashSet::with_capacity_and_hasher(
                self.entities.len() + self.multi_entities.len(),
                FnvBuildHasher,
            );
            for reg in &self.entities {
                let keep = self.verify_one_entity(&reg.type_name, &reg.make, &mut seen_entities, v);
                keep_entities.push(keep);
            }
            for group in &self.multi_entities {
                let mut group_keep = Vec::with_capacity(group.type_names.len());
                for type_name in &group.type_names {
                    let keep =
                        self.verify_one_entity(type_name, &group.make, &mut seen_entities, v);
                    group_keep.push(keep);
                }
                keep_multi.push(group_keep);
            }
            if !self.default_entities.is_empty() {
                keep_default_entity = true;
                if self.default_entities.len() > 1 {
                    v.diags.push(Diagnostic::new(
                        DiagnosticCode::DuplicateEntityResolver,
                        "more than one default entity resolver is registered; register at most one",
                    ));
                }
            }
            if let Some(state) = static_wiring {
                state
                    .entities
                    .extend(seen_entities.iter().copied().map(str::to_owned));
                state.has_default_entity_resolver = keep_default_entity;
            }
            if self.requirements.base.entity_resolvers && !keep_default_entity {
                v.check_entities_resolved(&seen_entities);
            }
        }
        (keep_entities, keep_multi, keep_default_entity)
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

/// `true` if `type_name.field` is served by the federation support of a
/// subgraph whose query root is `query_root`: `_service` and `_entities` on
/// the query root, and `_Service.sdl`.
pub(super) fn is_federation_field(query_root: Option<&str>, type_name: &str, field: &str) -> bool {
    match field {
        "_service" | "_entities" => query_root == Some(type_name),
        "sdl" => type_name == "_Service",
        _ => false,
    }
}

/// Verify that an entity resolver's referenced dataloader (if any) is
/// registered with matching key/value types.
pub(super) fn check_entity_loader(
    type_name: &str,
    make: &EntityMake,
    loaders: &[LoaderFactory],
    diags: &mut Vec<Diagnostic>,
) {
    if let Some((lookup, needed)) = make.loader() {
        let registered = loaders.iter().find(|f| lookup.matches(&f.key));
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
            diags.push(
                Diagnostic::new(DiagnosticCode::MissingLoader, message).at(type_name.to_owned()),
            );
        }
    }
}

/// Registration checks against the SDL index and federation metadata.
struct Verifier<'a> {
    index: &'a SchemaIndex,
    known: bool,
    federated: bool,
    metadata: Option<&'a SubgraphMetadata>,
    requirements: &'a FilteredRequirements,
    defer_missing: bool,
    held: Vec<HeldDiagnostic>,
    diags: &'a mut Vec<Diagnostic>,
}

impl<'a> Verifier<'a> {
    /// Report that `element` lacks its required registration, unless an
    /// ignored type covers it. With tag/predicate filters or `wire_schema`
    /// callbacks, the diagnostic is held until [`report_held`] runs after
    /// schema construction and `wire_schema` wiring.
    fn missing(&mut self, element: Required, diagnostic: Diagnostic) {
        if self.requirements.ignores_type(element.type_name()) {
            return;
        }
        if self.requirements.needs_schema() || (self.defer_missing && element.can_be_wired()) {
            self.held.push(HeldDiagnostic {
                element,
                diagnostic,
            });
        } else {
            self.diags.push(diagnostic);
        }
    }

    /// Report a static `subscription_event` missing its subscribe resolver.
    /// Held when `wire_schema` callbacks exist (which may still register the
    /// subscribe resolver); never filtered out by [`FilteredRequirements`].
    fn missing_subscription_event(&mut self, type_name: &str, field: &str, diagnostic: Diagnostic) {
        if self.defer_missing {
            self.held.push(HeldDiagnostic {
                element: Required::SubscribeEvent {
                    type_name: type_name.to_owned(),
                    field: field.to_owned(),
                },
                diagnostic,
            });
        } else {
            self.diags.push(diagnostic);
        }
    }

    /// The type name `target` registers on, reporting a root operation the
    /// schema does not bind. A declared root that is missing or not an object
    /// type still names its fields, so duplicate registrations on it are found;
    /// [`check_root_target`](Self::check_root_target) rejects it.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn resolve_target<'t>(&mut self, target: &'t Target, field: &str) -> Option<&'t str>
    where
        'a: 't,
    {
        match target {
            Target::Type(t) => Some(t),
            Target::Root(op) => match self.index.resolve_root(*op) {
                ResolvedRoot::Valid(name)
                | ResolvedRoot::Missing(name)
                | ResolvedRoot::NotObject { name, kind: _ } => Some(name),
                ResolvedRoot::Duplicate {
                    first,
                    duplicate: _,
                } => match first {
                    PrimaryRoot::Valid(name)
                    | PrimaryRoot::Missing(name)
                    | PrimaryRoot::NotObject { name, kind: _ } => Some(name),
                },
                ResolvedRoot::Unset => {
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
            },
        }
    }

    /// `true` unless `target` is a root operation without a valid root type.
    /// Such a registration is never kept, even while the schema is incomplete:
    /// there is no root type to install it on.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn check_root_target(&mut self, target: &Target, field: &str) -> bool {
        let op = match target {
            Target::Type(_) => return true,
            Target::Root(op) => *op,
        };
        let primary = match self.index.resolve_root(op) {
            ResolvedRoot::Valid(_) => return true,
            // Reported by `resolve_target`.
            ResolvedRoot::Unset => return false,
            ResolvedRoot::Missing(name) => PrimaryRoot::Missing(name),
            ResolvedRoot::NotObject { name, kind } => PrimaryRoot::NotObject { name, kind },
            ResolvedRoot::Duplicate {
                first,
                duplicate: _,
            } => first,
        };
        let diagnostic = match primary {
            PrimaryRoot::Valid(_) => return true,
            PrimaryRoot::Missing(name) => Diagnostic::new(
                DiagnosticCode::UnknownType,
                format!(
                    "the schema's {} root type \"{name}\" is not defined.{}",
                    op.as_str(),
                    hint(name, self.index.object_type_names()),
                ),
            )
            .at(format!("{name}.{field}")),
            PrimaryRoot::NotObject { name, kind } => Diagnostic::new(
                DiagnosticCode::NotAnObjectType,
                format!(
                    "\"{name}\" is {}; {} root type must be an object type",
                    kind.describe(),
                    op.as_str(),
                ),
            )
            .at(format!("{name}.{field}")),
        };
        if self.known {
            self.diags.push(diagnostic);
        }
        false
    }

    /// `true` if `type_name.field` is an object field resolvers may target.
    fn check_field(&mut self, type_name: &str, field: &str) -> bool {
        if !self.known {
            return true;
        }
        let coordinate = || format!("{type_name}.{field}");
        let query_root = self.index.root(OperationType::Query);
        if self.federated && is_federation_field(query_root, type_name, field) {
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
    #[deny(clippy::wildcard_enum_match_arm)]
    fn check_subscription_root(&mut self, type_name: &str, field: &str) -> bool {
        if !self.known {
            return true;
        }
        let primary = match self.index.resolve_root(OperationType::Subscription) {
            ResolvedRoot::Unset => {
                self.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::NotASubscriptionField,
                        "subscribe resolvers are registered on root subscription fields, and the \
                         schema has no subscription root type (register a field resolver instead)",
                    )
                    .at(format!("{type_name}.{field}")),
                );
                return false;
            }
            ResolvedRoot::Valid(root) => PrimaryRoot::Valid(root),
            ResolvedRoot::Missing(root) => PrimaryRoot::Missing(root),
            ResolvedRoot::NotObject { name, kind } => PrimaryRoot::NotObject { name, kind },
            ResolvedRoot::Duplicate {
                first,
                duplicate: _,
            } => first,
        };
        let message = match primary {
            PrimaryRoot::Valid(root) if root == type_name => return true,
            PrimaryRoot::Valid(root) => format!(
                "subscribe resolvers are registered on root subscription fields (type \
                 \"{root}\"); this field is not one (register a field resolver instead)"
            ),
            PrimaryRoot::Missing(root) => format!(
                "subscribe resolvers are registered on root subscription fields, and the schema's \
                 subscription root type \"{root}\" is not defined (register a field resolver \
                 instead)"
            ),
            PrimaryRoot::NotObject { name, kind } => format!(
                "subscribe resolvers are registered on root subscription fields, and the schema's \
                 subscription root type \"{name}\" is {} rather than an object type (register a \
                 field resolver instead)",
                kind.describe()
            ),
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
        let query_root = self.index.root(OperationType::Query);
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
                        self.missing(
                            Required::SubscribeField {
                                type_name: type_name.to_owned(),
                                field: fname.to_owned(),
                            },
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
            let is_query_root = query_root == Some(type_name);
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
                if (self.federated && is_query_root && matches!(fname, "_service" | "_entities"))
                    || has_resolver(type_name, fname)
                    || defaulted.contains(&(type_name, fname))
                    || self.is_external(f)
                {
                    continue;
                }
                self.missing(
                    Required::Field {
                        type_name: type_name.to_owned(),
                        field: fname.to_owned(),
                    },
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

    #[deny(clippy::wildcard_enum_match_arm)]
    fn check_scalar(&mut self, name: &str, mode: ScalarRegistrationMode) -> ScalarCheck {
        if !self.known {
            return ScalarCheck::Install;
        }
        if is_builtin_scalar(name) {
            self.diags.push(
                Diagnostic::new(
                    DiagnosticCode::NotACustomScalar,
                    format!("\"{name}\" is a built-in scalar and cannot be replaced"),
                )
                .at(name),
            );
            return ScalarCheck::Reject;
        }
        match self.index.get(name) {
            Some(t) if t.kind == Kind::Scalar => ScalarCheck::Install,
            Some(t) => {
                self.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::NotACustomScalar,
                        format!("\"{name}\" is {}, not a scalar", t.kind.describe()),
                    )
                    .at(name),
                );
                ScalarCheck::Reject
            }
            None => match mode {
                ScalarRegistrationMode::IfDeclared => ScalarCheck::Skip,
                ScalarRegistrationMode::Required => {
                    let message = format!(
                        "the schema declares no scalar \"{name}\".{}",
                        hint(
                            name,
                            self.index
                                .types()
                                .filter(|(_, t)| t.kind == Kind::Scalar)
                                .map(|(n, _)| n)
                        )
                    );
                    self.diags
                        .push(Diagnostic::new(DiagnosticCode::NotACustomScalar, message).at(name));
                    ScalarCheck::Reject
                }
            },
        }
    }

    fn check_scalars_implemented(&mut self, implemented: &FastHashSet<&str>) {
        for (name, t) in self.index.types() {
            let federation_scalar = self.federated
                && (name.starts_with('_')
                    || name.starts_with("link__")
                    || name.starts_with("federation__")
                    || name == "FieldSet"
                    || self.metadata.is_some_and(|m| {
                        let link_prefix = m.spec.link_directive_name();
                        name.strip_prefix(link_prefix)
                            .is_some_and(|rest| rest == "__Import")
                            || FederationType::ALL
                                .into_iter()
                                .any(|ft| m.spec.type_name(ft) == Some(name))
                    }));
            if t.kind == Kind::Scalar
                && !is_builtin_scalar(name)
                && !federation_scalar
                && !implemented.contains(name)
            {
                self.missing(
                    Required::Scalar(name.to_owned()),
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
        let Some(metadata) = self.metadata else {
            return true;
        };
        check_entity_key_against_metadata(metadata, type_name, key_field, self.diags)
    }

    fn check_entities_resolved(&mut self, registered: &FastHashSet<&str>) {
        let Some(metadata) = self.metadata else {
            return;
        };
        for e in metadata.entities.values() {
            if e.is_resolvable() && !registered.contains(e.name.as_str()) {
                self.missing(
                    Required::Entity(e.name.clone()),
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

fn is_tag_match(
    dir: &AppliedDirective,
    tags: &[String],
    metadata: Option<&SubgraphMetadata>,
) -> bool {
    let is_tag = dir.name == "tag"
        || metadata.is_some_and(|m| {
            m.spec.directive_for_local_name(&dir.name) == Some(FederationDirective::Tag)
        });
    is_tag
        && dir
            .arg_str("name")
            .is_some_and(|name| tags.iter().any(|t| t == name))
}

fn has_any_tag(
    directives: &[AppliedDirective],
    tags: &[String],
    metadata: Option<&SubgraphMetadata>,
) -> bool {
    if tags.is_empty() {
        return false;
    }
    directives
        .iter()
        .any(|dir| is_tag_match(dir, tags, metadata))
}

fn has_type_wide_tag(
    schema: &Schema,
    type_name: &str,
    tags: &[String],
    metadata: Option<&SubgraphMetadata>,
) -> bool {
    if tags.is_empty() {
        return false;
    }
    schema
        .type_wide_directives(type_name)
        .any(|dir| is_tag_match(dir, tags, metadata))
}

/// Return `true` if entity `type_name` is ignored by `tags`: either its
/// type-wide directives (base definition or fieldless extension) carry a
/// matching `@tag`, or every resolvable `@key` on `type_name` was declared in a
/// definition/extension block carrying a matching `@tag`.
#[deny(clippy::wildcard_enum_match_arm)]
fn is_entity_tagged(
    schema: &Schema,
    type_name: &str,
    tags: &[String],
    metadata: Option<&SubgraphMetadata>,
) -> bool {
    if tags.is_empty() {
        return false;
    }
    let key_name = metadata
        .and_then(|m| m.spec.directive_name(FederationDirective::Key))
        .unwrap_or("key");
    let mut has_resolvable_key = false;
    let mut all_resolvable_keys_tagged = true;
    for (scope, dirs) in schema.type_directive_blocks(type_name) {
        let block_tagged = has_any_tag(dirs, tags, metadata);
        match scope {
            DirectiveScope::Base | DirectiveScope::TypeExtension => {
                if block_tagged {
                    return true;
                }
            }
            DirectiveScope::FieldExtension => {}
        }
        let block_has_resolvable_key = dirs
            .iter()
            .any(|d| d.name == key_name && d.arg_bool("resolvable") != Some(false));
        if block_has_resolvable_key {
            has_resolvable_key = true;
            if !block_tagged {
                all_resolvable_keys_tagged = false;
            }
        }
    }
    has_resolvable_key && all_resolvable_keys_tagged
}

/// Report the diagnostics Stage 3 held, except those satisfied by
/// `wire_schema` callbacks or ignored by a tag/predicate filter. Runs against
/// the built [`Schema`], so filters see merged extensions and directive
/// arguments.
pub(super) fn report_held(
    held: Vec<HeldDiagnostic>,
    req: &FilteredRequirements,
    schema: &Schema,
    metadata: Option<&SubgraphMetadata>,
    wired: Option<&WiredCoverage>,
    diags: &mut Vec<Diagnostic>,
) {
    let ctx = RequirementContext::new(schema, metadata);
    diags.extend(
        held.into_iter()
            .filter(|h| {
                !wired.is_some_and(|w| h.element.is_satisfied_by_wiring(w))
                    && !is_filtered_out(&h.element, req, &ctx)
            })
            .map(|h| h.diagnostic),
    );
}

#[deny(clippy::wildcard_enum_match_arm)]
fn is_filtered_out(
    element: &Required,
    req: &FilteredRequirements,
    ctx: &RequirementContext<'_>,
) -> bool {
    let schema = ctx.schema();
    let metadata = ctx.federation_metadata();
    let tagged =
        |directives: &[AppliedDirective]| has_any_tag(directives, &req.ignored_tags, metadata);
    match element {
        Required::Field { type_name, field } | Required::SubscribeField { type_name, field } => {
            schema.object_type(type_name).is_some_and(|obj| {
                has_type_wide_tag(schema, type_name, &req.ignored_tags, metadata)
                    || obj.fields.get(field).is_some_and(|f| {
                        tagged(&f.directives)
                            || tagged(schema.field_extension_directives(type_name, field))
                            || req.ignores_field(ctx, obj, f)
                    })
            })
        }
        Required::SubscribeEvent { .. } => false,
        Required::Scalar(name) => schema
            .type_def(name)
            .is_some_and(|t| tagged(t.directives())),
        Required::Entity(name) => schema.type_def(name).is_some_and(|t| {
            is_entity_tagged(schema, name, &req.ignored_tags, metadata)
                || t.as_object()
                    .is_some_and(|obj| req.ignores_entity(ctx, obj))
        }),
    }
}

/// Check that `key_field` appears as a top-level field of at least one
/// resolvable `@key` on `type_name` in `metadata`.
pub(super) fn check_entity_key_against_metadata(
    metadata: &SubgraphMetadata,
    type_name: &str,
    key_field: &str,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let Some(entity) = metadata.entity(type_name) else {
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
    diags.push(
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

#[cfg(test)]
mod tests {
    use super::{ScalarRegistrationMode, ScalarSlot, scalar_slot_transition};

    #[test]
    fn scalar_slot_precedence_and_hostile_sequences() {
        use ScalarRegistrationMode as M;

        let fold = |modes: &[M]| {
            let (&first, rest) = modes.split_first().expect("at least one registration");
            rest.iter()
                .enumerate()
                .fold(ScalarSlot::first(first, 0), |slot, (i, &m)| {
                    scalar_slot_transition(slot, m, i + 1)
                })
        };

        // Single registrations.
        assert_eq!(fold(&[M::IfDeclared]), ScalarSlot::IfDeclared { idx: 0 });
        assert_eq!(fold(&[M::Required]), ScalarSlot::Required { idx: 0 });

        // Required overrides IfDeclared in either order without duplicate.
        assert_eq!(
            fold(&[M::IfDeclared, M::Required]),
            ScalarSlot::RequiredOverridingIfDeclared { idx: 1 }
        );
        assert_eq!(
            fold(&[M::Required, M::IfDeclared]),
            ScalarSlot::RequiredOverridingIfDeclared { idx: 0 }
        );

        // Duplicate same-mode transitions to Duplicate.
        assert_eq!(
            fold(&[M::Required, M::Required]),
            ScalarSlot::Duplicate {
                mode: M::Required,
                idx: 0,
            }
        );
        assert_eq!(
            fold(&[M::IfDeclared, M::IfDeclared]),
            ScalarSlot::Duplicate {
                mode: M::IfDeclared,
                idx: 0,
            }
        );

        // Hostile 3+ sequences: second of either mode after override, or
        // Required arriving after duplicate IfDeclared.
        assert_eq!(
            fold(&[M::IfDeclared, M::Required, M::Required]),
            ScalarSlot::Duplicate {
                mode: M::Required,
                idx: 1,
            }
        );
        assert_eq!(
            fold(&[M::Required, M::IfDeclared, M::IfDeclared]),
            ScalarSlot::Duplicate {
                mode: M::Required,
                idx: 0,
            }
        );
        assert_eq!(
            fold(&[M::IfDeclared, M::IfDeclared, M::Required]),
            ScalarSlot::Duplicate {
                mode: M::Required,
                idx: 2,
            }
        );
        assert_eq!(
            fold(&[M::Required, M::Required, M::IfDeclared]),
            ScalarSlot::Duplicate {
                mode: M::Required,
                idx: 0,
            }
        );
        // The second IfDeclared is a duplicate even when a Required sits
        // between the two; a second Required after an override likewise.
        assert_eq!(
            fold(&[M::IfDeclared, M::Required, M::IfDeclared]),
            ScalarSlot::Duplicate {
                mode: M::Required,
                idx: 1,
            }
        );
        assert_eq!(
            fold(&[M::Required, M::IfDeclared, M::Required]),
            ScalarSlot::Duplicate {
                mode: M::Required,
                idx: 0,
            }
        );
        // Long duplicate runs stay Duplicate and keep the first Required.
        assert_eq!(
            fold(&[
                M::IfDeclared,
                M::IfDeclared,
                M::IfDeclared,
                M::Required,
                M::IfDeclared,
                M::Required,
            ]),
            ScalarSlot::Duplicate {
                mode: M::Required,
                idx: 3,
            }
        );

        // The winner is always the Required registration when one exists.
        assert_eq!(
            fold(&[M::IfDeclared, M::Required]).winner(),
            (M::Required, 1)
        );
        assert_eq!(
            fold(&[M::Required, M::IfDeclared]).winner(),
            (M::Required, 0)
        );
        assert_eq!(fold(&[M::IfDeclared]).winner(), (M::IfDeclared, 0));
    }
}
