//! Startup verification of [`ServerBuilder`] registrations against the parsed
//! schema index and federation metadata.

use std::any::TypeId;
use std::collections::hash_map::Entry;
use std::fmt::Write as _;

use artemis_core::{AppliedDirective, Schema, is_builtin_scalar};
use artemis_federation::{
    FederationDirective, FieldSetSelection, SubgraphMetadata, TransformedSubgraph,
};
use artemis_parser::OperationType;

use crate::diagnostics::{Diagnostic, DiagnosticCode, hint};
use crate::error::RegisteredMapper;
use crate::lifecycle::{Federation, Stage};
use crate::loaders::{LoaderFactory, LoaderKey};
use crate::sdl::{FnvBuildHasher, Kind, SchemaIndex};

use super::{
    EntityMake, FastHashMap, FastHashSet, FieldKind, FilteredRequirements, Requirements,
    ScalarRegistrationMode, ServerBuilder, Target,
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

/// Registered item sets captured during Stage 3 only when
/// [`FilteredRequirements::has_filters`] is `true`, so Stage 4 can enforce
/// tag, type, and predicate filters against the built [`Schema`].
pub(super) struct RegisteredForFilter {
    resolved_fields: FastHashSet<(String, String)>,
    subscribed_fields: FastHashSet<(String, String)>,
    defaulted_fields: FastHashSet<(String, String)>,
    implemented_scalars: FastHashSet<String>,
    resolved_entities: FastHashSet<String>,
    has_default_entity: bool,
}

impl RegisteredForFilter {
    fn new() -> Self {
        Self {
            resolved_fields: FastHashSet::with_hasher(FnvBuildHasher),
            subscribed_fields: FastHashSet::with_hasher(FnvBuildHasher),
            defaulted_fields: FastHashSet::with_hasher(FnvBuildHasher),
            implemented_scalars: FastHashSet::with_hasher(FnvBuildHasher),
            resolved_entities: FastHashSet::with_hasher(FnvBuildHasher),
            has_default_entity: false,
        }
    }
}

/// Per-registration validity masks produced by [`ServerBuilder::verify_registrations`].
pub(super) struct VerifiedMasks {
    pub(super) fields: Vec<bool>,
    pub(super) subscribe_resolvers: Vec<bool>,
    pub(super) type_resolvers: Vec<bool>,
    pub(super) scalars: Vec<bool>,
    pub(super) entities: Vec<bool>,
    pub(super) multi_entities: Vec<Vec<bool>>,
    pub(super) keep_default_entity: bool,
    pub(super) wirings: Vec<bool>,
    pub(super) filtered: Option<RegisteredForFilter>,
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
        diags: &mut Vec<Diagnostic>,
    ) -> (VerifiedMasks, Vec<RegisteredMapper>) {
        let schema_known = stage.index_complete();
        let mut filtered = self
            .requirements
            .has_filters()
            .then(RegisteredForFilter::new);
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
            self.verify_fields_and_subscriptions(&mut v, index, schema_known, filtered.as_mut());
        let (type_resolvers, scalars) =
            self.verify_types_scalars_and_loaders(&mut v, schema_known, filtered.as_mut());
        let (entities, multi_entities, keep_default_entity) =
            self.verify_entities(&mut v, stage, filtered.as_mut());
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
                multi_entities,
                keep_default_entity,
                wirings,
                filtered,
            },
            mappers,
        )
    }

    fn verify_fields_and_subscriptions(
        &self,
        v: &mut Verifier<'_>,
        index: &SchemaIndex,
        schema_known: bool,
        filtered: Option<&mut RegisteredForFilter>,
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
        if let Some(reg) = filtered {
            for &(t, f) in seen.keys() {
                reg.resolved_fields.insert((t.to_owned(), f.to_owned()));
            }
            for &(t, f) in subscribed.keys() {
                reg.subscribed_fields.insert((t.to_owned(), f.to_owned()));
            }
            for &(t, f) in &defaulted {
                reg.defaulted_fields.insert((t.to_owned(), f.to_owned()));
            }
        } else if schema_known {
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
        filtered: Option<&mut RegisteredForFilter>,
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
            if let Some(reg) = filtered {
                for name in implemented_scalars {
                    reg.implemented_scalars.insert(name.to_owned());
                }
            } else if schema_known && self.requirements.base.scalars {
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

        (keep_type_resolvers, keep_scalars)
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
        if let Some((lookup, needed)) = make.loader() {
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
                        .at(type_name.to_owned()),
                );
            }
        }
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
        filtered: Option<&mut RegisteredForFilter>,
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
            let has_default = !self.default_entities.is_empty();
            if let Some(reg) = filtered {
                reg.has_default_entity = has_default;
                for name in seen_entities {
                    reg.resolved_entities.insert(name.to_owned());
                }
            } else if self.requirements.base.entity_resolvers && !has_default {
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

fn has_any_tag(
    directives: &[AppliedDirective],
    tags: &[String],
    metadata: Option<&SubgraphMetadata>,
) -> bool {
    if tags.is_empty() {
        return false;
    }
    directives.iter().any(|dir| {
        let is_tag = dir.name == "tag"
            || metadata.is_some_and(|m| {
                m.spec.directive_for_local_name(&dir.name) == Some(FederationDirective::Tag)
            });
        is_tag
            && dir
                .arg_str("name")
                .is_some_and(|name| tags.iter().any(|t| t == name))
    })
}

fn is_external_directive(
    directives: &[AppliedDirective],
    metadata: Option<&SubgraphMetadata>,
) -> bool {
    let Some(m) = metadata else {
        return false;
    };
    directives
        .iter()
        .any(|d| m.spec.directive_for_local_name(&d.name) == Some(FederationDirective::External))
}

fn is_federation_scalar_name(name: &str) -> bool {
    name.starts_with('_')
        || name.starts_with("link__")
        || name.starts_with("federation__")
        || name == "FieldSet"
}

/// Enforce [`FilteredRequirements`] against the built [`Schema`] so tag,
/// type, and closure predicates see merged extensions and directive arguments.
pub(super) fn verify_filtered_requirements(
    req: &FilteredRequirements,
    schema: &Schema,
    metadata: Option<&SubgraphMetadata>,
    registered: &RegisteredForFilter,
    diags: &mut Vec<Diagnostic>,
) {
    if req.base.root_fields || req.base.fields_with_arguments {
        verify_filtered_fields(req, schema, metadata, registered, diags);
    }
    if req.base.scalars {
        verify_filtered_scalars(req, schema, metadata, registered, diags);
    }
    if req.base.entity_resolvers && !registered.has_default_entity {
        verify_filtered_entities(req, schema, metadata, registered, diags);
    }
}

fn verify_filtered_fields(
    req: &FilteredRequirements,
    schema: &Schema,
    metadata: Option<&SubgraphMetadata>,
    registered: &RegisteredForFilter,
    diags: &mut Vec<Diagnostic>,
) {
    let base = req.base;
    let subscription_root = schema.subscription_type_name();
    let query_root = schema.query_type_name();
    let mutation_root = schema.mutation_type_name();
    let federated = metadata.is_some();

    for obj in schema.object_types() {
        if req.ignores_type(&obj.name) || has_any_tag(&obj.directives, &req.ignored_tags, metadata)
        {
            continue;
        }
        let obj_external = is_external_directive(&obj.directives, metadata);
        if subscription_root == Some(obj.name.as_str()) {
            if !base.root_fields {
                continue;
            }
            for field in obj.fields.values() {
                if has_any_tag(&field.directives, &req.ignored_tags, metadata)
                    || req.ignores_field(obj, field)
                {
                    continue;
                }
                let key = (obj.name.clone(), field.name.clone());
                if !registered.subscribed_fields.contains(&key) {
                    diags.push(
                        Diagnostic::new(
                            DiagnosticCode::MissingSubscribeResolver,
                            "no subscribe resolver is registered: a subscription field's \
                             events come from a source stream (register one with \
                             ServerBuilder::subscription)",
                        )
                        .at(format!("{}.{}", obj.name, field.name)),
                    );
                }
            }
            continue;
        }

        let is_root = obj.name == query_root || mutation_root == Some(obj.name.as_str());
        for field in obj.fields.values() {
            if federated
                && is_root
                && obj.name == query_root
                && matches!(field.name.as_str(), "_service" | "_entities")
            {
                continue;
            }
            let reason = if is_root && base.root_fields {
                "root fields have no parent object for the default property resolver to read"
            } else if !field.arguments.is_empty() && base.fields_with_arguments {
                "the field declares arguments, which the default property resolver ignores"
            } else {
                continue;
            };
            if has_any_tag(&field.directives, &req.ignored_tags, metadata)
                || req.ignores_field(obj, field)
                || obj_external
                || is_external_directive(&field.directives, metadata)
            {
                continue;
            }
            let key = (obj.name.clone(), field.name.clone());
            if registered.resolved_fields.contains(&key)
                || registered.defaulted_fields.contains(&key)
            {
                continue;
            }
            diags.push(
                Diagnostic::new(
                    DiagnosticCode::MissingResolver,
                    format!(
                        "no resolver is registered: {reason} (register one, or declare the \
                         field with ServerBuilder::property_field)"
                    ),
                )
                .at(format!("{}.{}", obj.name, field.name)),
            );
        }
    }
}

fn verify_filtered_scalars(
    req: &FilteredRequirements,
    schema: &Schema,
    metadata: Option<&SubgraphMetadata>,
    registered: &RegisteredForFilter,
    diags: &mut Vec<Diagnostic>,
) {
    let federated = metadata.is_some();
    for scalar in schema.scalar_types() {
        if is_builtin_scalar(&scalar.name)
            || (federated && is_federation_scalar_name(&scalar.name))
            || req.ignores_type(&scalar.name)
            || has_any_tag(&scalar.directives, &req.ignored_tags, metadata)
            || registered.implemented_scalars.contains(&scalar.name)
        {
            continue;
        }
        diags.push(
            Diagnostic::new(
                DiagnosticCode::MissingScalar,
                "no implementation is registered for this custom scalar (register one \
                 with ServerBuilder::scalar)",
            )
            .at(scalar.name.clone()),
        );
    }
}

fn verify_filtered_entities(
    req: &FilteredRequirements,
    schema: &Schema,
    metadata: Option<&SubgraphMetadata>,
    registered: &RegisteredForFilter,
    diags: &mut Vec<Diagnostic>,
) {
    let Some(meta) = metadata else {
        return;
    };
    for entity in meta.entities.values() {
        if !entity.is_resolvable()
            || registered.resolved_entities.contains(&entity.name)
            || req.ignores_type(&entity.name)
        {
            continue;
        }
        if let Some(td) = schema.type_def(&entity.name) {
            if has_any_tag(td.directives(), &req.ignored_tags, metadata) {
                continue;
            }
            if let Some(obj) = td.as_object()
                && req.ignores_entity(obj)
            {
                continue;
            }
        }
        diags.push(
            Diagnostic::new(
                DiagnosticCode::MissingEntityResolver,
                "this entity type has a resolvable @key but no entity resolver (register \
                 one with ServerBuilder::entity / entity_batch / entity_loader, or \
                 entity_from_representation if its fields come from the representation)",
            )
            .at(entity.name.clone()),
        );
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
