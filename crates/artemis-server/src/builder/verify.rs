//! Startup verification of [`ServerBuilder`] registrations against the parsed
//! schema index and federation metadata, plus shared [`SchemaView`] checks
//! reused by [`super::wire`] against the built [`Schema`].

use std::any::TypeId;
use std::collections::hash_map::Entry;
use std::fmt::Write as _;
use std::sync::Arc;

use artemis_core::{
    AppliedDirective, DirectiveScope, Schema, TypeDef, is_builtin_scalar, is_introspection_type,
};
use artemis_federation::{
    FederationDirective, FederationType, FieldSetSelection, SubgraphMetadata, TransformedSubgraph,
};
use artemis_parser::OperationType;

use crate::diagnostics::{Diagnostic, DiagnosticCode, hint};
use crate::directive::DirectiveWiring;
use crate::error::RegisteredMapper;
use crate::lifecycle::{Federation, Stage};
use crate::loaders::{LoaderFactory, LoaderKey};
use crate::sdl::{FnvBuildHasher, Kind, PrimaryRoot, ResolvedRoot, SchemaIndex};

use super::wire::{CoordSet, StaticWiringState, WiredCoverage};
use super::{
    EntityMake, FastHashMap, FastHashSet, FieldKind, FilteredRequirements, InstallScalar,
    InstallTypeResolver, Make, MultiEntityRegistration, RequirementContext, Requirements,
    ScalarRegistration, ScalarRegistrationMode, ServerBuilder, SubscribeResolverMake, Target,
};

// ------------------------------------------------------------------
// Unified schema view shared by `SchemaIndex` (Stage 3) and `Schema` (Stage 4a)
// ------------------------------------------------------------------

/// Read-only view of types, fields, interfaces, and root operations shared
/// between [`SchemaIndex`] (static Stage 3 verification) and [`Schema`]
/// (`wire_schema` Stage 4a verification) so verification rules and diagnostic
/// wording live in one place.
pub(super) trait SchemaView {
    fn type_kind(&self, name: &str) -> Option<Kind>;
    fn has_field(&self, type_name: &str, field: &str) -> bool;
    fn field_is_list(&self, type_name: &str, field: &str) -> bool;
    fn field_names(&self, type_name: &str) -> Vec<&str>;
    fn type_names_list(&self) -> Vec<&str>;
    fn implementers_list(&self, interface: &str) -> Vec<&str>;
    fn resolve_root_op(&self, op: OperationType) -> ResolvedRoot<'_>;

    #[deny(clippy::wildcard_enum_match_arm)]
    fn root_name(&self, op: OperationType) -> Option<&str> {
        match self.resolve_root_op(op) {
            ResolvedRoot::Valid(name) => Some(name),
            ResolvedRoot::Duplicate {
                first,
                duplicate: _,
            } => match first {
                PrimaryRoot::Valid(name) => Some(name),
                PrimaryRoot::Missing(_) | PrimaryRoot::NotObject { .. } => None,
            },
            ResolvedRoot::Unset | ResolvedRoot::Missing(_) | ResolvedRoot::NotObject { .. } => None,
        }
    }
}

impl SchemaView for SchemaIndex {
    fn type_kind(&self, name: &str) -> Option<Kind> {
        self.get(name).map(|t| t.kind)
    }

    fn has_field(&self, type_name: &str, field: &str) -> bool {
        self.get(type_name)
            .and_then(|t| self.field(t, field))
            .is_some()
    }

    fn field_is_list(&self, type_name: &str, field: &str) -> bool {
        self.get(type_name)
            .and_then(|t| self.field(t, field))
            .is_some_and(|f| f.is_list)
    }

    fn field_names(&self, type_name: &str) -> Vec<&str> {
        self.get(type_name)
            .map(|t| self.type_fields(t).map(|f| self.field_name(f)).collect())
            .unwrap_or_default()
    }

    fn type_names_list(&self) -> Vec<&str> {
        self.type_names().collect()
    }

    fn implementers_list(&self, interface: &str) -> Vec<&str> {
        self.implementers(interface).collect()
    }

    fn resolve_root_op(&self, op: OperationType) -> ResolvedRoot<'_> {
        self.resolve_root(op)
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
const fn type_def_kind(td: &TypeDef) -> Kind {
    match td {
        TypeDef::Object(_) => Kind::Object,
        TypeDef::Interface(_) => Kind::Interface,
        TypeDef::Union(_) => Kind::Union,
        TypeDef::Scalar(_) => Kind::Scalar,
        TypeDef::Enum(_) => Kind::Enum,
        TypeDef::InputObject(_) => Kind::InputObject,
    }
}

impl SchemaView for Schema {
    fn type_kind(&self, name: &str) -> Option<Kind> {
        (!is_introspection_type(name))
            .then(|| self.type_def(name))
            .flatten()
            .map(type_def_kind)
    }

    fn has_field(&self, type_name: &str, field: &str) -> bool {
        self.object_type(type_name)
            .is_some_and(|obj| obj.fields.contains_key(field))
    }

    fn field_is_list(&self, type_name: &str, field: &str) -> bool {
        self.object_type(type_name)
            .and_then(|obj| obj.fields.get(field))
            .is_some_and(|f| f.ty.is_list())
    }

    fn field_names(&self, type_name: &str) -> Vec<&str> {
        self.object_type(type_name)
            .map(|obj| obj.fields.keys().map(String::as_str).collect())
            .unwrap_or_default()
    }

    fn type_names_list(&self) -> Vec<&str> {
        self.types()
            .keys()
            .map(String::as_str)
            .filter(|n| !is_introspection_type(n))
            .collect()
    }

    fn implementers_list(&self, interface: &str) -> Vec<&str> {
        self.possible_types(interface)
            .iter()
            .map(String::as_str)
            .collect()
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn resolve_root_op(&self, op: OperationType) -> ResolvedRoot<'_> {
        match op {
            OperationType::Query => ResolvedRoot::Valid(self.query_type_name()),
            OperationType::Mutation => self
                .mutation_type_name()
                .map_or(ResolvedRoot::Unset, ResolvedRoot::Valid),
            OperationType::Subscription => self
                .subscription_type_name()
                .map_or(ResolvedRoot::Unset, ResolvedRoot::Valid),
        }
    }
}

/// Shared check: `true` if `type_name.field` is a valid object field resolvers
/// may target on `view`.
pub(super) fn check_field_on(
    view: &impl SchemaView,
    federated: bool,
    type_name: &str,
    field: &str,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let coordinate = || format!("{type_name}.{field}");
    let query_root = view.root_name(OperationType::Query);
    if federated && is_federation_field(query_root, type_name, field) {
        diags.push(
            Diagnostic::new(
                DiagnosticCode::ReservedField,
                "this field is provided by the federation support; register entity \
                 resolvers with ServerBuilder::entity* instead",
            )
            .at(coordinate()),
        );
        return false;
    }
    let Some(kind) = view.type_kind(type_name) else {
        diags.push(
            Diagnostic::new(
                DiagnosticCode::UnknownType,
                format!(
                    "the schema has no type \"{type_name}\".{}",
                    hint(type_name, view.type_names_list())
                ),
            )
            .at(coordinate()),
        );
        return false;
    };
    if kind != Kind::Object {
        let mut message = format!(
            "\"{type_name}\" is {}; field resolvers are registered on object types",
            kind.describe()
        );
        if kind == Kind::Interface {
            let implementers = view.implementers_list(type_name);
            if !implementers.is_empty() {
                let _ = write!(
                    message,
                    " (register it on the implementing types: {})",
                    implementers.join(", ")
                );
            }
        }
        diags.push(Diagnostic::new(DiagnosticCode::NotAnObjectType, message).at(coordinate()));
        return false;
    }
    if !view.has_field(type_name, field) {
        diags.push(
            Diagnostic::new(
                DiagnosticCode::UnknownField,
                format!(
                    "type \"{type_name}\" has no field \"{field}\".{}",
                    hint(field, view.field_names(type_name))
                ),
            )
            .at(coordinate()),
        );
        return false;
    }
    true
}

/// Shared check: `true` unless `kind` contradicts whether `type_name` is the
/// subscription root on `view`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(super) fn check_field_kind_on(
    view: &impl SchemaView,
    type_name: &str,
    field: &str,
    kind: FieldKind,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let on_subscription_root = view.root_name(OperationType::Subscription) == Some(type_name);
    let problem = match kind {
        FieldKind::Resolver | FieldKind::ListStream => on_subscription_root.then_some((
            DiagnosticCode::ResolverOnSubscriptionField,
            "this is a root subscription field, whose values come from a source stream: \
             register a subscribe resolver with ServerBuilder::subscription (and, to map each \
             event, ServerBuilder::subscription_event) instead of a field resolver",
        )),
        FieldKind::SubscriptionEvent => (!on_subscription_root).then_some((
            DiagnosticCode::NotASubscriptionField,
            "event resolvers are registered on root subscription fields; this field is not \
             one (register a field resolver instead)",
        )),
    };
    if let Some((code, message)) = problem {
        diags.push(Diagnostic::new(code, message).at(format!("{type_name}.{field}")));
        return false;
    }
    true
}

/// Shared check: `true` if `type_name.field` (a known object field) is a list
/// field on `view`.
pub(super) fn check_list_on(
    view: &impl SchemaView,
    type_name: &str,
    field: &str,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let is_list = view.field_is_list(type_name, field);
    if !is_list {
        diags.push(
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

/// Shared check: `true` if `type_name` is the subscription root on `view`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(super) fn check_subscription_root_on(
    view: &impl SchemaView,
    type_name: &str,
    field: &str,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let primary = match view.resolve_root_op(OperationType::Subscription) {
        ResolvedRoot::Unset => {
            diags.push(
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
    diags.push(
        Diagnostic::new(DiagnosticCode::NotASubscriptionField, message)
            .at(format!("{type_name}.{field}")),
    );
    false
}

/// Shared check: `true` if `name` is an interface or union on `view`.
pub(super) fn check_abstract_on(
    view: &impl SchemaView,
    name: &str,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    match view.type_kind(name) {
        Some(Kind::Interface | Kind::Union) => true,
        Some(kind) => {
            diags.push(
                Diagnostic::new(
                    DiagnosticCode::NotAnAbstractType,
                    format!(
                        "\"{name}\" is {}; type resolvers are registered on interfaces and unions",
                        kind.describe()
                    ),
                )
                .at(name),
            );
            false
        }
        None => {
            diags.push(
                Diagnostic::new(
                    DiagnosticCode::UnknownType,
                    format!(
                        "the schema has no type \"{name}\".{}",
                        hint(name, view.type_names_list())
                    ),
                )
                .at(name),
            );
            false
        }
    }
}

/// Shared check: `true` if `name` is an entity in `metadata` (and resolvable
/// when `require_resolvable` is `true`).
pub(super) fn check_entity_on(
    view: &impl SchemaView,
    metadata: &SubgraphMetadata,
    name: &str,
    require_resolvable: bool,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    match metadata.entity(name) {
        Some(e) if !require_resolvable || e.is_resolvable() => true,
        Some(_) => {
            diags.push(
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
            let what = if view.type_kind(name).is_some() {
                format!("\"{name}\" is not an entity type (it has no @key)")
            } else {
                format!("the schema has no type \"{name}\"")
            };
            diags.push(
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

pub(super) fn federation_disabled_diag(label: &str, names: &[&str]) -> Diagnostic {
    Diagnostic::new(
        DiagnosticCode::FederationDisabled,
        format!(
            "{label} ({}) but the schema is not a federation subgraph \
             (link the federation spec with @link, or use FederationMode::Enabled)",
            names.join(", ")
        ),
    )
}

// ------------------------------------------------------------------
// Scalar slot state machine
// ------------------------------------------------------------------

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

// ------------------------------------------------------------------
// Held requirement diagnostics
// ------------------------------------------------------------------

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

pub(super) type VerifiedField = (String, String, Make);
pub(super) type VerifiedSubscribe = (String, String, SubscribeResolverMake);

/// Verified, filtered registrations produced by
/// [`ServerBuilder::verify_registrations`], ready to install directly without
/// parallel `Vec<bool>` validity masks.
pub(super) struct VerifiedRegistrations {
    pub(super) fields: Vec<VerifiedField>,
    pub(super) subscribe_resolvers: Vec<VerifiedSubscribe>,
    pub(super) type_resolvers: Vec<InstallTypeResolver>,
    pub(super) default_type_resolver: Option<InstallTypeResolver>,
    pub(super) scalars: Vec<InstallScalar>,
    pub(super) entities: Vec<(String, EntityMake)>,
    pub(super) multi_entities: Vec<MultiEntityRegistration>,
    pub(super) default_entity: Option<EntityMake>,
    pub(super) directives: Vec<(String, Arc<dyn DirectiveWiring>)>,
    pub(super) mappers: Vec<RegisteredMapper>,
    /// Missing registrations still subject to `wire_schema` coverage and tag/predicate filters.
    pub(super) held: Vec<HeldDiagnostic>,
    /// Snapshot of static registrations for `wire_schema` duplicate detection
    /// and `has_*` queries (`None` when no `wire_schema` callbacks are registered).
    pub(super) static_wiring: Option<StaticWiringState>,
}

impl ServerBuilder {
    /// Stage 3: verify every registration against the parsed schema index
    /// (and entity metadata when federation linked) and return only valid
    /// registrations ready to install.
    pub(super) fn verify_registrations(
        &mut self,
        index: &SchemaIndex,
        stage: Stage,
        transformed: Option<&TransformedSubgraph>,
        has_schema_wirers: bool,
        diags: &mut Vec<Diagnostic>,
    ) -> VerifiedRegistrations {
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

        let (fields, subscribe_resolvers) = verify_fields_and_subscriptions(
            std::mem::take(&mut self.registrations.fields),
            std::mem::take(&mut self.registrations.subscribe_resolvers),
            std::mem::take(&mut self.registrations.defaults),
            self.requirements.base,
            &mut v,
            index,
            schema_known,
            static_wiring.as_mut(),
        );
        let (type_resolvers, default_type_resolver) = verify_type_resolvers(
            std::mem::take(&mut self.registrations.type_resolvers),
            std::mem::take(&mut self.registrations.default_type_resolvers),
            &mut v,
            static_wiring.as_mut(),
        );
        let scalars = verify_scalars(
            std::mem::take(&mut self.scalars),
            self.requirements.base.scalars,
            &mut v,
            schema_known,
        );
        verify_loaders(&self.loaders, &mut v);
        let (entities, multi_entities, default_entity) = verify_entities(
            std::mem::take(&mut self.registrations.entities),
            std::mem::take(&mut self.registrations.multi_entities),
            std::mem::take(&mut self.registrations.default_entities),
            &self.loaders,
            self.requirements.base.entity_resolvers,
            &mut v,
            stage,
            static_wiring.as_mut(),
        );
        let directives = verify_directives(std::mem::take(&mut self.directives), &mut v);
        verify_app_data(&self.app_types, &mut v);
        let Verifier { held, diags, .. } = v;
        let mappers = verify_mappers(std::mem::take(&mut self.mappers), diags);

        VerifiedRegistrations {
            fields,
            subscribe_resolvers,
            type_resolvers,
            default_type_resolver,
            scalars,
            entities,
            multi_entities,
            default_entity,
            directives,
            mappers,
            held,
            static_wiring,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn verify_fields_and_subscriptions(
    fields: Vec<super::FieldRegistration>,
    subscribe_resolvers: Vec<super::SubscribeRegistration>,
    defaults: Vec<(Target, String)>,
    req: Requirements,
    v: &mut Verifier<'_>,
    index: &SchemaIndex,
    schema_known: bool,
    static_wiring: Option<&mut StaticWiringState>,
) -> (Vec<VerifiedField>, Vec<VerifiedSubscribe>) {
    let mut kept_fields = Vec::with_capacity(fields.len());
    let mut kept_sub_events = Vec::new();
    let mut seen = CoordSet::default();
    let mut dup_reported = CoordSet::default();

    for reg in fields {
        let Some(type_name) = v.resolve_target(&reg.target, &reg.field).map(str::to_owned) else {
            continue;
        };
        let first = if seen.insert(type_name.clone(), reg.field.clone()) {
            true
        } else {
            if dup_reported.insert(type_name.clone(), reg.field.clone()) {
                v.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::DuplicateResolver,
                        "more than one resolver is registered for this field; register exactly one",
                    )
                    .at(format!("{type_name}.{}", reg.field)),
                );
            }
            false
        };
        let valid = first
            && v.check_root_target(&reg.target, &reg.field)
            && v.check_field(&type_name, &reg.field)
            && v.check_field_kind(&type_name, &reg.field, reg.kind)
            && (reg.kind != FieldKind::ListStream || v.check_list(&type_name, &reg.field));
        if valid {
            if reg.kind == FieldKind::SubscriptionEvent {
                kept_sub_events.push(reg.field.clone());
            }
            kept_fields.push((type_name, reg.field, reg.make));
        }
    }

    let (kept_subscribes, subscribed) = verify_subscribe_resolvers(
        subscribe_resolvers,
        &kept_sub_events,
        v,
        index,
        schema_known,
    );

    let mut defaulted = CoordSet::default();
    for (target, field) in defaults {
        let Some(type_name) = v.resolve_target(&target, &field).map(str::to_owned) else {
            continue;
        };
        if seen.contains(&type_name, &field) {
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
        if v.check_root_target(&target, &field)
            && v.check_field(&type_name, &field)
            && v.check_field_kind(&type_name, &field, FieldKind::Resolver)
        {
            defaulted.insert(type_name, field);
        }
    }

    if schema_known {
        v.check_required(req, &seen, &subscribed, &defaulted);
    }

    if let Some(state) = static_wiring {
        state.fields = seen;
        state.subscribes = subscribed;
        state.defaults = defaulted;
    }

    (kept_fields, kept_subscribes)
}

fn verify_subscribe_resolvers(
    subscribe_resolvers: Vec<super::SubscribeRegistration>,
    kept_sub_events: &[String],
    v: &mut Verifier<'_>,
    index: &SchemaIndex,
    schema_known: bool,
) -> (Vec<(String, String, SubscribeResolverMake)>, CoordSet) {
    let mut kept = Vec::with_capacity(subscribe_resolvers.len());
    let mut subscribed = CoordSet::default();
    let mut dup_reported = CoordSet::default();

    for reg in subscribe_resolvers {
        let Some(type_name) = v.resolve_target(&reg.target, &reg.field).map(str::to_owned) else {
            continue;
        };
        let first = if subscribed.insert(type_name.clone(), reg.field.clone()) {
            true
        } else {
            if dup_reported.insert(type_name.clone(), reg.field.clone()) {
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
        };
        let valid = first
            && v.check_root_target(&reg.target, &reg.field)
            && v.check_field(&type_name, &reg.field)
            && v.check_subscription_root(&type_name, &reg.field);
        if valid {
            kept.push((type_name, reg.field, reg.make));
        }
    }

    // An event resolver needs the field's subscribe resolver.
    if schema_known && let Some(type_name) = index.root(OperationType::Subscription) {
        for field in kept_sub_events {
            if !subscribed.contains(type_name, field) {
                v.missing_subscription_event(
                    type_name,
                    field,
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

    (kept, subscribed)
}

fn verify_type_resolvers(
    type_resolvers: Vec<(String, InstallTypeResolver)>,
    default_type_resolvers: Vec<InstallTypeResolver>,
    v: &mut Verifier<'_>,
    mut static_wiring: Option<&mut StaticWiringState>,
) -> (Vec<InstallTypeResolver>, Option<InstallTypeResolver>) {
    let mut kept_type_resolvers = Vec::with_capacity(type_resolvers.len());
    if !type_resolvers.is_empty() {
        let mut seen_type_resolvers: FastHashSet<String> =
            FastHashSet::with_capacity_and_hasher(type_resolvers.len(), FnvBuildHasher);
        for (name, install) in type_resolvers {
            if !seen_type_resolvers.insert(name.clone()) {
                v.diags.push(
                    Diagnostic::new(
                        DiagnosticCode::DuplicateTypeResolver,
                        "more than one type resolver is registered for this type",
                    )
                    .at(name),
                );
                continue;
            }
            if v.check_abstract(&name) {
                kept_type_resolvers.push(install);
            }
        }
        if let Some(state) = static_wiring.as_mut() {
            state.type_resolvers = seen_type_resolvers;
        }
    }

    let default_type_resolver = if default_type_resolvers.is_empty() {
        None
    } else {
        if default_type_resolvers.len() > 1 {
            v.diags.push(Diagnostic::new(
                DiagnosticCode::DuplicateTypeResolver,
                "more than one default type resolver is registered; register at most one",
            ));
        }
        if let Some(state) = static_wiring {
            state.has_default_type_resolver = true;
        }
        default_type_resolvers.into_iter().next()
    };

    (kept_type_resolvers, default_type_resolver)
}

fn verify_scalars(
    scalars: Vec<ScalarRegistration>,
    require_scalars: bool,
    v: &mut Verifier<'_>,
    schema_known: bool,
) -> Vec<InstallScalar> {
    let mut kept_scalars = Vec::with_capacity(scalars.len());
    let mut scalar_slots: FastHashMap<&str, ScalarSlot> =
        FastHashMap::with_capacity_and_hasher(scalars.len(), FnvBuildHasher);
    let mut scalar_order: Vec<&str> = Vec::with_capacity(scalars.len());
    for (idx, reg) in scalars.iter().enumerate() {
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

    let mut winning_indices = Vec::with_capacity(scalar_order.len());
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
                winning_indices.push(idx);
                implemented_scalars.insert(name);
            }
            ScalarCheck::Skip | ScalarCheck::Reject => {}
        }
    }
    if schema_known && require_scalars {
        v.check_scalars_implemented(&implemented_scalars);
    }
    let mut slots: Vec<Option<InstallScalar>> =
        scalars.into_iter().map(|r| Some(r.install)).collect();
    for idx in winning_indices {
        if let Some(install) = slots[idx].take() {
            kept_scalars.push(install);
        }
    }
    kept_scalars
}

fn verify_loaders(loaders: &[LoaderFactory], v: &mut Verifier<'_>) {
    if !loaders.is_empty() {
        let mut seen_loaders: FastHashSet<&LoaderKey> =
            FastHashSet::with_capacity_and_hasher(loaders.len(), FnvBuildHasher);
        for factory in loaders {
            if !seen_loaders.insert(&factory.key) {
                v.diags.push(Diagnostic::new(
                    DiagnosticCode::DuplicateLoader,
                    format!("dataloader {} is registered more than once", factory.key),
                ));
            }
        }
    }
}

fn verify_one_entity(
    type_name: &str,
    make: &EntityMake,
    loaders: &[LoaderFactory],
    seen_entities: &mut FastHashSet<String>,
    v: &mut Verifier<'_>,
) -> bool {
    if !seen_entities.insert(type_name.to_owned()) {
        v.diags.push(
            Diagnostic::new(
                DiagnosticCode::DuplicateEntityResolver,
                "more than one entity resolver is registered for this type",
            )
            .at(type_name.to_owned()),
        );
        return false;
    }
    check_entity_loader(type_name, make, loaders, v.diags);
    let valid_entity = v.check_entity(type_name);
    let valid_key = !valid_entity
        || make
            .key_field()
            .is_none_or(|field| v.check_entity_key(type_name, field));
    valid_entity && valid_key
}

#[allow(clippy::too_many_arguments)]
fn verify_entities(
    entities: Vec<super::EntityRegistration>,
    multi_entities: Vec<MultiEntityRegistration>,
    default_entities: Vec<EntityMake>,
    loaders: &[LoaderFactory],
    require_entity_resolvers: bool,
    v: &mut Verifier<'_>,
    stage: Stage,
    static_wiring: Option<&mut StaticWiringState>,
) -> (
    Vec<(String, EntityMake)>,
    Vec<MultiEntityRegistration>,
    Option<EntityMake>,
) {
    let mut kept_entities = Vec::with_capacity(entities.len());
    let mut kept_multi = Vec::with_capacity(multi_entities.len());
    let mut kept_default = None;
    let has_any =
        !entities.is_empty() || !multi_entities.is_empty() || !default_entities.is_empty();

    // Entity registrations without federation fail whatever the schema
    // contains; with `Federation::Unknown` (an incomplete schema in `Auto`
    // mode) only their schema-independent checks run.
    if stage.federation() == Federation::Off && has_any {
        let mut names: Vec<&str> = entities.iter().map(|e| e.type_name.as_str()).collect();
        for group in &multi_entities {
            names.extend(group.type_names.iter().map(String::as_str));
        }
        if !default_entities.is_empty() {
            names.push("<default>");
        }
        v.diags.push(federation_disabled_diag(
            "entity resolvers are registered",
            &names,
        ));
    } else {
        let mut seen_entities: FastHashSet<String> = FastHashSet::with_capacity_and_hasher(
            entities.len() + multi_entities.len(),
            FnvBuildHasher,
        );
        for reg in entities {
            if verify_one_entity(&reg.type_name, &reg.make, loaders, &mut seen_entities, v) {
                kept_entities.push((reg.type_name, reg.make));
            }
        }
        for group in multi_entities {
            let valid_names: Vec<String> = group
                .type_names
                .into_iter()
                .filter(|type_name| {
                    verify_one_entity(type_name, &group.make, loaders, &mut seen_entities, v)
                })
                .collect();
            if !valid_names.is_empty() {
                kept_multi.push(MultiEntityRegistration {
                    type_names: valid_names,
                    make: group.make,
                });
            }
        }
        if !default_entities.is_empty() {
            if default_entities.len() > 1 {
                v.diags.push(Diagnostic::new(
                    DiagnosticCode::DuplicateEntityResolver,
                    "more than one default entity resolver is registered; register at most one",
                ));
            }
            kept_default = default_entities.into_iter().next();
        }
        if require_entity_resolvers && kept_default.is_none() {
            v.check_entities_resolved(&seen_entities);
        }
        if let Some(state) = static_wiring {
            state.entities = seen_entities;
            state.has_default_entity_resolver = kept_default.is_some();
        }
    }

    (kept_entities, kept_multi, kept_default)
}

fn verify_directives(
    directives: Vec<(String, Arc<dyn DirectiveWiring>)>,
    v: &mut Verifier<'_>,
) -> Vec<(String, Arc<dyn DirectiveWiring>)> {
    let mut kept = Vec::with_capacity(directives.len());
    if !directives.is_empty() {
        let mut seen: FastHashSet<String> =
            FastHashSet::with_capacity_and_hasher(directives.len(), FnvBuildHasher);
        for (name, wiring) in directives {
            if seen.insert(name.clone()) {
                kept.push((name, wiring));
            } else {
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
    kept
}

fn verify_app_data(app_types: &[(TypeId, &'static str)], v: &mut Verifier<'_>) {
    if !app_types.is_empty() {
        let mut seen_app: FastHashSet<TypeId> =
            FastHashSet::with_capacity_and_hasher(app_types.len(), FnvBuildHasher);
        for &(id, name) in app_types {
            if !seen_app.insert(id) {
                v.diags.push(Diagnostic::new(
                    DiagnosticCode::DuplicateAppData,
                    format!("application data of type `{name}` is registered more than once"),
                ));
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
            // Only a named loader can have other types: a typed key is its type.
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
        !self.known || check_field_on(self.index, self.federated, type_name, field, self.diags)
    }

    /// `true` unless a field registration of `kind` contradicts whether
    /// `type_name` is the subscription root.
    fn check_field_kind(&mut self, type_name: &str, field: &str, kind: FieldKind) -> bool {
        !self.known || check_field_kind_on(self.index, type_name, field, kind, self.diags)
    }

    /// `true` if `type_name.field` (a known object field) is a list field.
    fn check_list(&mut self, type_name: &str, field: &str) -> bool {
        !self.known || check_list_on(self.index, type_name, field, self.diags)
    }

    /// `true` if `type_name` is the subscription root (where subscribe
    /// resolvers belong).
    fn check_subscription_root(&mut self, type_name: &str, field: &str) -> bool {
        !self.known || check_subscription_root_on(self.index, type_name, field, self.diags)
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
        seen: &CoordSet,
        subscribed: &CoordSet,
        defaulted: &CoordSet,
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
                    if !subscribed.contains(type_name, fname) {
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
                    || seen.contains(type_name, fname)
                    || defaulted.contains(type_name, fname)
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
        !self.known || check_abstract_on(self.index, name, self.diags)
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
        check_entity_on(self.index, metadata, name, true, self.diags)
    }

    fn check_entity_key(&mut self, type_name: &str, key_field: &str) -> bool {
        let Some(metadata) = self.metadata else {
            return true;
        };
        check_entity_key_against_metadata(metadata, type_name, key_field, self.diags)
    }

    fn check_entities_resolved(&mut self, registered: &FastHashSet<String>) {
        let Some(metadata) = self.metadata else {
            return;
        };
        for e in metadata.entities.values() {
            if e.is_resolvable() && !registered.contains(&e.name) {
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
