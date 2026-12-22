//! [`TypeRegistry`] and metadata descriptors for building GraphQL type-system
//! ASTs and [`ServerBuilder`] registrations.

use std::collections::HashMap;

use artemis_parser::{self as ast, CompactStr, OperationType, Span};

use crate::{Registration, ServerBuilder};

use super::ast_util::{
    DirectiveMeta, FederationVersion, TypeRef, ast_description, ast_name, ast_str,
};

/// A boxed [`ServerBuilder`] registration callback collected during schema traversal.
pub type BuilderStep = Box<dyn FnOnce(ServerBuilder) -> ServerBuilder>;

/// Metadata for a GraphQL argument or input-object field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputValueMeta {
    /// Field or argument name.
    pub name: String,
    /// Optional GraphQL description.
    pub description: Option<String>,
    /// GraphQL input type reference.
    pub ty: TypeRef,
    /// Optional GraphQL constant default value.
    pub default_value: Option<ast::Value>,
    /// Applied directives (such as `@deprecated`, `@inaccessible`, `@tag`).
    pub directives: Vec<DirectiveMeta>,
}

impl InputValueMeta {
    /// Create a new input value definition.
    pub fn new(name: impl Into<String>, ty: TypeRef) -> Self {
        Self {
            name: name.into(),
            description: None,
            ty,
            default_value: None,
            directives: Vec::new(),
        }
    }

    /// Set the GraphQL description.
    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Set the GraphQL constant default value.
    pub fn default_value(mut self, value: ast::Value) -> Self {
        self.default_value = Some(value);
        self
    }

    /// Attach a directive.
    pub fn directive(mut self, directive: DirectiveMeta) -> Self {
        self.directives.push(directive);
        self
    }

    fn into_ast(self) -> ast::InputValueDefinition {
        ast::InputValueDefinition {
            description: ast_description(self.description.as_deref()),
            name: ast_name(&self.name),
            ty: self.ty.into_ast(),
            default_value: self.default_value,
            directives: self
                .directives
                .into_iter()
                .map(DirectiveMeta::into_ast)
                .collect(),
            span: Span::default(),
        }
    }
}

/// Metadata for a GraphQL object or interface field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldMeta {
    /// Field name.
    pub name: String,
    /// Optional GraphQL description.
    pub description: Option<String>,
    /// Field arguments.
    pub arguments: Vec<InputValueMeta>,
    /// Field return type reference.
    pub ty: TypeRef,
    /// Applied directives.
    pub directives: Vec<DirectiveMeta>,
}

impl FieldMeta {
    /// Create a new field definition.
    pub fn new(name: impl Into<String>, ty: TypeRef) -> Self {
        Self {
            name: name.into(),
            description: None,
            arguments: Vec::new(),
            ty,
            directives: Vec::new(),
        }
    }

    /// Set the GraphQL description.
    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Add an argument to this field.
    pub fn arg(mut self, arg: InputValueMeta) -> Self {
        self.arguments.push(arg);
        self
    }

    /// Attach a directive to this field.
    pub fn directive(mut self, directive: DirectiveMeta) -> Self {
        self.directives.push(directive);
        self
    }

    fn into_ast(self) -> ast::FieldDefinition {
        ast::FieldDefinition {
            description: ast_description(self.description.as_deref()),
            name: ast_name(&self.name),
            arguments: self
                .arguments
                .into_iter()
                .map(InputValueMeta::into_ast)
                .collect(),
            ty: self.ty.into_ast(),
            directives: self
                .directives
                .into_iter()
                .map(DirectiveMeta::into_ast)
                .collect(),
            span: Span::default(),
        }
    }
}

/// Metadata for a GraphQL object type (`type Name { ... }`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    /// Object type name.
    pub name: String,
    /// Optional GraphQL description.
    pub description: Option<String>,
    /// Implemented interface names.
    pub implements: Vec<String>,
    /// Applied directives.
    pub directives: Vec<DirectiveMeta>,
    /// Object fields.
    pub fields: Vec<FieldMeta>,
}

impl ObjectMeta {
    /// Create an empty object type descriptor.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: None,
            implements: Vec::new(),
            directives: Vec::new(),
            fields: Vec::new(),
        }
    }

    /// Set the GraphQL description.
    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Add an implemented interface name.
    pub fn implements(mut self, interface: impl Into<String>) -> Self {
        self.implements.push(interface.into());
        self
    }

    /// Attach a directive.
    pub fn directive(mut self, directive: DirectiveMeta) -> Self {
        self.directives.push(directive);
        self
    }

    /// Add a field.
    pub fn field(mut self, field: FieldMeta) -> Self {
        self.fields.push(field);
        self
    }
}

/// Metadata for an `extend type Name { ... }` extension (for hybrid subgraphs).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectExtensionMeta {
    /// Extended object type name.
    pub name: String,
    /// Additional implemented interfaces.
    pub implements: Vec<String>,
    /// Additional applied directives.
    pub directives: Vec<DirectiveMeta>,
    /// Additional fields.
    pub fields: Vec<FieldMeta>,
}

impl ObjectExtensionMeta {
    /// Create an empty object type extension descriptor.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            implements: Vec::new(),
            directives: Vec::new(),
            fields: Vec::new(),
        }
    }

    /// Add an implemented interface.
    pub fn implements(mut self, interface: impl Into<String>) -> Self {
        self.implements.push(interface.into());
        self
    }

    /// Attach a directive.
    pub fn directive(mut self, directive: DirectiveMeta) -> Self {
        self.directives.push(directive);
        self
    }

    /// Add a field.
    pub fn field(mut self, field: FieldMeta) -> Self {
        self.fields.push(field);
        self
    }
}

/// Metadata for a GraphQL `input` object type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputObjectMeta {
    /// Input object name.
    pub name: String,
    /// Optional GraphQL description.
    pub description: Option<String>,
    /// Applied directives (for example `@oneOf`).
    pub directives: Vec<DirectiveMeta>,
    /// Input fields.
    pub fields: Vec<InputValueMeta>,
}

impl InputObjectMeta {
    /// Create an empty input object descriptor.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: None,
            directives: Vec::new(),
            fields: Vec::new(),
        }
    }

    /// Set the GraphQL description.
    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Attach a directive.
    pub fn directive(mut self, directive: DirectiveMeta) -> Self {
        self.directives.push(directive);
        self
    }

    /// Add an input field.
    pub fn field(mut self, field: InputValueMeta) -> Self {
        self.fields.push(field);
        self
    }
}

/// Metadata for a single GraphQL enum value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumValueMeta {
    /// Enum value name.
    pub name: String,
    /// Optional GraphQL description.
    pub description: Option<String>,
    /// Applied directives.
    pub directives: Vec<DirectiveMeta>,
}

impl EnumValueMeta {
    /// Create an enum value descriptor.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: None,
            directives: Vec::new(),
        }
    }

    /// Set the GraphQL description.
    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Attach a directive.
    pub fn directive(mut self, directive: DirectiveMeta) -> Self {
        self.directives.push(directive);
        self
    }

    fn into_ast(self) -> ast::EnumValueDefinition {
        ast::EnumValueDefinition {
            description: ast_description(self.description.as_deref()),
            name: ast_name(&self.name),
            directives: self
                .directives
                .into_iter()
                .map(DirectiveMeta::into_ast)
                .collect(),
            span: Span::default(),
        }
    }
}

/// Metadata for a GraphQL `enum` type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumMeta {
    /// Enum type name.
    pub name: String,
    /// Optional GraphQL description.
    pub description: Option<String>,
    /// Applied directives.
    pub directives: Vec<DirectiveMeta>,
    /// Enum values.
    pub values: Vec<EnumValueMeta>,
}

impl EnumMeta {
    /// Create an empty enum descriptor.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: None,
            directives: Vec::new(),
            values: Vec::new(),
        }
    }

    /// Set the GraphQL description.
    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Attach a directive.
    pub fn directive(mut self, directive: DirectiveMeta) -> Self {
        self.directives.push(directive);
        self
    }

    /// Add an enum value.
    pub fn value(mut self, value: EnumValueMeta) -> Self {
        self.values.push(value);
        self
    }
}

/// Metadata for a GraphQL `union` type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnionMeta {
    /// Union type name.
    pub name: String,
    /// Optional GraphQL description.
    pub description: Option<String>,
    /// Applied directives.
    pub directives: Vec<DirectiveMeta>,
    /// Member object type names.
    pub members: Vec<String>,
}

impl UnionMeta {
    /// Create an empty union descriptor.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: None,
            directives: Vec::new(),
            members: Vec::new(),
        }
    }

    /// Set the GraphQL description.
    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Attach a directive.
    pub fn directive(mut self, directive: DirectiveMeta) -> Self {
        self.directives.push(directive);
        self
    }

    /// Add a member object type name.
    pub fn member(mut self, member: impl Into<String>) -> Self {
        self.members.push(member.into());
        self
    }
}

/// Metadata for a GraphQL `interface` type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InterfaceMeta {
    /// Interface name.
    pub name: String,
    /// Optional GraphQL description.
    pub description: Option<String>,
    /// Parent interface names.
    pub implements: Vec<String>,
    /// Applied directives.
    pub directives: Vec<DirectiveMeta>,
    /// Interface fields.
    pub fields: Vec<FieldMeta>,
}

impl InterfaceMeta {
    /// Create an empty interface descriptor.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: None,
            implements: Vec::new(),
            directives: Vec::new(),
            fields: Vec::new(),
        }
    }

    /// Set the GraphQL description.
    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Add a parent interface name.
    pub fn implements(mut self, interface: impl Into<String>) -> Self {
        self.implements.push(interface.into());
        self
    }

    /// Attach a directive.
    pub fn directive(mut self, directive: DirectiveMeta) -> Self {
        self.directives.push(directive);
        self
    }

    /// Add a field.
    pub fn field(mut self, field: FieldMeta) -> Self {
        self.fields.push(field);
        self
    }
}

/// Metadata for a custom GraphQL `scalar` type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScalarMeta {
    /// Scalar type name.
    pub name: String,
    /// Optional GraphQL description.
    pub description: Option<String>,
    /// Applied directives (for example `@specifiedBy`).
    pub directives: Vec<DirectiveMeta>,
}

impl ScalarMeta {
    /// Create a scalar descriptor.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: None,
            directives: Vec::new(),
        }
    }

    /// Set the GraphQL description.
    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Attach a directive.
    pub fn directive(mut self, directive: DirectiveMeta) -> Self {
        self.directives.push(directive);
        self
    }
}

/// Pending computed fields/directives/interfaces to merge into an object
/// definition (from `#[object(complex)]` or `#[derive(Interface)]`).
#[derive(Default)]
struct ObjectAugmentation {
    fields: Vec<ast::FieldDefinition>,
    directives: Vec<ast::Directive>,
    implements: Vec<ast::Name>,
    fed_imports: Vec<CompactStr>,
}

fn push_unique_fed(out: &mut Vec<CompactStr>, import: &str) {
    if !out.iter().any(|existing| existing.as_str() == import) {
        out.push(CompactStr::new(import));
    }
}

fn collect_directive_fed_imports(directives: &[DirectiveMeta], out: &mut Vec<CompactStr>) {
    for d in directives {
        if d.federation_import {
            let mut buf = [0u8; 32];
            if d.name.len() < buf.len() {
                buf[0] = b'@';
                buf[1..=d.name.len()].copy_from_slice(d.name.as_bytes());
                if let Ok(s) = std::str::from_utf8(&buf[..=d.name.len()]) {
                    push_unique_fed(out, s);
                    continue;
                }
            }
            push_unique_fed(out, &format!("@{}", d.name));
        }
    }
}

fn collect_field_fed_imports(fields: &[FieldMeta], out: &mut Vec<CompactStr>) {
    for f in fields {
        collect_directive_fed_imports(&f.directives, out);
        for a in &f.arguments {
            collect_directive_fed_imports(&a.directives, out);
        }
    }
}

impl ObjectAugmentation {
    fn is_empty(&self) -> bool {
        self.fields.is_empty() && self.directives.is_empty() && self.implements.is_empty()
    }

    fn extend(&mut self, other: Self) {
        self.fields.extend(other.fields);
        self.directives.extend(other.directives);
        for iface in other.implements {
            if !self.implements.iter().any(|n| n.as_str() == iface.as_str()) {
                self.implements.push(iface);
            }
        }
        for imp in other.fed_imports {
            push_unique_fed(&mut self.fed_imports, imp.as_str());
        }
    }

    fn apply_to_ast(self, obj: &mut ast::ObjectTypeDefinition) {
        obj.fields.extend(self.fields);
        obj.directives.extend(self.directives);
        for iface in self.implements {
            if !obj.interfaces.iter().any(|n| n.as_str() == iface.as_str()) {
                obj.interfaces.push(iface);
            }
        }
    }

    fn into_extension_ast(self, name: &str) -> ast::Definition {
        ast::Definition::TypeExtension(ast::TypeExtension::Object(ast::ObjectTypeExtension {
            name: ast_name(name),
            interfaces: self.implements,
            directives: self.directives,
            fields: self.fields,
            span: Span::default(),
        }))
    }
}

/// Explicit lifecycle phase for a single GraphQL type name inside [`TypeRegistry`].
///
/// Mirrors `crates/artemis-code-first/spec/TypeRegistration.tla`:
///
/// - [`Absent`](Self::Absent): never seen, no definition, no pending augmentation.
/// - [`Seen`](Self::Seen): `begin_type` called (cycle guard active); awaiting
///   definition.
/// - [`PendingUnseen`](Self::PendingUnseen): non-empty object augmentation queued
///   before `begin_type` or `register_object` ran (`has_type` stays `false` so
///   a subsequent `GraphQLType::register` passes `begin_type`).
/// - [`PendingSeen`](Self::PendingSeen): `begin_type` called and a non-empty
///   object augmentation is queued (e.g. recursive `Object -> Interface -> Object`).
/// - [`DefinedObject`](Self::DefinedObject): object definition lives in
///   `definitions[def_idx]`; augmentations apply in place.
/// - [`DefinedNonObject`](Self::DefinedNonObject): non-object type definition
///   lives in `definitions`; duplicate definitions and object augmentations are
///   ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TypePhase {
    Absent,
    Seen,
    PendingUnseen,
    PendingSeen,
    DefinedObject,
    DefinedNonObject,
}

impl TypePhase {
    /// Derived predicate backing [`TypeRegistry::has_type`].
    const fn is_seen(self) -> bool {
        matches!(
            self,
            Self::Seen | Self::PendingSeen | Self::DefinedObject | Self::DefinedNonObject
        )
    }
}

/// Events accepted by the per-type registration and augmentation state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TypeEvent {
    BeginType,
    RegisterObject,
    AugmentObject,
    RegisterNonObject,
    Finalize,
}

/// Effect returned by [`type_transition`] for [`TypeRegistry`] to carry out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TypeEffect {
    BeginAccepted,
    BeginRejected,
    InsertObject,
    InsertObjectWithPending,
    QueuePending,
    AppendPending,
    ApplyAugmentationInPlace,
    InsertNonObject,
    InsertNonObjectDiscardPending,
    Ignore,
    FlushPendingAsExtension,
    NoOp,
}

/// Pure transition table for per-type registration and augmentation.
///
/// Exhaustive over every `(TypePhase, TypeEvent)` pair; model-checked in
/// `crates/artemis-code-first/spec/TypeRegistration.tla`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn type_transition(phase: TypePhase, event: TypeEvent) -> (TypePhase, TypeEffect) {
    use TypeEffect as Eff;
    use TypeEvent as E;
    use TypePhase as P;
    match event {
        E::BeginType => match phase {
            P::Absent => (P::Seen, Eff::BeginAccepted),
            P::PendingUnseen => (P::PendingSeen, Eff::BeginAccepted),
            P::Seen | P::PendingSeen | P::DefinedObject | P::DefinedNonObject => {
                (phase, Eff::BeginRejected)
            }
        },
        E::RegisterObject => match phase {
            P::Absent | P::Seen => (P::DefinedObject, Eff::InsertObject),
            P::PendingUnseen | P::PendingSeen => (P::DefinedObject, Eff::InsertObjectWithPending),
            P::DefinedObject | P::DefinedNonObject => (phase, Eff::Ignore),
        },
        E::AugmentObject => match phase {
            P::Absent => (P::PendingUnseen, Eff::QueuePending),
            P::Seen => (P::PendingSeen, Eff::QueuePending),
            P::PendingUnseen | P::PendingSeen => (phase, Eff::AppendPending),
            P::DefinedObject => (P::DefinedObject, Eff::ApplyAugmentationInPlace),
            P::DefinedNonObject => (P::DefinedNonObject, Eff::Ignore),
        },
        E::RegisterNonObject => match phase {
            P::Absent | P::Seen => (P::DefinedNonObject, Eff::InsertNonObject),
            P::PendingUnseen | P::PendingSeen => {
                (P::DefinedNonObject, Eff::InsertNonObjectDiscardPending)
            }
            P::DefinedObject | P::DefinedNonObject => (phase, Eff::Ignore),
        },
        E::Finalize => match phase {
            P::Absent | P::Seen | P::DefinedObject | P::DefinedNonObject => (phase, Eff::NoOp),
            P::PendingUnseen | P::PendingSeen => (phase, Eff::FlushPendingAsExtension),
        },
    }
}

/// Data-carrying per-type state stored in [`TypeRegistry::types`].
///
/// Absence from the map represents [`TypePhase::Absent`].
enum TypeEntry {
    Seen,
    Pending {
        seen: bool,
        order: usize,
        augmentation: ObjectAugmentation,
    },
    DefinedObject {
        def_idx: usize,
    },
    DefinedNonObject,
}

impl TypeEntry {
    const fn phase(entry: Option<&Self>) -> TypePhase {
        match entry {
            None => TypePhase::Absent,
            Some(Self::Seen) => TypePhase::Seen,
            Some(Self::Pending { seen: false, .. }) => TypePhase::PendingUnseen,
            Some(Self::Pending { seen: true, .. }) => TypePhase::PendingSeen,
            Some(Self::DefinedObject { .. }) => TypePhase::DefinedObject,
            Some(Self::DefinedNonObject) => TypePhase::DefinedNonObject,
        }
    }
}

/// Explicit state for Apollo Federation 2 `@link` emission.
///
/// Mirrors `crates/artemis-code-first/spec/SchemaEmission.tla`. Replaces the separate
/// `federation: Option<FederationVersion>` and `suppress_federation_link: bool`
/// fields so contradictory enable+suppress states are unrepresentable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum FederationLinkMode {
    /// Emit `@link` with default v2.3 iff federation directive imports were recorded.
    #[default]
    Auto,
    /// Explicitly emit `@link` with the given version.
    Explicit(FederationVersion),
    /// Explicitly suppress `@link` emission.
    Suppressed,
}

/// Events accepted by [`federation_link_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FederationLinkEvent {
    SetFederation(FederationVersion),
    DisableFederationLink,
}

/// Pure transition function for [`FederationLinkMode`].
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn federation_link_transition(
    _mode: FederationLinkMode,
    event: FederationLinkEvent,
) -> FederationLinkMode {
    match event {
        FederationLinkEvent::SetFederation(version) => FederationLinkMode::Explicit(version),
        FederationLinkEvent::DisableFederationLink => FederationLinkMode::Suppressed,
    }
}

/// Pure decision function for `@link` emission at finalization.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn federation_link_emission(
    mode: FederationLinkMode,
    has_imports: bool,
) -> Option<FederationVersion> {
    match mode {
        FederationLinkMode::Auto => {
            if has_imports {
                Some(FederationVersion::V2_3)
            } else {
                None
            }
        }
        FederationLinkMode::Explicit(version) => Some(version),
        FederationLinkMode::Suppressed => None,
    }
}

/// Classification of one root operation slot (`Query`, `Mutation`, or `Subscription`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootSlot {
    /// Not explicitly configured via `set_*_type`.
    Unset,
    /// Explicitly configured to its GraphQL default name.
    Default,
    /// Explicitly configured to a non-default name.
    Custom,
}

impl RootSlot {
    fn classify(configured: Option<&str>, default_name: &str) -> Self {
        match configured {
            None => Self::Unset,
            Some(name) if name == default_name => Self::Default,
            Some(_) => Self::Custom,
        }
    }
}

/// Pure decision for `schema { ... }` emission at finalization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SchemaRootEmission {
    /// All configured roots use default names; omit `schema { ... }`.
    Omit,
    /// At least one root uses a custom name; emit `schema { ... }` with the
    /// indicated root entries.
    Emit {
        include_query: bool,
        include_mutation: bool,
        include_subscription: bool,
    },
}

/// Pure decision function for `schema { ... }` emission at finalization.
///
/// Whenever any root uses a custom name, GraphQL disables implicit root binding,
/// so any registered default root object (`Query`, `Mutation`, `Subscription`)
/// must be emitted alongside explicitly configured roots.
pub(crate) const fn schema_root_emission(
    query: RootSlot,
    mutation: RootSlot,
    subscription: RootSlot,
    has_default_query: bool,
    has_default_mutation: bool,
    has_default_subscription: bool,
) -> SchemaRootEmission {
    let emit_schema_def = matches!(query, RootSlot::Custom)
        || matches!(mutation, RootSlot::Custom)
        || matches!(subscription, RootSlot::Custom);
    if !emit_schema_def {
        return SchemaRootEmission::Omit;
    }
    SchemaRootEmission::Emit {
        include_query: !matches!(query, RootSlot::Unset) || has_default_query,
        include_mutation: !matches!(mutation, RootSlot::Unset) || has_default_mutation,
        include_subscription: !matches!(subscription, RootSlot::Unset) || has_default_subscription,
    }
}

/// Collects GraphQL type definitions, extensions, federation directive imports,
/// and [`ServerBuilder`] registrations while walking a Rust type graph.
#[derive(Default)]
pub struct TypeRegistry {
    /// Explicit per-type lifecycle state (replaces separate `seen`,
    /// `object_indices`, and `pending_augmentations` tables).
    types: HashMap<CompactStr, TypeEntry>,
    /// Monotonic counter giving deterministic emission order to pending
    /// augmentations flushed as `extend type` at finalization.
    next_pending_order: usize,
    /// Definitions in deterministic registration order.
    definitions: Vec<ast::Definition>,
    /// Deferred `ServerBuilder` registration callbacks.
    registrations: Vec<BuilderStep>,
    /// Root operation type names (set by `artemis_code_first::SchemaBuilder`).
    query_type: Option<CompactStr>,
    mutation_type: Option<CompactStr>,
    subscription_type: Option<CompactStr>,
    /// Explicit federation `@link` emission mode.
    federation_link: FederationLinkMode,
    /// Federation directives encountered on emitted types/fields (e.g. `"@key"`).
    federation_imports: Vec<CompactStr>,
}

impl TypeRegistry {
    /// Create an empty `TypeRegistry`.
    pub fn new() -> Self {
        Self::default()
    }

    fn type_phase(&self, type_name: &str) -> TypePhase {
        TypeEntry::phase(self.types.get(type_name))
    }

    fn has_object(&self, type_name: &str) -> bool {
        self.type_phase(type_name) == TypePhase::DefinedObject
    }

    /// Mark `type_name` as being registered.
    ///
    /// Returns `true` the first time `type_name` is seen and `false` on
    /// subsequent calls (or once `type_name` has already been registered via
    /// any `register_*` or `add_definition` call). Call this at the top of
    /// [`super::GraphQLType::register`] before registering field types so
    /// recursive types terminate cleanly.
    pub fn begin_type(&mut self, type_name: &str) -> bool {
        use std::collections::hash_map::Entry;
        if let Some(entry) = self.types.get_mut(type_name) {
            let phase = TypeEntry::phase(Some(entry));
            let (_next, effect) = type_transition(phase, TypeEvent::BeginType);
            match effect {
                TypeEffect::BeginAccepted => {
                    if let TypeEntry::Pending { seen, .. } = entry {
                        *seen = true;
                        return true;
                    }
                    unreachable!("BeginAccepted on existing entry only from PendingUnseen");
                }
                TypeEffect::BeginRejected => return false,
                other => unreachable!("unexpected effect for BeginType: {other:?}"),
            }
        }
        let (_next, effect) = type_transition(TypePhase::Absent, TypeEvent::BeginType);
        debug_assert_eq!(effect, TypeEffect::BeginAccepted);
        match self.types.entry(CompactStr::new(type_name)) {
            Entry::Vacant(v) => {
                v.insert(TypeEntry::Seen);
                true
            }
            Entry::Occupied(_) => unreachable!("checked absent above"),
        }
    }

    /// Check whether `type_name` has already been seen or registered.
    pub fn has_type(&self, type_name: &str) -> bool {
        self.type_phase(type_name).is_seen()
    }

    /// Record a federation directive import (for example `"@key"`).
    pub fn record_federation_import(&mut self, import: impl Into<String>) {
        let import = import.into();
        push_unique_fed(&mut self.federation_imports, &import);
    }

    #[inline]
    fn record_federation_imports_slice(&mut self, imports: &[&str]) {
        for &imp in imports {
            push_unique_fed(&mut self.federation_imports, imp);
        }
    }

    fn record_directives(&mut self, directives: &[DirectiveMeta]) {
        collect_directive_fed_imports(directives, &mut self.federation_imports);
    }

    fn record_field_directives(&mut self, fields: &[FieldMeta]) {
        collect_field_fed_imports(fields, &mut self.federation_imports);
    }

    /// Set the root `Query` type name.
    pub fn set_query_type(&mut self, name: impl Into<String>) {
        let name = name.into();
        self.query_type = Some(CompactStr::new(&name));
    }

    /// Set the root `Mutation` type name.
    pub fn set_mutation_type(&mut self, name: impl Into<String>) {
        let name = name.into();
        self.mutation_type = Some(CompactStr::new(&name));
    }

    /// Set the root `Subscription` type name.
    pub fn set_subscription_type(&mut self, name: impl Into<String>) {
        let name = name.into();
        self.subscription_type = Some(CompactStr::new(&name));
    }

    /// Explicitly enable Apollo Federation 2 `@link` emission with `version`.
    pub fn set_federation(&mut self, version: FederationVersion) {
        self.federation_link = federation_link_transition(
            self.federation_link,
            FederationLinkEvent::SetFederation(version),
        );
    }

    /// Suppress automatic `extend schema @link(...)` emission (useful in hybrid
    /// subgraphs where an SDL file already carries the `@link` directive).
    pub fn disable_federation_link(&mut self) {
        self.federation_link = federation_link_transition(
            self.federation_link,
            FederationLinkEvent::DisableFederationLink,
        );
    }

    fn insert_object_ast(
        &mut self,
        name: CompactStr,
        mut obj: ast::ObjectTypeDefinition,
        record_base_fed: impl FnOnce(&mut Self),
    ) {
        use std::collections::hash_map::Entry;
        let phase = self.type_phase(name.as_str());
        let (_next, effect) = type_transition(phase, TypeEvent::RegisterObject);
        match effect {
            TypeEffect::InsertObject => {
                record_base_fed(self);
                let def_idx = self.definitions.len();
                self.definitions
                    .push(ast::Definition::Type(ast::TypeDefinition::Object(obj)));
                match self.types.entry(name) {
                    Entry::Occupied(mut o) => {
                        *o.get_mut() = TypeEntry::DefinedObject { def_idx };
                    }
                    Entry::Vacant(v) => {
                        v.insert(TypeEntry::DefinedObject { def_idx });
                    }
                }
            }
            TypeEffect::InsertObjectWithPending => {
                record_base_fed(self);
                let def_idx = self.definitions.len();
                let prev = self
                    .types
                    .insert(name, TypeEntry::DefinedObject { def_idx });
                if let Some(TypeEntry::Pending { augmentation, .. }) = prev {
                    for imp in &augmentation.fed_imports {
                        push_unique_fed(&mut self.federation_imports, imp.as_str());
                    }
                    augmentation.apply_to_ast(&mut obj);
                }
                self.definitions
                    .push(ast::Definition::Type(ast::TypeDefinition::Object(obj)));
            }
            TypeEffect::Ignore => {}
            other => unreachable!("unexpected effect for RegisterObject: {other:?}"),
        }
    }

    fn register_non_object_type(
        &mut self,
        name: CompactStr,
        record_fed: impl FnOnce(&mut Self),
        build_def: impl FnOnce() -> ast::Definition,
    ) {
        use std::collections::hash_map::Entry;
        let phase = self.type_phase(name.as_str());
        let (_next, effect) = type_transition(phase, TypeEvent::RegisterNonObject);
        match effect {
            TypeEffect::InsertNonObject | TypeEffect::InsertNonObjectDiscardPending => {
                record_fed(self);
                self.definitions.push(build_def());
                match self.types.entry(name) {
                    Entry::Occupied(mut o) => {
                        *o.get_mut() = TypeEntry::DefinedNonObject;
                    }
                    Entry::Vacant(v) => {
                        v.insert(TypeEntry::DefinedNonObject);
                    }
                }
            }
            TypeEffect::Ignore => {}
            other => unreachable!("unexpected effect for RegisterNonObject: {other:?}"),
        }
    }

    /// Register a GraphQL object type definition.
    pub fn register_object(&mut self, meta: ObjectMeta) {
        let mut fed = Vec::new();
        collect_directive_fed_imports(&meta.directives, &mut fed);
        collect_field_fed_imports(&meta.fields, &mut fed);
        let fed_refs: Vec<&str> = fed.iter().map(CompactStr::as_str).collect();
        let interfaces = meta.implements.iter().map(|i| ast_name(i)).collect();
        let directives = meta
            .directives
            .into_iter()
            .map(DirectiveMeta::into_ast)
            .collect();
        let fields = meta.fields.into_iter().map(FieldMeta::into_ast).collect();
        self.__register_object_ast(
            &meta.name,
            meta.description.as_deref(),
            interfaces,
            directives,
            fields,
            &fed_refs,
        );
    }

    /// Direct-AST object registration used by macro expansions (zero intermediate
    /// `*Meta` or `String` allocations).
    #[doc(hidden)]
    pub fn __register_object_ast(
        &mut self,
        name: &str,
        description: Option<&str>,
        mut interfaces: Vec<ast::Name>,
        directives: Vec<ast::Directive>,
        fields: Vec<ast::FieldDefinition>,
        fed_imports: &[&str],
    ) {
        if interfaces.len() > 1 {
            let mut dedup = Vec::with_capacity(interfaces.len());
            for iface in interfaces {
                if !dedup
                    .iter()
                    .any(|e: &ast::Name| e.as_str() == iface.as_str())
                {
                    dedup.push(iface);
                }
            }
            interfaces = dedup;
        }
        let key = CompactStr::new(name);
        let obj = ast::ObjectTypeDefinition {
            description: ast_description(description),
            name: ast_name(name),
            interfaces,
            directives,
            fields,
            span: Span::default(),
        };
        self.insert_object_ast(key, obj, |reg| {
            reg.record_federation_imports_slice(fed_imports);
        });
    }

    /// Compact direct-AST registration for an unadorned object type (no
    /// description, interfaces, directives, or federation imports).
    #[doc(hidden)]
    #[inline]
    pub fn __register_plain_object_ast(&mut self, name: &str, fields: Vec<ast::FieldDefinition>) {
        self.__register_object_ast(name, None, Vec::new(), Vec::new(), fields, &[]);
    }

    fn apply_augmentation(&mut self, type_name: &str, aug: ObjectAugmentation) {
        if aug.is_empty() {
            return;
        }
        let phase = self.type_phase(type_name);
        let (_next, effect) = type_transition(phase, TypeEvent::AugmentObject);
        match effect {
            TypeEffect::QueuePending => {
                let order = self.next_pending_order;
                self.next_pending_order += 1;
                let seen = phase.is_seen();
                self.types.insert(
                    CompactStr::new(type_name),
                    TypeEntry::Pending {
                        seen,
                        order,
                        augmentation: aug,
                    },
                );
            }
            TypeEffect::AppendPending => {
                if let Some(TypeEntry::Pending { augmentation, .. }) = self.types.get_mut(type_name)
                {
                    augmentation.extend(aug);
                } else {
                    unreachable!("AppendPending only from PendingUnseen or PendingSeen");
                }
            }
            TypeEffect::ApplyAugmentationInPlace => {
                for imp in &aug.fed_imports {
                    push_unique_fed(&mut self.federation_imports, imp.as_str());
                }
                if let Some(&TypeEntry::DefinedObject { def_idx }) = self.types.get(type_name)
                    && let ast::Definition::Type(ast::TypeDefinition::Object(obj)) =
                        &mut self.definitions[def_idx]
                {
                    aug.apply_to_ast(obj);
                } else {
                    unreachable!("ApplyAugmentationInPlace requires DefinedObject");
                }
            }
            TypeEffect::Ignore => {}
            other => unreachable!("unexpected effect for AugmentObject: {other:?}"),
        }
    }

    /// Merge computed fields, directives, and implemented interfaces into an
    /// existing (or soon-to-be-registered) object type definition.
    ///
    /// Used by `#[object(complex)]` so computed fields live directly inside
    /// `type Product { ... }` rather than in a separate `extend type`.
    /// If `type_name` is never defined as a code-first object (for example an
    /// SDL-defined external object in a hybrid subgraph), pending augmentations
    /// are emitted as an `extend type` definition during finalization.
    pub fn augment_object(
        &mut self,
        type_name: &str,
        fields: Vec<FieldMeta>,
        directives: Vec<DirectiveMeta>,
        implements: Vec<String>,
    ) {
        if fields.is_empty() && directives.is_empty() && implements.is_empty() {
            return;
        }
        let mut fed = Vec::new();
        collect_directive_fed_imports(&directives, &mut fed);
        collect_field_fed_imports(&fields, &mut fed);
        let fed_refs: Vec<&str> = fed.iter().map(CompactStr::as_str).collect();
        self.__augment_object_ast(
            type_name,
            fields.into_iter().map(FieldMeta::into_ast).collect(),
            directives
                .into_iter()
                .map(DirectiveMeta::into_ast)
                .collect(),
            implements.into_iter().map(|i| ast_name(&i)).collect(),
            &fed_refs,
        );
    }

    /// Direct-AST object augmentation used by `#[object(complex)]` and
    /// `#[object(extends)]`.
    #[doc(hidden)]
    pub fn __augment_object_ast(
        &mut self,
        type_name: &str,
        fields: Vec<ast::FieldDefinition>,
        directives: Vec<ast::Directive>,
        mut implements: Vec<ast::Name>,
        fed_imports: &[&str],
    ) {
        if fields.is_empty() && directives.is_empty() && implements.is_empty() {
            return;
        }
        if implements.len() > 1 {
            let mut dedup = Vec::with_capacity(implements.len());
            for iface in implements {
                if !dedup
                    .iter()
                    .any(|e: &ast::Name| e.as_str() == iface.as_str())
                {
                    dedup.push(iface);
                }
            }
            implements = dedup;
        }
        let fed = fed_imports.iter().map(|&s| CompactStr::new(s)).collect();
        self.apply_augmentation(
            type_name,
            ObjectAugmentation {
                fields,
                directives,
                implements,
                fed_imports: fed,
            },
        );
    }

    /// Direct string interface-impl registration used by `#[derive(Interface)]`
    /// (zero `Vec` or `String` allocation when `object_name` is already defined).
    #[doc(hidden)]
    pub fn __add_interface_impl_str(&mut self, object_name: &str, interface_name: &str) {
        if let Some(&TypeEntry::DefinedObject { def_idx }) = self.types.get(object_name)
            && let ast::Definition::Type(ast::TypeDefinition::Object(obj)) =
                &mut self.definitions[def_idx]
        {
            if !obj.interfaces.iter().any(|n| n.as_str() == interface_name) {
                obj.interfaces.push(ast_name(interface_name));
            }
            return;
        }
        self.apply_augmentation(
            object_name,
            ObjectAugmentation {
                fields: Vec::new(),
                directives: Vec::new(),
                implements: vec![ast_name(interface_name)],
                fed_imports: Vec::new(),
            },
        );
    }

    /// Record that `object_name` implements `interface_name`.
    pub fn add_interface_impl(
        &mut self,
        object_name: impl Into<String>,
        interface_name: impl Into<String>,
    ) {
        let object_name = object_name.into();
        let interface_name = interface_name.into();
        self.__add_interface_impl_str(&object_name, &interface_name);
    }

    /// Register an `extend type Name { ... }` extension (for hybrid subgraphs).
    pub fn register_object_extension(&mut self, meta: ObjectExtensionMeta) {
        self.record_directives(&meta.directives);
        self.record_field_directives(&meta.fields);

        self.definitions
            .push(ast::Definition::TypeExtension(ast::TypeExtension::Object(
                ast::ObjectTypeExtension {
                    name: ast_name(&meta.name),
                    interfaces: meta.implements.iter().map(|i| ast_name(i)).collect(),
                    directives: meta
                        .directives
                        .into_iter()
                        .map(DirectiveMeta::into_ast)
                        .collect(),
                    fields: meta.fields.into_iter().map(FieldMeta::into_ast).collect(),
                    span: Span::default(),
                },
            )));
    }

    /// Register a GraphQL `input` object type definition.
    pub fn register_input_object(&mut self, meta: InputObjectMeta) {
        let mut fed = Vec::new();
        collect_directive_fed_imports(&meta.directives, &mut fed);
        for f in &meta.fields {
            collect_directive_fed_imports(&f.directives, &mut fed);
        }
        let fed_refs: Vec<&str> = fed.iter().map(CompactStr::as_str).collect();
        let directives = meta
            .directives
            .into_iter()
            .map(DirectiveMeta::into_ast)
            .collect();
        let fields = meta
            .fields
            .into_iter()
            .map(InputValueMeta::into_ast)
            .collect();
        self.__register_input_object_ast(
            &meta.name,
            meta.description.as_deref(),
            directives,
            fields,
            &fed_refs,
        );
    }

    /// Direct-AST input object registration used by `#[derive(InputObject)]`.
    #[doc(hidden)]
    pub fn __register_input_object_ast(
        &mut self,
        name: &str,
        description: Option<&str>,
        directives: Vec<ast::Directive>,
        fields: Vec<ast::InputValueDefinition>,
        fed_imports: &[&str],
    ) {
        let key = CompactStr::new(name);
        self.register_non_object_type(
            key,
            |reg| reg.record_federation_imports_slice(fed_imports),
            move || {
                ast::Definition::Type(ast::TypeDefinition::InputObject(
                    ast::InputObjectTypeDefinition {
                        description: ast_description(description),
                        name: ast_name(name),
                        directives,
                        fields,
                        span: Span::default(),
                    },
                ))
            },
        );
    }

    /// Compact direct-AST registration for an unadorned input object.
    #[doc(hidden)]
    #[inline]
    pub fn __register_plain_input_object_ast(
        &mut self,
        name: &str,
        fields: Vec<ast::InputValueDefinition>,
    ) {
        self.__register_input_object_ast(name, None, Vec::new(), fields, &[]);
    }

    /// Register a GraphQL `enum` type definition.
    pub fn register_enum(&mut self, meta: EnumMeta) {
        let mut fed = Vec::new();
        collect_directive_fed_imports(&meta.directives, &mut fed);
        for v in &meta.values {
            collect_directive_fed_imports(&v.directives, &mut fed);
        }
        let fed_refs: Vec<&str> = fed.iter().map(CompactStr::as_str).collect();
        let directives = meta
            .directives
            .into_iter()
            .map(DirectiveMeta::into_ast)
            .collect();
        let values = meta
            .values
            .into_iter()
            .map(EnumValueMeta::into_ast)
            .collect();
        self.__register_enum_ast(
            &meta.name,
            meta.description.as_deref(),
            directives,
            values,
            &fed_refs,
        );
    }

    /// Direct-AST enum registration used by `#[derive(Enum)]`.
    #[doc(hidden)]
    pub fn __register_enum_ast(
        &mut self,
        name: &str,
        description: Option<&str>,
        directives: Vec<ast::Directive>,
        values: Vec<ast::EnumValueDefinition>,
        fed_imports: &[&str],
    ) {
        let key = CompactStr::new(name);
        self.register_non_object_type(
            key,
            |reg| reg.record_federation_imports_slice(fed_imports),
            move || {
                ast::Definition::Type(ast::TypeDefinition::Enum(ast::EnumTypeDefinition {
                    description: ast_description(description),
                    name: ast_name(name),
                    directives,
                    values,
                    span: Span::default(),
                }))
            },
        );
    }

    /// Compact direct-AST registration for an unadorned enum.
    #[doc(hidden)]
    #[inline]
    pub fn __register_plain_enum_ast(&mut self, name: &str, values: Vec<ast::EnumValueDefinition>) {
        self.__register_enum_ast(name, None, Vec::new(), values, &[]);
    }

    /// Register a GraphQL `union` type definition.
    pub fn register_union(&mut self, meta: UnionMeta) {
        let mut fed = Vec::new();
        collect_directive_fed_imports(&meta.directives, &mut fed);
        let fed_refs: Vec<&str> = fed.iter().map(CompactStr::as_str).collect();
        let directives = meta
            .directives
            .into_iter()
            .map(DirectiveMeta::into_ast)
            .collect();
        let members = meta.members.iter().map(|m| ast_name(m)).collect();
        self.__register_union_ast(
            &meta.name,
            meta.description.as_deref(),
            directives,
            members,
            &fed_refs,
        );
    }

    /// Direct-AST union registration used by `#[derive(Union)]`.
    #[doc(hidden)]
    pub fn __register_union_ast(
        &mut self,
        name: &str,
        description: Option<&str>,
        directives: Vec<ast::Directive>,
        member_types: Vec<ast::Name>,
        fed_imports: &[&str],
    ) {
        let key = CompactStr::new(name);
        self.register_non_object_type(
            key,
            |reg| reg.record_federation_imports_slice(fed_imports),
            move || {
                ast::Definition::Type(ast::TypeDefinition::Union(ast::UnionTypeDefinition {
                    description: ast_description(description),
                    name: ast_name(name),
                    directives,
                    member_types,
                    span: Span::default(),
                }))
            },
        );
    }

    /// Compact direct-AST registration for an unadorned union.
    #[doc(hidden)]
    #[inline]
    pub fn __register_plain_union_ast(&mut self, name: &str, member_types: Vec<ast::Name>) {
        self.__register_union_ast(name, None, Vec::new(), member_types, &[]);
    }

    /// Register a GraphQL `interface` type definition.
    pub fn register_interface(&mut self, meta: InterfaceMeta) {
        let mut fed = Vec::new();
        collect_directive_fed_imports(&meta.directives, &mut fed);
        collect_field_fed_imports(&meta.fields, &mut fed);
        let fed_refs: Vec<&str> = fed.iter().map(CompactStr::as_str).collect();
        let interfaces = meta.implements.iter().map(|i| ast_name(i)).collect();
        let directives = meta
            .directives
            .into_iter()
            .map(DirectiveMeta::into_ast)
            .collect();
        let fields = meta.fields.into_iter().map(FieldMeta::into_ast).collect();
        self.__register_interface_ast(
            &meta.name,
            meta.description.as_deref(),
            interfaces,
            directives,
            fields,
            &fed_refs,
        );
    }

    /// Direct-AST interface registration used by `#[derive(Interface)]`.
    #[doc(hidden)]
    pub fn __register_interface_ast(
        &mut self,
        name: &str,
        description: Option<&str>,
        interfaces: Vec<ast::Name>,
        directives: Vec<ast::Directive>,
        fields: Vec<ast::FieldDefinition>,
        fed_imports: &[&str],
    ) {
        let key = CompactStr::new(name);
        self.register_non_object_type(
            key,
            |reg| reg.record_federation_imports_slice(fed_imports),
            move || {
                ast::Definition::Type(ast::TypeDefinition::Interface(
                    ast::InterfaceTypeDefinition {
                        description: ast_description(description),
                        name: ast_name(name),
                        interfaces,
                        directives,
                        fields,
                        span: Span::default(),
                    },
                ))
            },
        );
    }

    /// Register a custom GraphQL `scalar` type definition.
    pub fn register_scalar(&mut self, meta: ScalarMeta) {
        let mut fed = Vec::new();
        collect_directive_fed_imports(&meta.directives, &mut fed);
        let fed_refs: Vec<&str> = fed.iter().map(CompactStr::as_str).collect();
        let directives = meta
            .directives
            .into_iter()
            .map(DirectiveMeta::into_ast)
            .collect();
        self.__register_scalar_ast(
            &meta.name,
            meta.description.as_deref(),
            directives,
            &fed_refs,
        );
    }

    /// Direct-AST scalar registration used by `#[derive(Scalar)]`.
    #[doc(hidden)]
    pub fn __register_scalar_ast(
        &mut self,
        name: &str,
        description: Option<&str>,
        directives: Vec<ast::Directive>,
        fed_imports: &[&str],
    ) {
        let key = CompactStr::new(name);
        self.register_non_object_type(
            key,
            |reg| reg.record_federation_imports_slice(fed_imports),
            move || {
                ast::Definition::Type(ast::TypeDefinition::Scalar(ast::ScalarTypeDefinition {
                    description: ast_description(description),
                    name: ast_name(name),
                    directives,
                    span: Span::default(),
                }))
            },
        );
    }

    /// Compact direct-AST registration for an unadorned scalar.
    #[doc(hidden)]
    #[inline]
    pub fn __register_plain_scalar_ast(&mut self, name: &str) {
        self.__register_scalar_ast(name, None, Vec::new(), &[]);
    }

    /// Add an arbitrary AST definition (for example a custom `directive @auth ...`
    /// definition).
    ///
    /// Type definitions added through this escape hatch participate in the
    /// same per-type lifecycle as `register_*` (deduplication, `has_type`, and
    /// object augmentation merging).
    pub fn add_definition(&mut self, def: ast::Definition) {
        match def {
            ast::Definition::Type(ast::TypeDefinition::Object(obj)) => {
                let name = obj.name.value.clone();
                self.insert_object_ast(name, obj, |_| {});
            }
            ast::Definition::Type(other) => {
                let name = other.name().value.clone();
                self.register_non_object_type(name, |_| {}, move || ast::Definition::Type(other));
            }
            other => {
                self.definitions.push(other);
            }
        }
    }

    /// Queue a [`ServerBuilder`] registration (resolver, entity, scalar, etc.).
    pub fn add_registration(&mut self, registration: impl Registration + 'static) {
        self.registrations
            .push(Box::new(move |b| registration.register(b)));
    }

    fn flush_pending_augmentations(&mut self) {
        let mut pending_to_flush: Vec<(usize, CompactStr, ObjectAugmentation)> = Vec::new();
        for (name, entry) in self.types.drain() {
            let phase = TypeEntry::phase(Some(&entry));
            let (_next, effect) = type_transition(phase, TypeEvent::Finalize);
            match effect {
                TypeEffect::FlushPendingAsExtension => {
                    if let TypeEntry::Pending {
                        order,
                        augmentation,
                        ..
                    } = entry
                    {
                        pending_to_flush.push((order, name, augmentation));
                    } else {
                        unreachable!("FlushPendingAsExtension only from Pending");
                    }
                }
                TypeEffect::NoOp => {}
                other => unreachable!("unexpected effect for Finalize: {other:?}"),
            }
        }
        pending_to_flush.sort_by_key(|(order, _, _)| *order);
        for (_, name, aug) in pending_to_flush {
            for imp in &aug.fed_imports {
                push_unique_fed(&mut self.federation_imports, imp.as_str());
            }
            self.definitions.push(aug.into_extension_ast(name.as_str()));
        }
    }

    /// Finalize the registry into a type-system [`ast::Document`] and its
    /// queued [`ServerBuilder`] registrations.
    pub fn into_parts(mut self) -> (ast::Document, Vec<BuilderStep>) {
        // Check default root presence before draining `self.types`.
        let has_default_query = self.has_object("Query");
        let has_default_mutation = self.has_object("Mutation");
        let has_default_subscription = self.has_object("Subscription");

        // Flush any remaining pending augmentations (e.g. for SDL-defined
        // external types in a hybrid subgraph) as `extend type` definitions
        // in deterministic insertion order, recording their federation imports
        // before emitting `@link`.
        self.flush_pending_augmentations();

        let mut definitions = Vec::with_capacity(self.definitions.len() + 2);

        // Emit `extend schema @link(...)` according to the explicit mode.
        if let Some(version) =
            federation_link_emission(self.federation_link, !self.federation_imports.is_empty())
        {
            let span = Span::default();
            let mut args = Vec::with_capacity(1 + usize::from(!self.federation_imports.is_empty()));
            args.push(ast::Argument {
                name: ast_name("url"),
                value: ast_str(version.url()),
                span,
            });
            if !self.federation_imports.is_empty() {
                let items = self
                    .federation_imports
                    .iter()
                    .map(|imp| ast_str(imp.as_str()))
                    .collect();
                args.push(ast::Argument {
                    name: ast_name("import"),
                    value: ast::Value::new(ast::ValueKind::List(items), span),
                    span,
                });
            }
            definitions.push(ast::Definition::SchemaExtension(ast::SchemaExtension {
                directives: vec![ast::Directive {
                    name: ast_name("link"),
                    arguments: args,
                    span,
                }],
                root_operation_types: Vec::new(),
                span,
            }));
        }

        // Emit `schema { ... }` when any root operation uses a non-default name,
        // preserving any registered default-named root objects alongside custom roots.
        if let SchemaRootEmission::Emit {
            include_query,
            include_mutation,
            include_subscription,
        } = schema_root_emission(
            RootSlot::classify(self.query_type.as_deref(), "Query"),
            RootSlot::classify(self.mutation_type.as_deref(), "Mutation"),
            RootSlot::classify(self.subscription_type.as_deref(), "Subscription"),
            has_default_query,
            has_default_mutation,
            has_default_subscription,
        ) {
            let mut roots = Vec::with_capacity(3);
            if include_query {
                let name = self.query_type.as_deref().unwrap_or("Query");
                roots.push(ast::RootOperationTypeDefinition {
                    operation_type: OperationType::Query,
                    type_name: ast_name(name),
                    span: Span::default(),
                });
            }
            if include_mutation {
                let name = self.mutation_type.as_deref().unwrap_or("Mutation");
                roots.push(ast::RootOperationTypeDefinition {
                    operation_type: OperationType::Mutation,
                    type_name: ast_name(name),
                    span: Span::default(),
                });
            }
            if include_subscription {
                let name = self.subscription_type.as_deref().unwrap_or("Subscription");
                roots.push(ast::RootOperationTypeDefinition {
                    operation_type: OperationType::Subscription,
                    type_name: ast_name(name),
                    span: Span::default(),
                });
            }
            definitions.push(ast::Definition::Schema(ast::SchemaDefinition {
                description: None,
                directives: Vec::new(),
                root_operation_types: roots,
                span: Span::default(),
            }));
        }

        definitions.extend(self.definitions);

        let doc = ast::Document {
            definitions,
            span: Span::default(),
        };
        (doc, self.registrations)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Copy, Debug)]
    enum StepOp {
        BeginType,
        RegisterObject,
        AugmentPlain,
        AugmentFed,
        RegisterEnum,
        AddRawObject,
        RegisterExt,
    }

    const ALL_OPS: [StepOp; 7] = [
        StepOp::BeginType,
        StepOp::RegisterObject,
        StepOp::AugmentPlain,
        StepOp::AugmentFed,
        StepOp::RegisterEnum,
        StepOp::AddRawObject,
        StepOp::RegisterExt,
    ];

    struct ModelOracle {
        phase: TypePhase,
        submitted_aug_fields: usize,
        expected_fed_emitted: bool,
        pending_has_fed: bool,
    }

    fn apply_step(reg: &mut TypeRegistry, oracle: &mut ModelOracle, step_idx: usize, op: StepOp) {
        match op {
            StepOp::BeginType => {
                let (next, eff) = type_transition(oracle.phase, TypeEvent::BeginType);
                let got = reg.begin_type("T");
                assert_eq!(got, eff == TypeEffect::BeginAccepted);
                oracle.phase = next;
            }
            StepOp::RegisterObject => {
                let (next, eff) = type_transition(oracle.phase, TypeEvent::RegisterObject);
                reg.register_object(ObjectMeta::new("T").field(FieldMeta::new(
                    format!("base_{step_idx}"),
                    TypeRef::non_null(TypeRef::named("ID")),
                )));
                if eff == TypeEffect::InsertObjectWithPending {
                    oracle.expected_fed_emitted |= oracle.pending_has_fed;
                    oracle.pending_has_fed = false;
                }
                oracle.phase = next;
            }
            StepOp::AddRawObject => {
                let (next, eff) = type_transition(oracle.phase, TypeEvent::RegisterObject);
                let raw =
                    ast::Definition::Type(ast::TypeDefinition::Object(ast::ObjectTypeDefinition {
                        description: None,
                        name: ast_name("T"),
                        interfaces: Vec::new(),
                        directives: Vec::new(),
                        fields: vec![
                            FieldMeta::new(
                                format!("raw_{step_idx}"),
                                TypeRef::non_null(TypeRef::named("ID")),
                            )
                            .into_ast(),
                        ],
                        span: Span::default(),
                    }));
                reg.add_definition(raw);
                if eff == TypeEffect::InsertObjectWithPending {
                    oracle.expected_fed_emitted |= oracle.pending_has_fed;
                    oracle.pending_has_fed = false;
                }
                oracle.phase = next;
            }
            StepOp::AugmentPlain | StepOp::AugmentFed => {
                let has_fed = matches!(op, StepOp::AugmentFed);
                let (next, eff) = type_transition(oracle.phase, TypeEvent::AugmentObject);
                let mut field = FieldMeta::new(
                    format!("aug_{step_idx}"),
                    TypeRef::non_null(TypeRef::named("String")),
                );
                if has_fed {
                    field = field.directive(DirectiveMeta::shareable());
                }
                reg.augment_object("T", vec![field], Vec::new(), Vec::new());
                match eff {
                    TypeEffect::QueuePending | TypeEffect::AppendPending => {
                        oracle.submitted_aug_fields += 1;
                        oracle.pending_has_fed |= has_fed;
                    }
                    TypeEffect::ApplyAugmentationInPlace => {
                        oracle.submitted_aug_fields += 1;
                        oracle.expected_fed_emitted |= has_fed;
                    }
                    TypeEffect::Ignore => {}
                    other => unreachable!("{other:?}"),
                }
                oracle.phase = next;
            }
            StepOp::RegisterEnum => {
                let (next, eff) = type_transition(oracle.phase, TypeEvent::RegisterNonObject);
                reg.register_enum(EnumMeta::new("T").value(EnumValueMeta::new("V")));
                if eff == TypeEffect::InsertNonObjectDiscardPending {
                    oracle.pending_has_fed = false;
                }
                oracle.phase = next;
            }
            StepOp::RegisterExt => {
                reg.register_object_extension(ObjectExtensionMeta::new("T").field(FieldMeta::new(
                    format!("ext_{step_idx}"),
                    TypeRef::non_null(TypeRef::named("Int")),
                )));
            }
        }
    }

    fn assert_final_doc(doc: &ast::Document, oracle: &ModelOracle, ops: &[StepOp]) {
        // R-2: At most one TypeDefinition named "T".
        let def_count = doc
            .definitions
            .iter()
            .filter(|d| matches!(d, ast::Definition::Type(td) if td.name().as_str() == "T"))
            .count();
        let expected_def_count = usize::from(matches!(
            oracle.phase,
            TypePhase::DefinedObject | TypePhase::DefinedNonObject
        ));
        assert_eq!(
            def_count, expected_def_count,
            "def count mismatch for {ops:?}"
        );

        // R-3a & R-3b: All submitted aug_* fields emitted for non-conflicting types.
        let mut emitted_aug_fields = 0usize;
        let mut emitted_shareable_directive = false;
        for def in &doc.definitions {
            let fields: Option<&[ast::FieldDefinition]> = match def {
                ast::Definition::Type(ast::TypeDefinition::Object(o)) if o.name.as_str() == "T" => {
                    Some(&o.fields)
                }
                ast::Definition::TypeExtension(ast::TypeExtension::Object(e))
                    if e.name.as_str() == "T" =>
                {
                    Some(&e.fields)
                }
                _ => None,
            };
            if let Some(fields) = fields {
                for f in fields {
                    if f.name.as_str().starts_with("aug_") {
                        emitted_aug_fields += 1;
                    }
                    if f.directives.iter().any(|d| d.name.as_str() == "shareable") {
                        emitted_shareable_directive = true;
                    }
                }
            }
        }
        if oracle.phase == TypePhase::DefinedNonObject {
            assert_eq!(
                emitted_aug_fields, 0,
                "non-object must not emit object augmentations for {ops:?}"
            );
        } else {
            assert_eq!(
                emitted_aug_fields, oracle.submitted_aug_fields,
                "augmentation count mismatch for {ops:?}"
            );
        }

        // R-4: @link emitted iff expected_fed_emitted == emitted_shareable_directive.
        let has_link = doc
            .definitions
            .iter()
            .any(|d| matches!(d, ast::Definition::SchemaExtension(_)));
        assert_eq!(
            emitted_shareable_directive, oracle.expected_fed_emitted,
            "shareable directive mismatch for {ops:?}"
        );
        assert_eq!(
            has_link, oracle.expected_fed_emitted,
            "@link emission mismatch for {ops:?}"
        );
    }

    fn check_sequence(ops: &[StepOp]) {
        let mut reg = TypeRegistry::new();
        let mut oracle = ModelOracle {
            phase: TypePhase::Absent,
            submitted_aug_fields: 0,
            expected_fed_emitted: false,
            pending_has_fed: false,
        };

        for (step_idx, &op) in ops.iter().enumerate() {
            apply_step(&mut reg, &mut oracle, step_idx, op);
            assert_eq!(
                reg.type_phase("T"),
                oracle.phase,
                "phase mismatch for {ops:?}"
            );
            assert_eq!(
                reg.has_type("T"),
                oracle.phase.is_seen(),
                "has_type mismatch for {ops:?}"
            );
        }

        let (_, fin_eff) = type_transition(oracle.phase, TypeEvent::Finalize);
        if fin_eff == TypeEffect::FlushPendingAsExtension {
            oracle.expected_fed_emitted |= oracle.pending_has_fed;
        }

        let (doc, _) = reg.into_parts();
        assert_final_doc(&doc, &oracle, ops);
    }

    /// Drives the real `TypeRegistry` through every sequence of up to 4
    /// operations and verifies it conforms to
    /// `crates/artemis-code-first/spec/TypeRegistration.tla`.
    #[test]
    fn type_registry_conforms_to_spec() {
        let mut seq = Vec::with_capacity(4);
        check_sequence(&seq);
        for &a in &ALL_OPS {
            seq.push(a);
            check_sequence(&seq);
            for &b in &ALL_OPS {
                seq.push(b);
                check_sequence(&seq);
                for &c in &ALL_OPS {
                    seq.push(c);
                    check_sequence(&seq);
                    for &d in &ALL_OPS {
                        seq.push(d);
                        check_sequence(&seq);
                        seq.pop();
                    }
                    seq.pop();
                }
                seq.pop();
            }
            seq.pop();
        }
    }

    /// Exhaustive table-driven agreement test pinning `schema_root_emission` to
    /// `crates/artemis-code-first/spec/SchemaEmission.tla` across all 216
    /// `(RootSlot^3 x bool^3)` inputs and verifying real
    /// `TypeRegistry::into_parts` emission on all 216 cases.
    #[test]
    fn schema_root_emission_agrees_with_spec() {
        let slots = [RootSlot::Unset, RootSlot::Default, RootSlot::Custom];
        for q in slots {
            for m in slots {
                for s in slots {
                    for has_q in [false, true] {
                        for has_m in [false, true] {
                            for has_s in [false, true] {
                                let d = schema_root_emission(q, m, s, has_q, has_m, has_s);
                                let needs = matches!(q, RootSlot::Custom)
                                    || matches!(m, RootSlot::Custom)
                                    || matches!(s, RootSlot::Custom);
                                let expected = if needs {
                                    SchemaRootEmission::Emit {
                                        include_query: q != RootSlot::Unset || has_q,
                                        include_mutation: m != RootSlot::Unset || has_m,
                                        include_subscription: s != RootSlot::Unset || has_s,
                                    }
                                } else {
                                    SchemaRootEmission::Omit
                                };
                                assert_eq!(d, expected);

                                // Drive the real TypeRegistry through this exact combination.
                                let mut reg = TypeRegistry::new();
                                match q {
                                    RootSlot::Unset => {}
                                    RootSlot::Default => reg.set_query_type("Query"),
                                    RootSlot::Custom => reg.set_query_type("AppQuery"),
                                }
                                match m {
                                    RootSlot::Unset => {}
                                    RootSlot::Default => reg.set_mutation_type("Mutation"),
                                    RootSlot::Custom => reg.set_mutation_type("AppMutation"),
                                }
                                match s {
                                    RootSlot::Unset => {}
                                    RootSlot::Default => reg.set_subscription_type("Subscription"),
                                    RootSlot::Custom => {
                                        reg.set_subscription_type("AppSubscription");
                                    }
                                }
                                if has_q {
                                    reg.register_object(ObjectMeta::new("Query"));
                                }
                                if has_m {
                                    reg.register_object(ObjectMeta::new("Mutation"));
                                }
                                if has_s {
                                    reg.register_object(ObjectMeta::new("Subscription"));
                                }

                                let (doc, _) = reg.into_parts();
                                let schema_def = doc.definitions.iter().find_map(|def| match def {
                                    ast::Definition::Schema(sd) => Some(sd),
                                    _ => None,
                                });
                                match d {
                                    SchemaRootEmission::Omit => assert!(schema_def.is_none()),
                                    SchemaRootEmission::Emit {
                                        include_query,
                                        include_mutation,
                                        include_subscription,
                                    } => {
                                        let sd = schema_def.expect("expected schema block");
                                        let has_op = |op: OperationType| {
                                            sd.root_operation_types
                                                .iter()
                                                .any(|r| r.operation_type == op)
                                        };
                                        assert_eq!(has_op(OperationType::Query), include_query);
                                        assert_eq!(
                                            has_op(OperationType::Mutation),
                                            include_mutation
                                        );
                                        assert_eq!(
                                            has_op(OperationType::Subscription),
                                            include_subscription
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
