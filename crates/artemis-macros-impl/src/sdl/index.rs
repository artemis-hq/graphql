//! Parsed SDL index: types, fields, arguments, enum values, root operation
//! resolution, and Apollo Federation directive resolution (`@link` aliases,
//! namespace prefixes, `resolvable: false`, and `@external`).

use std::collections::{HashMap, HashSet};
use std::fmt;

use artemis_parser::{self as ast, CompactStr};

/// The kind of a named type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// `type`.
    Object,
    /// `interface`.
    Interface,
    /// `union`.
    Union,
    /// `scalar` (built-in or custom).
    Scalar,
    /// `enum`.
    Enum,
    /// `input`.
    InputObject,
}

impl Kind {
    /// "an object type", "an enum", ...
    pub const fn describe(self) -> &'static str {
        match self {
            Self::Object => "an object type",
            Self::Interface => "an interface",
            Self::Union => "a union",
            Self::Scalar => "a scalar",
            Self::Enum => "an enum",
            Self::InputObject => "an input object type",
        }
    }
}

/// A GraphQL type reference (`[Product!]!`), wrapping the parsed AST node
/// directly so indexing moves it without re-allocating boxes or strings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeRef(ast::Type);

impl TypeRef {
    #[inline]
    pub(crate) const fn from_ast(ty: ast::Type) -> Self {
        Self(ty)
    }

    #[inline]
    pub(crate) const fn as_ast(&self) -> &ast::Type {
        &self.0
    }

    /// The innermost named type.
    pub fn named(&self) -> &str {
        self.0.type_name().as_str()
    }

    /// Whether the type is non-null at the top level.
    pub const fn is_non_null(&self) -> bool {
        self.0.is_non_null()
    }

    /// The item type of a list type (`[T]`, `[T]!`), `None` if it is not a
    /// list.
    pub(crate) fn list_item_ast(&self) -> Option<&ast::Type> {
        self.0.list_item()
    }
}

impl fmt::Display for TypeRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// An argument or input field.
#[derive(Debug, Clone)]
pub struct InputInfo {
    /// Its name.
    pub name: CompactStr,
    /// Its type.
    pub ty: TypeRef,
    /// Whether it declares a default value.
    pub has_default: bool,
}

impl InputInfo {
    fn from_ast(v: ast::InputValueDefinition) -> Self {
        Self {
            name: v.name.value,
            ty: TypeRef::from_ast(v.ty),
            has_default: v.default_value.is_some(),
        }
    }

    /// Non-null without a default: callers must provide it.
    pub const fn is_required(&self) -> bool {
        self.ty.is_non_null() && !self.has_default
    }
}

/// An object or interface field.
#[derive(Debug, Clone)]
pub struct FieldInfo {
    /// Its name.
    pub name: CompactStr,
    /// Its arguments.
    pub args: Vec<InputInfo>,
    /// Its type.
    pub ty: TypeRef,
    /// Whether the field carries `@external` (federation).
    pub is_external: bool,
}

/// A named type.
#[derive(Debug, Clone)]
pub struct TypeInfo {
    /// Its kind.
    pub kind: Kind,
    /// Fields of an object or interface.
    pub fields: Vec<FieldInfo>,
    /// Fields of an input object.
    pub input_fields: Vec<InputInfo>,
    /// Values of an enum.
    pub values: Vec<CompactStr>,
    /// Member object types of a union.
    pub members: Vec<CompactStr>,
    /// Interfaces implemented by an object or interface (`implements A & B`).
    pub interfaces: Vec<CompactStr>,
    /// Whether it carries a resolvable federation `@key`.
    pub has_key: bool,
    /// Top-level field names of each resolvable `@key(fields: "...")` directive.
    pub keys: Vec<Vec<CompactStr>>,
}

impl TypeInfo {
    const fn new(kind: Kind) -> Self {
        Self {
            kind,
            fields: Vec::new(),
            input_fields: Vec::new(),
            values: Vec::new(),
            members: Vec::new(),
            interfaces: Vec::new(),
            has_key: false,
            keys: Vec::new(),
        }
    }

    /// Whether `name` appears in at least one resolvable `@key(fields: ...)` on this type.
    pub fn has_key_field(&self, name: &str) -> bool {
        self.keys.iter().any(|k| k.iter().any(|f| f == name))
    }

    /// Whether some single resolvable `@key(fields: ...)` on this type contains every field in `names`.
    pub fn has_key_covering(&self, names: &[&str]) -> bool {
        self.keys
            .iter()
            .any(|k| names.iter().all(|n| k.iter().any(|f| f == *n)))
    }

    /// Format declared resolvable `@key(fields: "...")` directives for diagnostics.
    pub fn format_keys(&self) -> String {
        self.keys
            .iter()
            .map(|k| {
                let fields: Vec<&str> = k.iter().map(CompactStr::as_str).collect();
                format!("@key(fields: \"{}\")", fields.join(" "))
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Field `name`.
    pub fn field(&self, name: &str) -> Option<&FieldInfo> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// Input field `name`.
    pub fn input_field(&self, name: &str) -> Option<&InputInfo> {
        self.input_fields.iter().find(|f| f.name == name)
    }
}

/// The root operation types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Root {
    /// `query`.
    Query,
    /// `mutation`.
    Mutation,
    /// `subscription`.
    Subscription,
}

impl Root {
    /// `"query"` / `"mutation"` / `"subscription"`.
    pub const fn keyword(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::Mutation => "mutation",
            Self::Subscription => "subscription",
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn from_ast(op: ast::OperationType) -> Self {
        match op {
            ast::OperationType::Query => Self::Query,
            ast::OperationType::Mutation => Self::Mutation,
            ast::OperationType::Subscription => Self::Subscription,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn index(self) -> usize {
        match self {
            Self::Query => 0,
            Self::Mutation => 1,
            Self::Subscription => 2,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn default_name(self) -> &'static str {
        match self {
            Self::Query => "Query",
            Self::Mutation => "Mutation",
            Self::Subscription => "Subscription",
        }
    }
}

const ALL_ROOTS: [Root; 3] = [Root::Query, Root::Mutation, Root::Subscription];

/// Resolution of a single explicitly declared root type name against the
/// indexed type table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PrimaryRootSlot {
    /// Bound to a defined `Kind::Object` type at `types[idx]`.
    Valid(usize),
    /// Explicitly declared, but no type with that name exists in the schema.
    Missing(CompactStr),
    /// Explicitly declared, but the named type is not an object type.
    NotObject { name: CompactStr, kind: Kind },
}

/// The resolved state of a single root operation slot (`query`, `mutation`, or
/// `subscription`) after [`SchemaIndex`] finishes indexing
/// (`spec/SchemaIndex.tla`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum RootSlot {
    /// No root type was declared (and no implicit default `Object` type applies).
    #[default]
    Unset,
    /// Bound to a defined `Kind::Object` type at `types[idx]`.
    Valid(usize),
    /// Explicitly declared in `schema { ... }` or `extend schema { ... }`, but
    /// no type with that name exists in the schema.
    Missing(CompactStr),
    /// Explicitly declared in `schema { ... }` or `extend schema { ... }`, but
    /// the named type is not an object type.
    NotObject { name: CompactStr, kind: Kind },
    /// Explicitly declared more than once for the same operation. Keeps the
    /// first-wins binding's resolution (`first`, matching `artemis-core`, with
    /// `schema { ... }` taking precedence over `extend schema { ... }`) plus
    /// the first conflicting duplicate binding name (`duplicate`).
    Duplicate {
        first: PrimaryRootSlot,
        duplicate: CompactStr,
    },
}

/// Borrowed view of the winning (first-wins) target of a declared root slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrimaryRoot<'a> {
    /// Valid root object type name (indexed with `Kind::Object`).
    Valid(&'a str),
    /// Explicitly bound to `name`, which is not defined in the schema.
    Missing(&'a str),
    /// Explicitly bound to `name`, which exists with a non-object `Kind`.
    NotObject(&'a str),
}

impl<'a> PrimaryRoot<'a> {
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn name(self) -> &'a str {
        match self {
            Self::Valid(name) | Self::Missing(name) | Self::NotObject(name) => name,
        }
    }
}

/// Borrowed view of a resolved root operation slot on [`SchemaIndex`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum ResolvedRoot<'a> {
    /// No root type exists for this operation.
    Unset,
    /// Valid root object type `(name, info)` (`info.kind == Kind::Object`).
    Valid(&'a str, &'a TypeInfo),
    /// Explicitly bound to `name`, which is not defined in the schema.
    Missing(&'a str),
    /// Explicitly bound to `name`, which exists with non-object `kind`.
    NotObject { name: &'a str, kind: Kind },
    /// Operation was declared more than once; `first` is the first-wins target
    /// (matching `artemis-core`) and `duplicate` is the first conflicting
    /// binding name.
    Duplicate {
        first: PrimaryRoot<'a>,
        duplicate: &'a str,
    },
}

/// Per-operation binding slot while [`RootState`] is [`RootState::Implicit`]:
/// no `schema { ... }` definition has been seen yet, so only `extend schema`
/// bindings can exist.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum ExtRoot {
    #[default]
    Unbound,
    Bound(CompactStr),
    Duplicate {
        first: CompactStr,
        duplicate: CompactStr,
    },
}

impl ExtRoot {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn into_explicit(self) -> ExplicitRoot {
        match self {
            Self::Unbound => ExplicitRoot::Unbound,
            Self::Bound(name) => ExplicitRoot::FromExt(name),
            Self::Duplicate { first, duplicate } => {
                ExplicitRoot::DuplicateFromExt { first, duplicate }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn bind_ext(self, name: CompactStr) -> Self {
        match self {
            Self::Unbound => Self::Bound(name),
            Self::Bound(first) => Self::Duplicate {
                first,
                duplicate: name,
            },
            Self::Duplicate { first, duplicate } => Self::Duplicate { first, duplicate },
        }
    }
}

/// Per-operation binding slot while [`RootState`] is [`RootState::Explicit`].
/// `schema { ... }` bindings always win over `extend schema { ... }` bindings
/// regardless of document order (matching `artemis-core`'s ingestion pass
/// followed by schema-extension application), and first binding wins within
/// each source.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum ExplicitRoot {
    #[default]
    Unbound,
    FromSchema(CompactStr),
    FromExt(CompactStr),
    DuplicateFromSchema {
        first: CompactStr,
        duplicate: CompactStr,
    },
    DuplicateFromExt {
        first: CompactStr,
        duplicate: CompactStr,
    },
}

impl ExplicitRoot {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn bind_schema(self, name: CompactStr) -> Self {
        match self {
            Self::Unbound => Self::FromSchema(name),
            Self::FromSchema(first) => Self::DuplicateFromSchema {
                first,
                duplicate: name,
            },
            Self::FromExt(ext_first)
            | Self::DuplicateFromExt {
                first: ext_first,
                duplicate: _,
            } => Self::DuplicateFromSchema {
                first: name,
                duplicate: ext_first,
            },
            Self::DuplicateFromSchema { first, duplicate } => {
                Self::DuplicateFromSchema { first, duplicate }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn bind_ext(self, name: CompactStr) -> Self {
        match self {
            Self::Unbound => Self::FromExt(name),
            Self::FromSchema(first) => Self::DuplicateFromSchema {
                first,
                duplicate: name,
            },
            Self::FromExt(first) => Self::DuplicateFromExt {
                first,
                duplicate: name,
            },
            Self::DuplicateFromSchema { first, duplicate } => {
                Self::DuplicateFromSchema { first, duplicate }
            }
            Self::DuplicateFromExt { first, duplicate } => {
                Self::DuplicateFromExt { first, duplicate }
            }
        }
    }
}

/// Root-operation bindings collected during [`SchemaIndex`] construction
/// (`spec/SchemaIndex.tla`). [`finish`](Self::finish) consumes the state and
/// returns the resolved [`RootSlot`]s, so an event after it does not compile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RootState {
    Implicit { declared: [ExtRoot; 3] },
    Explicit { declared: [ExplicitRoot; 3] },
}

/// Events that advance [`RootState`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RootEvent {
    /// A `schema { ... }` definition was encountered.
    SchemaDef,
    /// A `schema { op: T }` root binding.
    BindSchema(Root, CompactStr),
    /// An `extend schema { op: T }` root binding.
    BindExt(Root, CompactStr),
}

#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_primary_slot(
    name: CompactStr,
    lookup: &impl Fn(&str) -> Option<(usize, Kind)>,
) -> PrimaryRootSlot {
    match lookup(name.as_str()) {
        Some((idx, Kind::Object)) => PrimaryRootSlot::Valid(idx),
        Some((
            _,
            kind @ (Kind::Interface | Kind::Union | Kind::Scalar | Kind::Enum | Kind::InputObject),
        )) => PrimaryRootSlot::NotObject { name, kind },
        None => PrimaryRootSlot::Missing(name),
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_declared_slot(
    name: CompactStr,
    lookup: &impl Fn(&str) -> Option<(usize, Kind)>,
) -> RootSlot {
    match resolve_primary_slot(name, lookup) {
        PrimaryRootSlot::Valid(idx) => RootSlot::Valid(idx),
        PrimaryRootSlot::NotObject { name, kind } => RootSlot::NotObject { name, kind },
        PrimaryRootSlot::Missing(name) => RootSlot::Missing(name),
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_default_slot(root: Root, lookup: &impl Fn(&str) -> Option<(usize, Kind)>) -> RootSlot {
    match lookup(root.default_name()) {
        Some((idx, Kind::Object)) => RootSlot::Valid(idx),
        Some((
            _,
            Kind::Interface | Kind::Union | Kind::Scalar | Kind::Enum | Kind::InputObject,
        ))
        | None => RootSlot::Unset,
    }
}

impl RootState {
    pub(crate) const fn new() -> Self {
        Self::Implicit {
            declared: [ExtRoot::Unbound, ExtRoot::Unbound, ExtRoot::Unbound],
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn transition(self, event: RootEvent) -> Self {
        match self {
            Self::Implicit { mut declared } => match event {
                RootEvent::SchemaDef => Self::Explicit {
                    declared: declared.map(ExtRoot::into_explicit),
                },
                RootEvent::BindSchema(root, name) => {
                    let mut explicit = declared.map(ExtRoot::into_explicit);
                    let idx = root.index();
                    let prev = std::mem::take(&mut explicit[idx]);
                    explicit[idx] = prev.bind_schema(name);
                    Self::Explicit { declared: explicit }
                }
                RootEvent::BindExt(root, name) => {
                    let idx = root.index();
                    let prev = std::mem::take(&mut declared[idx]);
                    declared[idx] = prev.bind_ext(name);
                    Self::Implicit { declared }
                }
            },
            Self::Explicit { mut declared } => match event {
                RootEvent::SchemaDef => Self::Explicit { declared },
                RootEvent::BindSchema(root, name) => {
                    let idx = root.index();
                    let prev = std::mem::take(&mut declared[idx]);
                    declared[idx] = prev.bind_schema(name);
                    Self::Explicit { declared }
                }
                RootEvent::BindExt(root, name) => {
                    let idx = root.index();
                    let prev = std::mem::take(&mut declared[idx]);
                    declared[idx] = prev.bind_ext(name);
                    Self::Explicit { declared }
                }
            },
        }
    }

    /// End of all documents: resolve explicit bindings against the indexed
    /// types (existence and `Kind::Object`, preserving first-wins on
    /// duplicates) and, when `Implicit`, fill unbound slots from default-named
    /// `Kind::Object` types.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn finish(self, lookup: impl Fn(&str) -> Option<(usize, Kind)>) -> [RootSlot; 3] {
        match self {
            Self::Implicit { mut declared } => {
                ALL_ROOTS.map(|root| match std::mem::take(&mut declared[root.index()]) {
                    ExtRoot::Unbound => resolve_default_slot(root, &lookup),
                    ExtRoot::Bound(name) => resolve_declared_slot(name, &lookup),
                    ExtRoot::Duplicate { first, duplicate } => RootSlot::Duplicate {
                        first: resolve_primary_slot(first, &lookup),
                        duplicate,
                    },
                })
            }
            Self::Explicit { mut declared } => {
                ALL_ROOTS.map(|root| match std::mem::take(&mut declared[root.index()]) {
                    ExplicitRoot::Unbound => RootSlot::Unset,
                    ExplicitRoot::FromSchema(name) | ExplicitRoot::FromExt(name) => {
                        resolve_declared_slot(name, &lookup)
                    }
                    ExplicitRoot::DuplicateFromSchema { first, duplicate }
                    | ExplicitRoot::DuplicateFromExt { first, duplicate } => RootSlot::Duplicate {
                        first: resolve_primary_slot(first, &lookup),
                        duplicate,
                    },
                })
            }
        }
    }
}

/// Resolved local directive names for Apollo Federation (`@key`, `@external`,
/// `@extends`) across all SDL documents, honoring Federation v2 `@link`
/// namespace prefixes (`as: "..."`) and `import` aliases (`"@key"`,
/// `{ name: "@key", as: "@myKey" }`), or defaulting to unprefixed v1 names.
#[derive(Debug, Default)]
struct FederationNames {
    key: Vec<CompactStr>,
    external: Vec<CompactStr>,
    extends: Vec<CompactStr>,
    is_federated: bool,
}

impl FederationNames {
    fn is_key(&self, name: &str) -> bool {
        self.key.iter().any(|n| n.as_str() == name)
    }

    fn is_external(&self, name: &str) -> bool {
        self.is_federated && self.external.iter().any(|n| n.as_str() == name)
    }

    fn is_extends(&self, name: &str) -> bool {
        self.extends.iter().any(|n| n.as_str() == name)
    }
}

fn string_arg<'a>(directive: &'a ast::Directive, name: &str) -> Option<&'a str> {
    directive
        .arguments
        .iter()
        .find(|a| a.name.as_str() == name)
        .and_then(|a| match &a.value.kind {
            ast::ValueKind::String(s) => Some(s.value.as_str()),
            _ => None,
        })
}

fn object_string_field<'a>(fields: &'a [ast::ObjectField], name: &str) -> Option<&'a str> {
    fields
        .iter()
        .find(|f| f.name.as_str() == name)
        .and_then(|f| match &f.value.kind {
            ast::ValueKind::String(s) => Some(s.value.as_str()),
            _ => None,
        })
}

fn type_or_ext_directives(def: &ast::Definition) -> &[ast::Directive] {
    match def {
        ast::Definition::Type(t) => match t {
            ast::TypeDefinition::Scalar(s) => &s.directives,
            ast::TypeDefinition::Object(o) => &o.directives,
            ast::TypeDefinition::Interface(i) => &i.directives,
            ast::TypeDefinition::Union(u) => &u.directives,
            ast::TypeDefinition::Enum(e) => &e.directives,
            ast::TypeDefinition::InputObject(i) => &i.directives,
        },
        ast::Definition::TypeExtension(t) => match t {
            ast::TypeExtension::Scalar(s) => &s.directives,
            ast::TypeExtension::Object(o) => &o.directives,
            ast::TypeExtension::Interface(i) => &i.directives,
            ast::TypeExtension::Union(u) => &u.directives,
            ast::TypeExtension::Enum(e) => &e.directives,
            ast::TypeExtension::InputObject(i) => &i.directives,
        },
        ast::Definition::Schema(_)
        | ast::Definition::SchemaExtension(_)
        | ast::Definition::Directive(_)
        | ast::Definition::DirectiveExtension(_)
        | ast::Definition::Operation(_)
        | ast::Definition::Fragment(_) => &[],
    }
}

/// Detect federation directive names and whether the schema is federated across
/// every document up front, matching `artemis-codegenerator`'s `model.rs`.
fn detect_federation(docs: &[ast::Document]) -> FederationNames {
    let schema_directives = docs
        .iter()
        .flat_map(|d| &d.definitions)
        .flat_map(|def| match def {
            ast::Definition::Schema(s) => s.directives.as_slice(),
            ast::Definition::SchemaExtension(s) => s.directives.as_slice(),
            _ => &[],
        });

    let mut names = FederationNames::default();
    let mut linked = false;
    for directive in schema_directives {
        let Some(url) = string_arg(directive, "url") else {
            continue;
        };
        if !url.contains("specs.apollo.dev/federation/") {
            continue;
        }
        linked = true;
        let prefix = string_arg(directive, "as").unwrap_or("federation");
        for (list, element) in [
            (&mut names.key, "key"),
            (&mut names.external, "external"),
            (&mut names.extends, "extends"),
        ] {
            list.push(CompactStr::from(format!("{prefix}__{element}")));
        }
        let imports = directive
            .arguments
            .iter()
            .find(|a| a.name.as_str() == "import")
            .and_then(|a| match &a.value.kind {
                ast::ValueKind::List(items) => Some(items.as_slice()),
                _ => None,
            })
            .unwrap_or(&[]);
        for import in imports {
            let (name, alias) = match &import.kind {
                ast::ValueKind::String(s) => (s.value.as_str(), s.value.as_str()),
                ast::ValueKind::Object(fields) => {
                    let name = object_string_field(fields, "name").unwrap_or_default();
                    let alias = object_string_field(fields, "as").unwrap_or(name);
                    (name, alias)
                }
                _ => continue,
            };
            let alias = CompactStr::new(alias.trim_start_matches('@'));
            match name {
                "@key" => names.key.push(alias),
                "@external" => names.external.push(alias),
                "@extends" => names.extends.push(alias),
                _ => {}
            }
        }
    }

    if linked {
        names.is_federated = true;
    } else {
        names.key.push(CompactStr::new("key"));
        names.external.push(CompactStr::new("external"));
        names.extends.push(CompactStr::new("extends"));
        names.is_federated = docs
            .iter()
            .flat_map(|d| &d.definitions)
            .flat_map(type_or_ext_directives)
            .any(|d| {
                let n = d.name.as_str();
                names.is_key(n) || names.is_extends(n)
            });
    }
    names
}

/// Whether a `@key` directive says `resolvable: false`: the router never sends
/// this subgraph a reference by that key.
fn is_unresolvable(key: &ast::Directive) -> bool {
    key.arguments.iter().any(|a| {
        a.name.as_str() == "resolvable" && matches!(a.value.kind, ast::ValueKind::Boolean(false))
    })
}

/// Types, fields and roots of one or more SDL documents (definitions and
/// extensions merged).
#[derive(Debug, Default)]
pub struct SchemaIndex {
    types: Vec<(CompactStr, TypeInfo)>,
    by_name: HashMap<CompactStr, usize>,
    roots: [RootSlot; 3],
    /// Types with at least one `@key(resolvable: false)`.
    unresolvable_keys: HashSet<CompactStr>,
}

/// Phase-typed builder for [`SchemaIndex`]: holds the in-progress [`RootState`]
/// and consumes itself in [`finish`](Self::finish) so an unresolved
/// `SchemaIndex` cannot be constructed.
struct SchemaIndexBuilder {
    types: Vec<(CompactStr, TypeInfo)>,
    by_name: HashMap<CompactStr, usize>,
    /// Type extensions, merged by [`finish`](Self::finish) once every
    /// definition is indexed: the definition decides a type's kind wherever it
    /// appears, so an earlier extension of another kind cannot claim its name.
    extensions: Vec<ast::TypeExtension>,
    root_state: RootState,
    federation: FederationNames,
    unresolvable_keys: HashSet<CompactStr>,
}

impl SchemaIndexBuilder {
    fn with_capacity(def_count: usize, federation: FederationNames) -> Self {
        let cap = BUILTIN_SCALARS.len() + def_count;
        let mut builder = Self {
            types: Vec::with_capacity(cap),
            by_name: HashMap::with_capacity(cap),
            extensions: Vec::new(),
            root_state: RootState::new(),
            federation,
            unresolvable_keys: HashSet::new(),
        };
        for name in BUILTIN_SCALARS {
            let _ = builder.entry_if_kind(CompactStr::new(name), Kind::Scalar);
        }
        builder
    }

    fn advance_roots(&mut self, event: RootEvent) {
        let prev = std::mem::replace(&mut self.root_state, RootState::new());
        self.root_state = prev.transition(event);
    }

    fn add_schema_roots(&mut self, roots: Vec<ast::RootOperationTypeDefinition>) {
        for r in roots {
            self.advance_roots(RootEvent::BindSchema(
                Root::from_ast(r.operation_type),
                r.type_name.value,
            ));
        }
    }

    fn add_ext_roots(&mut self, roots: Vec<ast::RootOperationTypeDefinition>) {
        for r in roots {
            self.advance_roots(RootEvent::BindExt(
                Root::from_ast(r.operation_type),
                r.type_name.value,
            ));
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn add_definitions(&mut self, definitions: Vec<ast::Definition>) {
        for def in definitions {
            match def {
                ast::Definition::Schema(s) => match self.root_state {
                    RootState::Implicit { .. } => {
                        self.advance_roots(RootEvent::SchemaDef);
                        self.add_schema_roots(s.root_operation_types);
                    }
                    // `artemis-core` ignores every `schema { ... }` after the
                    // first (building the schema reports it), so its roots
                    // never bind.
                    RootState::Explicit { .. } => {}
                },
                ast::Definition::SchemaExtension(s) => {
                    self.add_ext_roots(s.root_operation_types);
                }
                ast::Definition::Type(t) => self.add_type(t),
                ast::Definition::TypeExtension(t) => self.extensions.push(t),
                ast::Definition::Directive(_)
                | ast::Definition::DirectiveExtension(_)
                | ast::Definition::Operation(_)
                | ast::Definition::Fragment(_) => {}
            }
        }
    }

    fn finish(mut self) -> SchemaIndex {
        for ext in std::mem::take(&mut self.extensions) {
            self.add_extension(ext);
        }
        let Self {
            types,
            by_name,
            extensions: _,
            root_state,
            federation: _,
            unresolvable_keys,
        } = self;
        let roots =
            root_state.finish(|name| by_name.get(name).map(|&idx| (idx, types[idx].1.kind)));
        SchemaIndex {
            types,
            by_name,
            roots,
            unresolvable_keys,
        }
    }

    /// Return the entry for `name` if it does not yet exist or already has the
    /// matching [`Kind`]; mismatched definitions/extensions are ignored rather
    /// than corrupting an existing entry's kind or field lists.
    fn entry_if_kind(&mut self, name: CompactStr, kind: Kind) -> Option<&mut TypeInfo> {
        Self::entry_in(&mut self.types, &mut self.by_name, name, kind)
    }

    /// [`entry_if_kind`](Self::entry_if_kind) borrowing only the type table,
    /// so callers can read `self.federation` while they fill the entry in.
    fn entry_in<'t>(
        types: &'t mut Vec<(CompactStr, TypeInfo)>,
        by_name: &mut HashMap<CompactStr, usize>,
        name: CompactStr,
        kind: Kind,
    ) -> Option<&'t mut TypeInfo> {
        if let Some(&idx) = by_name.get(name.as_str()) {
            let info = &mut types[idx].1;
            return (info.kind == kind).then_some(info);
        }
        let idx = types.len();
        types.push((name.clone(), TypeInfo::new(kind)));
        by_name.insert(name, idx);
        Some(&mut types[idx].1)
    }

    fn fields(info: &mut TypeInfo, fields: Vec<ast::FieldDefinition>, fed: &FederationNames) {
        info.fields.extend(fields.into_iter().map(|f| {
            FieldInfo {
                name: f.name.value,
                args: f.arguments.into_iter().map(InputInfo::from_ast).collect(),
                ty: TypeRef::from_ast(f.ty),
                is_external: f
                    .directives
                    .iter()
                    .any(|d| fed.is_external(d.name.as_str())),
            }
        }));
    }

    fn keyed(info: &mut TypeInfo, directives: &[ast::Directive], fed: &FederationNames) {
        for d in directives {
            if !fed.is_key(d.name.as_str()) {
                continue;
            }
            if is_unresolvable(d) {
                continue;
            }
            info.has_key = true;
            if let Some(fields_str) = string_arg(d, "fields")
                && let Some(fields) = parse_key_top_fields(fields_str)
                && !fields.is_empty()
            {
                info.keys.push(fields);
            }
        }
    }

    fn add_object_or_interface(
        &mut self,
        name: CompactStr,
        kind: Kind,
        interfaces: Vec<ast::Name>,
        fields: Vec<ast::FieldDefinition>,
        directives: &[ast::Directive],
    ) {
        let entry = Self::entry_in(&mut self.types, &mut self.by_name, name.clone(), kind);
        let Some(info) = entry else {
            return;
        };
        if directives
            .iter()
            .any(|d| self.federation.is_key(d.name.as_str()) && is_unresolvable(d))
        {
            self.unresolvable_keys.insert(name);
        }
        info.interfaces
            .extend(interfaces.into_iter().map(|n| n.value));
        Self::fields(info, fields, &self.federation);
        Self::keyed(info, directives, &self.federation);
    }

    fn add_type(&mut self, t: ast::TypeDefinition) {
        use ast::TypeDefinition as T;
        match t {
            T::Scalar(s) => {
                let _ = self.entry_if_kind(s.name.value, Kind::Scalar);
            }
            T::Object(o) => {
                self.add_object_or_interface(
                    o.name.value,
                    Kind::Object,
                    o.interfaces,
                    o.fields,
                    &o.directives,
                );
            }
            T::Interface(i) => {
                self.add_object_or_interface(
                    i.name.value,
                    Kind::Interface,
                    i.interfaces,
                    i.fields,
                    &i.directives,
                );
            }
            T::Union(u) => {
                if let Some(info) = self.entry_if_kind(u.name.value, Kind::Union) {
                    info.members
                        .extend(u.member_types.into_iter().map(|n| n.value));
                }
            }
            T::Enum(e) => {
                if let Some(info) = self.entry_if_kind(e.name.value, Kind::Enum) {
                    info.values
                        .extend(e.values.into_iter().map(|v| v.name.value));
                }
            }
            T::InputObject(i) => {
                if let Some(info) = self.entry_if_kind(i.name.value, Kind::InputObject) {
                    info.input_fields
                        .extend(i.fields.into_iter().map(InputInfo::from_ast));
                }
            }
        }
    }

    fn add_extension(&mut self, t: ast::TypeExtension) {
        use ast::TypeExtension as T;
        match t {
            T::Scalar(s) => {
                let _ = self.entry_if_kind(s.name.value, Kind::Scalar);
            }
            T::Object(o) => {
                self.add_object_or_interface(
                    o.name.value,
                    Kind::Object,
                    o.interfaces,
                    o.fields,
                    &o.directives,
                );
            }
            T::Interface(i) => {
                self.add_object_or_interface(
                    i.name.value,
                    Kind::Interface,
                    i.interfaces,
                    i.fields,
                    &i.directives,
                );
            }
            T::Union(u) => {
                if let Some(info) = self.entry_if_kind(u.name.value, Kind::Union) {
                    info.members
                        .extend(u.member_types.into_iter().map(|n| n.value));
                }
            }
            T::Enum(e) => {
                if let Some(info) = self.entry_if_kind(e.name.value, Kind::Enum) {
                    info.values
                        .extend(e.values.into_iter().map(|v| v.name.value));
                }
            }
            T::InputObject(i) => {
                if let Some(info) = self.entry_if_kind(i.name.value, Kind::InputObject) {
                    info.input_fields
                        .extend(i.fields.into_iter().map(InputInfo::from_ast));
                }
            }
        }
    }
}

const BUILTIN_SCALARS: [&str; 5] = ["Int", "Float", "String", "Boolean", "ID"];

/// Extract top-level field names from a `@key(fields: "...")` field set.
/// Fast-paths flat space-separated field lists (the common case) and falls
/// back to `artemis_parser::parse_executable` when nested selections (`{`) or
/// fragments (`...`) are present.
fn parse_key_top_fields(source: &str) -> Option<Vec<CompactStr>> {
    if !source.contains(['{', '}', '.', '(', ')', '@', ':', '#', ',']) {
        let mut fields = Vec::new();
        for tok in source.split_ascii_whitespace() {
            let mut bytes = tok.bytes();
            let first = bytes.next()?;
            if !(first.is_ascii_alphabetic() || first == b'_') {
                return None;
            }
            if !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return None;
            }
            fields.push(CompactStr::new(tok));
        }
        return Some(fields);
    }
    let wrapped = format!("{{{source}}}");
    let doc = ast::parse_executable(&wrapped).into_result().ok()?;
    let [ast::Definition::Operation(op)] = doc.definitions.as_slice() else {
        return None;
    };
    let mut fields = Vec::new();
    collect_top_fields(&op.selection_set.selections, &mut fields);
    Some(fields)
}

fn collect_top_fields(selections: &[ast::Selection], out: &mut Vec<CompactStr>) {
    for sel in selections {
        match sel {
            ast::Selection::Field(f) => out.push(f.name.value.clone()),
            ast::Selection::InlineFragment(frag) => {
                collect_top_fields(&frag.selection_set.selections, out);
            }
            ast::Selection::FragmentSpread(_) => {}
        }
    }
}

impl SchemaIndex {
    /// Parse and index SDL `sources` (`(name, text)` pairs; the name is
    /// used in errors).
    ///
    /// ```
    /// use artemis_macros_impl::sdl::{Kind, SchemaIndex};
    /// let index = SchemaIndex::parse(&[("s.graphql", "type Query { hello(name: String!): String }")]).unwrap();
    /// let query = index.get("Query").unwrap();
    /// assert_eq!(query.kind, Kind::Object);
    /// assert_eq!(query.field("hello").unwrap().args[0].ty.to_string(), "String!");
    /// assert_eq!(index.root(artemis_macros_impl::sdl::Root::Query), Some("Query"));
    /// ```
    pub fn parse(sources: &[(&str, &str)]) -> Result<Self, String> {
        if let [(name, text)] = sources {
            let doc = ast::parse_type_system(text).into_result().map_err(|errs| {
                errs.into_iter()
                    .map(|e| {
                        format!(
                            "{name}:{}:{}: {}",
                            e.location.line, e.location.column, e.message
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("; ")
            })?;
            return Ok(Self::index_one(doc));
        }
        let mut docs = Vec::with_capacity(sources.len());
        let mut errors = Vec::new();
        for (name, text) in sources {
            match ast::parse_type_system(text).into_result() {
                Ok(doc) => docs.push(doc),
                Err(errs) => errors.extend(errs.into_iter().map(|e| {
                    format!(
                        "{name}:{}:{}: {}",
                        e.location.line, e.location.column, e.message
                    )
                })),
            }
        }
        if !errors.is_empty() {
            return Err(errors.join("; "));
        }
        Ok(Self::index(docs))
    }

    fn index_one(doc: ast::Document) -> Self {
        let federation = detect_federation(std::slice::from_ref(&doc));
        let mut builder = SchemaIndexBuilder::with_capacity(doc.definitions.len(), federation);
        builder.add_definitions(doc.definitions);
        builder.finish()
    }

    fn index(docs: Vec<ast::Document>) -> Self {
        let federation = detect_federation(&docs);
        let def_count: usize = docs.iter().map(|d| d.definitions.len()).sum();
        let mut builder = SchemaIndexBuilder::with_capacity(def_count, federation);
        for doc in docs {
            builder.add_definitions(doc.definitions);
        }
        builder.finish()
    }

    /// Whether type `name` has a `@key(resolvable: false)`.
    pub(crate) fn has_unresolvable_key(&self, name: &str) -> bool {
        self.unresolvable_keys.contains(name)
    }

    /// Type `name`.
    pub fn get(&self, name: &str) -> Option<&TypeInfo> {
        self.by_name.get(name).map(|&idx| &self.types[idx].1)
    }

    /// Every type name, in definition order (built-in scalars first, types that
    /// are only extended last).
    pub fn type_names(&self) -> impl Iterator<Item = &str> {
        self.types.iter().map(|(n, _)| n.as_str())
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn resolve_primary_root<'a>(&'a self, slot: &'a PrimaryRootSlot) -> PrimaryRoot<'a> {
        match slot {
            PrimaryRootSlot::Valid(idx) => PrimaryRoot::Valid(self.types[*idx].0.as_str()),
            PrimaryRootSlot::Missing(name) => PrimaryRoot::Missing(name.as_str()),
            PrimaryRootSlot::NotObject { name, kind: _ } => PrimaryRoot::NotObject(name.as_str()),
        }
    }

    /// Resolve a root operation slot to its validated status (`Valid`, `Unset`,
    /// `Missing`, `NotObject`, or `Duplicate`).
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn resolve_root(&self, root: Root) -> ResolvedRoot<'_> {
        match &self.roots[root.index()] {
            RootSlot::Unset => ResolvedRoot::Unset,
            RootSlot::Valid(idx) => {
                let (name, info) = &self.types[*idx];
                ResolvedRoot::Valid(name.as_str(), info)
            }
            RootSlot::Missing(name) => ResolvedRoot::Missing(name.as_str()),
            RootSlot::NotObject { name, kind } => ResolvedRoot::NotObject {
                name: name.as_str(),
                kind: *kind,
            },
            RootSlot::Duplicate { first, duplicate } => ResolvedRoot::Duplicate {
                first: self.resolve_primary_root(first),
                duplicate: duplicate.as_str(),
            },
        }
    }

    /// The name of a valid root operation type (defined and `Kind::Object`;
    /// first-wins when declared more than once, matching `artemis-core`).
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn root(&self, root: Root) -> Option<&str> {
        match self.resolve_root(root) {
            ResolvedRoot::Valid(name, _) => Some(name),
            ResolvedRoot::Duplicate {
                first,
                duplicate: _,
            } => match first {
                PrimaryRoot::Valid(name) => Some(name),
                PrimaryRoot::Missing(_) | PrimaryRoot::NotObject(_) => None,
            },
            ResolvedRoot::Unset | ResolvedRoot::Missing(_) | ResolvedRoot::NotObject { .. } => None,
        }
    }

    /// The name of the subscription root type, if the schema has a valid one.
    /// Its fields need subscribe resolvers (`ServerBuilder::subscription`,
    /// generated by `#[subscription]`), not field resolvers.
    pub fn subscription_root(&self) -> Option<&str> {
        self.root(Root::Subscription)
    }

    /// Whether `name` is a built-in scalar.
    pub fn is_builtin_scalar(name: &str) -> bool {
        BUILTIN_SCALARS.contains(&name)
    }

    /// Whether `type_info` directly or transitively implements `iface`.
    fn implements_interface(&self, type_info: &TypeInfo, iface: &str, depth: usize) -> bool {
        if depth > 16 {
            return false;
        }
        for implemented in &type_info.interfaces {
            if implemented == iface {
                return true;
            }
            if let Some(parent) = self.get(implemented.as_str())
                && self.implements_interface(parent, iface, depth + 1)
            {
                return true;
            }
        }
        false
    }

    /// Every object type in the schema implementing `iface` (directly or
    /// transitively), in definition order.
    pub fn interface_implementors(&self, iface: &str) -> Vec<&str> {
        self.types
            .iter()
            .filter_map(|(name, info)| {
                (info.kind == Kind::Object && self.implements_interface(info, iface, 0))
                    .then_some(name.as_str())
            })
            .collect()
    }

    /// Every object or sub-interface type implementing `iface` (used for
    /// allowed output types of fields returning `iface`).
    pub fn interface_subtypes(&self, iface: &str) -> Vec<&str> {
        self.types
            .iter()
            .filter_map(|(name, info)| {
                (matches!(info.kind, Kind::Object | Kind::Interface)
                    && self.implements_interface(info, iface, 0))
                .then_some(name.as_str())
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn federation_link_aliases_and_prefixes() {
        let sdl = r#"
            extend schema
              @link(
                url: "https://specs.apollo.dev/federation/v2.3",
                as: "fed",
                import: [
                  { name: "@key", as: "@entityKey" },
                  { name: "@external", as: "@ext" }
                ]
              )

            type AliasEntity @entityKey(fields: "id") {
              id: ID!
              remote: String @ext
              local: String
            }

            type PrefixedEntity @fed__key(fields: "sku") {
              sku: ID!
              price: Int @fed__external
            }

            # Bare `@key` / `@external` are NOT imported here, so they must not match.
            type Unimported @key(fields: "id") {
              id: ID!
              other: String @external
            }
        "#;
        let index = SchemaIndex::parse(&[("fed.graphql", sdl)]).unwrap();

        let alias = index.get("AliasEntity").unwrap();
        assert!(alias.has_key);
        assert!(alias.has_key_field("id"));
        assert!(alias.field("remote").unwrap().is_external);
        assert!(!alias.field("local").unwrap().is_external);

        let prefixed = index.get("PrefixedEntity").unwrap();
        assert!(prefixed.has_key);
        assert!(prefixed.has_key_field("sku"));
        assert!(prefixed.field("price").unwrap().is_external);

        let unimported = index.get("Unimported").unwrap();
        assert!(!unimported.has_key);
        assert!(!index.has_unresolvable_key("Unimported"));
        assert!(unimported.keys.is_empty(), "{:?}", unimported.keys);
        assert!(!unimported.field("other").unwrap().is_external);
    }

    #[test]
    fn federation_link_default_prefix_and_multi_file_order_independence() {
        // `@link` in a second file still applies to types defined in the first file.
        let types_file = r#"
            type Product @federation__key(fields: "id") {
              id: ID!
              weight: Int @federation__external
            }
        "#;
        let link_file = r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3")
        "#;
        let index =
            SchemaIndex::parse(&[("types.graphql", types_file), ("link.graphql", link_file)])
                .unwrap();
        let product = index.get("Product").unwrap();
        assert!(product.has_key);
        assert!(product.has_key_field("id"));
        assert!(product.field("weight").unwrap().is_external);
    }

    #[test]
    fn federation_resolvable_false_keys_are_ignored() {
        let sdl = r#"
            extend schema
              @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@external"])

            type StubOnly @key(fields: "id", resolvable: false) {
              id: ID!
              body: String @external
            }

            type Mixed @key(fields: "id") @key(fields: "slug", resolvable: false) {
              id: ID!
              slug: String!
            }

            type MixedReversed @key(fields: "slug", resolvable: false) @key(fields: "id") {
              id: ID!
              slug: String!
            }
        "#;
        let index = SchemaIndex::parse(&[("fed.graphql", sdl)]).unwrap();

        let stub = index.get("StubOnly").unwrap();
        assert!(!stub.has_key);
        assert!(index.has_unresolvable_key("StubOnly"));
        assert!(stub.keys.is_empty(), "{:?}", stub.keys);
        assert!(stub.field("body").unwrap().is_external);

        for name in ["Mixed", "MixedReversed"] {
            let mixed = index.get(name).unwrap();
            assert!(mixed.has_key);
            assert!(mixed.has_key_field("id"));
            assert!(!mixed.has_key_field("slug"));
        }
    }

    #[test]
    fn plain_schema_external_directive_is_not_federation_external() {
        let sdl = r"
            directive @external on FIELD_DEFINITION
            type Query { a: A }
            type A { x: String @external }
        ";
        let index = SchemaIndex::parse(&[("plain.graphql", sdl)]).unwrap();
        assert!(!index.get("A").unwrap().field("x").unwrap().is_external);
    }

    #[test]
    fn schema_index_missing_explicit_root_is_not_reported_as_valid_root() {
        let index = SchemaIndex::parse(&[("s.graphql", "schema { query: MissingQuery }")]).unwrap();
        assert_eq!(index.root(Root::Query), None);
        assert!(index.get("MissingQuery").is_none());
    }

    #[test]
    fn schema_index_explicit_schema_suppresses_implicit_defaults() {
        let sdl = "\
            schema { query: CustomQuery }
            type CustomQuery { ok: Int }
            type Query { other: Int }
            type Mutation { go: Int }
            type Subscription { tick: Int }
        ";
        let index = SchemaIndex::parse(&[("s.graphql", sdl)]).unwrap();
        assert_eq!(index.root(Root::Query), Some("CustomQuery"));
        assert_eq!(index.root(Root::Mutation), None);
        assert_eq!(index.root(Root::Subscription), None);
        assert_eq!(index.subscription_root(), None);
    }

    #[test]
    fn schema_index_rejects_non_object_default_and_explicit_roots() {
        let implicit_bad = "\
            interface Query { hello: String }
            input Mutation { x: Int }
            enum Subscription { A }
        ";
        let index = SchemaIndex::parse(&[("s.graphql", implicit_bad)]).unwrap();
        assert_eq!(index.root(Root::Query), None);
        assert_eq!(index.root(Root::Mutation), None);
        assert_eq!(index.root(Root::Subscription), None);
        assert_eq!(index.subscription_root(), None);

        let explicit_bad = "\
            schema {
                query: MyInterface
                mutation: MyInput
                subscription: String
            }
            interface MyInterface { hello: String }
            input MyInput { x: Int }
        ";
        let index = SchemaIndex::parse(&[("s.graphql", explicit_bad)]).unwrap();
        assert_eq!(index.root(Root::Query), None);
        assert_eq!(index.root(Root::Mutation), None);
        assert_eq!(index.root(Root::Subscription), None);
        assert_eq!(index.subscription_root(), None);
        assert!(matches!(
            index.resolve_root(Root::Query),
            ResolvedRoot::NotObject {
                name: "MyInterface",
                kind: Kind::Interface
            }
        ));
        assert!(matches!(
            index.resolve_root(Root::Mutation),
            ResolvedRoot::NotObject {
                name: "MyInput",
                kind: Kind::InputObject
            }
        ));
        assert!(matches!(
            index.resolve_root(Root::Subscription),
            ResolvedRoot::NotObject {
                name: "String",
                kind: Kind::Scalar
            }
        ));
    }

    #[test]
    fn root_state_classifies_every_non_object_kind() {
        for kind in [
            Kind::Interface,
            Kind::Union,
            Kind::Scalar,
            Kind::Enum,
            Kind::InputObject,
        ] {
            assert_eq!(
                RootState::new().finish(|name| (name == "Query").then_some((10, kind))),
                [RootSlot::Unset, RootSlot::Unset, RootSlot::Unset],
                "default Query with kind {kind:?} should stay Unset"
            );
            assert_eq!(
                RootState::new()
                    .transition(RootEvent::SchemaDef)
                    .transition(RootEvent::BindSchema(Root::Query, CompactStr::new("BadQ")))
                    .finish(|name| (name == "BadQ").then_some((10, kind))),
                [
                    RootSlot::NotObject {
                        name: CompactStr::new("BadQ"),
                        kind,
                    },
                    RootSlot::Unset,
                    RootSlot::Unset,
                ],
                "explicit BadQ with kind {kind:?} should be NotObject"
            );
        }
    }

    #[test]
    fn schema_index_duplicate_roots_keep_first_wins_and_record_duplicate() {
        for sources in [
            [
                (
                    "a.graphql",
                    "schema { query: A } type A { a: Int } type B { b: Int }",
                ),
                ("b.graphql", "extend schema { query: B }"),
            ],
            [
                ("a.graphql", "extend schema { query: B }"),
                (
                    "b.graphql",
                    "schema { query: A } type A { a: Int } type B { b: Int }",
                ),
            ],
        ] {
            let index = SchemaIndex::parse(&sources).unwrap();
            assert_eq!(index.root(Root::Query), Some("A"), "{sources:?}");
            assert!(
                matches!(
                    index.resolve_root(Root::Query),
                    ResolvedRoot::Duplicate {
                        first: PrimaryRoot::Valid("A"),
                        duplicate: "B",
                    }
                ),
                "{sources:?}"
            );
        }

        let same_block = SchemaIndex::parse(&[(
            "s.graphql",
            "schema { query: A, query: B } type A { a: Int } type B { b: Int }",
        )])
        .unwrap();
        assert_eq!(same_block.root(Root::Query), Some("A"));
        assert!(matches!(
            same_block.resolve_root(Root::Query),
            ResolvedRoot::Duplicate {
                first: PrimaryRoot::Valid("A"),
                duplicate: "B",
            }
        ));

        let ext_dup = SchemaIndex::parse(&[(
            "s.graphql",
            "type Query { q: Int } type M1 { a: Int } type M2 { b: Int }
             extend schema { mutation: M1 }
             extend schema { mutation: M2 }",
        )])
        .unwrap();
        assert_eq!(ext_dup.root(Root::Query), Some("Query"));
        assert_eq!(ext_dup.root(Root::Mutation), Some("M1"));
        assert!(matches!(
            ext_dup.resolve_root(Root::Mutation),
            ResolvedRoot::Duplicate {
                first: PrimaryRoot::Valid("M1"),
                duplicate: "M2",
            }
        ));

        let missing_first = SchemaIndex::parse(&[(
            "s.graphql",
            "schema { query: MissingA } extend schema { query: ValidB } type ValidB { b: Int }",
        )])
        .unwrap();
        assert_eq!(missing_first.root(Root::Query), None);
        assert!(matches!(
            missing_first.resolve_root(Root::Query),
            ResolvedRoot::Duplicate {
                first: PrimaryRoot::Missing("MissingA"),
                duplicate: "ValidB",
            }
        ));

        let bad_kind_first = SchemaIndex::parse(&[(
            "s.graphql",
            "schema { query: BadScalar } extend schema { query: ValidB } scalar BadScalar type ValidB { b: Int }",
        )])
        .unwrap();
        assert_eq!(bad_kind_first.root(Root::Query), None);
        assert!(matches!(
            bad_kind_first.resolve_root(Root::Query),
            ResolvedRoot::Duplicate {
                first: PrimaryRoot::NotObject("BadScalar"),
                duplicate: "ValidB",
            }
        ));
    }

    #[test]
    fn schema_index_ignores_roots_of_a_repeated_schema_definition() {
        let types = "type Q { q: Int } type M1 { a: Int } type M2 { b: Int } type S { s: Int }";
        for sdl in [
            "schema { query: Q } schema { mutation: M2 subscription: S } extend schema { mutation: M1 }",
            "extend schema { mutation: M1 } schema { query: Q } schema { mutation: M2 subscription: S }",
        ] {
            let source = format!("{types} {sdl}");
            let index = SchemaIndex::parse(&[("s.graphql", source.as_str())]).unwrap();
            assert_eq!(index.root(Root::Query), Some("Q"), "{sdl}");
            assert!(
                matches!(
                    index.resolve_root(Root::Mutation),
                    ResolvedRoot::Valid("M1", _)
                ),
                "{sdl}"
            );
            assert_eq!(index.root(Root::Subscription), None, "{sdl}");
        }
    }

    #[test]
    fn schema_index_order_independence() {
        let parts = [
            "extend schema { mutation: CustomM }",
            "type Query { q: Int }",
            "type Mutation { m: Int }",
            "type CustomM { cm: Int }",
        ];
        for order in [[0, 1, 2, 3], [3, 2, 1, 0], [1, 0, 3, 2], [2, 3, 0, 1]] {
            let sdl = order.map(|i| parts[i]).join("\n");
            let index = SchemaIndex::parse(&[("s.graphql", &sdl)]).unwrap();
            assert_eq!(index.root(Root::Query), Some("Query"), "order {order:?}");
            assert_eq!(
                index.root(Root::Mutation),
                Some("CustomM"),
                "order {order:?}"
            );
            assert_eq!(index.root(Root::Subscription), None, "order {order:?}");
        }

        let shared_parts = [
            "schema { query: CustomQ }",
            "extend schema { mutation: CustomQ }",
            "type CustomQ { ok: Int }",
            "type Subscription { s: Int }",
            "type Query { q: Int }",
        ];
        for order in [[0, 1, 2, 3, 4], [1, 0, 4, 3, 2], [3, 2, 1, 4, 0]] {
            let sdl = order.map(|i| shared_parts[i]).join("\n");
            let index = SchemaIndex::parse(&[("s.graphql", &sdl)]).unwrap();
            assert_eq!(index.root(Root::Query), Some("CustomQ"), "order {order:?}");
            assert_eq!(
                index.root(Root::Mutation),
                Some("CustomQ"),
                "order {order:?}"
            );
            assert_eq!(index.root(Root::Subscription), None, "order {order:?}");
            assert_eq!(index.subscription_root(), None, "order {order:?}");
        }

        let fed_sdl = r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@key"])
            extend type Query { me: String }
        "#;
        let fed_index = SchemaIndex::parse(&[("fed.graphql", fed_sdl)]).unwrap();
        assert_eq!(fed_index.root(Root::Query), Some("Query"));
        assert_eq!(fed_index.root(Root::Mutation), None);

        let ext_missing = "\
            extend schema { mutation: MissingM }
            type Query { ok: Int }
            type Mutation { fallbackShouldNotWin: Int }
        ";
        let ext_missing_idx = SchemaIndex::parse(&[("s.graphql", ext_missing)]).unwrap();
        assert_eq!(ext_missing_idx.root(Root::Query), Some("Query"));
        assert_eq!(ext_missing_idx.root(Root::Mutation), None);
        assert!(matches!(
            ext_missing_idx.resolve_root(Root::Mutation),
            ResolvedRoot::Missing("MissingM")
        ));

        let explicit_default_name = "\
            schema { query: Query }
            type Query { ok: Int }
            type Mutation { m: Int }
            type Subscription { s: Int }
        ";
        let idx = SchemaIndex::parse(&[("s.graphql", explicit_default_name)]).unwrap();
        assert_eq!(idx.root(Root::Query), Some("Query"));
        assert_eq!(idx.root(Root::Mutation), None);
        assert_eq!(idx.root(Root::Subscription), None);
    }

    #[test]
    fn schema_index_kind_mismatch_does_not_corrupt_type() {
        let input_then_obj_ext = "\
            input Mutation { a: Int }
            extend type Mutation { b: Int }
        ";
        let idx = SchemaIndex::parse(&[("s.graphql", input_then_obj_ext)]).unwrap();
        let mut_info = idx.get("Mutation").unwrap();
        assert_eq!(mut_info.kind, Kind::InputObject);
        assert!(mut_info.fields.is_empty());
        assert_eq!(idx.root(Root::Mutation), None);

        let redefine_builtin = "\
            schema { query: String }
            type String { evil: Int }
        ";
        let idx = SchemaIndex::parse(&[("s.graphql", redefine_builtin)]).unwrap();
        assert_eq!(idx.get("String").unwrap().kind, Kind::Scalar);
        assert_eq!(idx.root(Root::Query), None);
        assert!(matches!(
            idx.resolve_root(Root::Query),
            ResolvedRoot::NotObject {
                name: "String",
                kind: Kind::Scalar
            }
        ));

        for sdl in [
            "type Query { a: Int }\nextend type Query { b: Int }",
            "extend type Query { b: Int }\ntype Query { a: Int }",
        ] {
            let idx = SchemaIndex::parse(&[("s.graphql", sdl)]).unwrap();
            assert_eq!(idx.root(Root::Query), Some("Query"));
            let q = idx.get("Query").unwrap();
            assert_eq!(q.kind, Kind::Object);
            assert!(q.field("a").is_some());
            assert!(q.field("b").is_some());
        }
    }

    #[test]
    fn schema_index_definition_wins_over_earlier_mismatched_extension() {
        let ext = "extend type Node { stray: Int }";
        for (def, kind) in [
            ("interface Node { id: ID! }", Kind::Interface),
            ("union Node = A", Kind::Union),
            ("scalar Node", Kind::Scalar),
            ("enum Node { A }", Kind::Enum),
            ("input Node { id: ID! }", Kind::InputObject),
        ] {
            for sources in [
                [("a.graphql", ext), ("b.graphql", def)],
                [("a.graphql", def), ("b.graphql", ext)],
            ] {
                let index = SchemaIndex::parse(&sources).unwrap();
                let info = index.get("Node").unwrap();
                assert_eq!(info.kind, kind, "{sources:?}");
                assert!(info.field("stray").is_none(), "{sources:?}");
            }
        }

        let parts = [
            "extend input Mutation { bad: Int }",
            "extend type Mutation { b: Int }",
            "type Mutation { a: Int }",
        ];
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let sdl = order.map(|i| parts[i]).join("\n");
            let index = SchemaIndex::parse(&[("s.graphql", &sdl)]).unwrap();
            assert_eq!(index.root(Root::Mutation), Some("Mutation"), "{order:?}");
            let info = index.get("Mutation").unwrap();
            assert!(info.field("a").is_some(), "{order:?}");
            assert!(info.field("b").is_some(), "{order:?}");
            assert!(info.input_fields.is_empty(), "{order:?}");
        }
    }
}
