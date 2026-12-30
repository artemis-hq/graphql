//! The SDL as the macros see it: loading schema files at expansion time
//! (from a `schema = "..."` argument or the crate's
//! `[package.metadata.artemis]`), parsing them with `artemis-parser`, and
//! an index of types, fields, arguments and enum values to check Rust code
//! against.

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::SystemTime;

use artemis_parser::{self as ast, CompactStr};
use proc_macro2::{Delimiter, Spacing, Span, TokenStream};

use crate::args::{Args, Value};
use crate::emit;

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
    /// Whether it carries a federation `@key`.
    pub has_key: bool,
    /// Top-level field names of each `@key(fields: "...")` directive.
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

    /// Whether `name` appears in at least one `@key(fields: ...)` on this type.
    pub fn has_key_field(&self, name: &str) -> bool {
        self.keys.iter().any(|k| k.iter().any(|f| f == name))
    }

    /// Whether some single `@key(fields: ...)` on this type contains every field in `names`.
    pub fn has_key_covering(&self, names: &[&str]) -> bool {
        self.keys
            .iter()
            .any(|k| names.iter().all(|n| k.iter().any(|f| f == *n)))
    }

    /// Format declared `@key(fields: "...")` directives for diagnostics.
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
///
/// - [`Implicit`](Self::Implicit): no `schema { ... }` definition has been
///   seen yet. `extend schema { op: T }` records explicit bindings (first-wins,
///   tracking duplicates) while keeping default names (`Query`, `Mutation`,
///   `Subscription`) eligible for any unbound operation.
/// - [`Explicit`](Self::Explicit): a `schema { ... }` definition was seen;
///   only explicitly declared root operations (from `schema` or
///   `extend schema`, with `schema` taking precedence over `extend schema` and
///   first-wins within each) are resolved, never implicit default names.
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

/// Types, fields and roots of one or more SDL documents (definitions and
/// extensions merged).
#[derive(Debug, Default)]
pub struct SchemaIndex {
    types: Vec<(CompactStr, TypeInfo)>,
    by_name: HashMap<CompactStr, usize>,
    roots: [RootSlot; 3],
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
}

impl SchemaIndexBuilder {
    fn with_capacity(def_count: usize) -> Self {
        let cap = BUILTIN_SCALARS.len() + def_count;
        let mut builder = Self {
            types: Vec::with_capacity(cap),
            by_name: HashMap::with_capacity(cap),
            extensions: Vec::new(),
            root_state: RootState::new(),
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
        } = self;
        let roots =
            root_state.finish(|name| by_name.get(name).map(|&idx| (idx, types[idx].1.kind)));
        SchemaIndex {
            types,
            by_name,
            roots,
        }
    }

    /// Return the entry for `name` if it does not yet exist or already has the
    /// matching [`Kind`]; mismatched definitions/extensions are ignored rather
    /// than corrupting an existing entry's kind or field lists.
    fn entry_if_kind(&mut self, name: CompactStr, kind: Kind) -> Option<&mut TypeInfo> {
        if let Some(&idx) = self.by_name.get(name.as_str()) {
            let info = &mut self.types[idx].1;
            return (info.kind == kind).then_some(info);
        }
        let idx = self.types.len();
        self.types.push((name.clone(), TypeInfo::new(kind)));
        self.by_name.insert(name, idx);
        Some(&mut self.types[idx].1)
    }

    fn fields(info: &mut TypeInfo, fields: Vec<ast::FieldDefinition>) {
        info.fields.extend(fields.into_iter().map(|f| FieldInfo {
            name: f.name.value,
            args: f.arguments.into_iter().map(InputInfo::from_ast).collect(),
            ty: TypeRef::from_ast(f.ty),
            is_external: f.directives.iter().any(|d| d.name.as_str() == "external"),
        }));
    }

    fn keyed(info: &mut TypeInfo, directives: &[ast::Directive]) {
        for d in directives {
            if d.name.as_str() != "key" {
                continue;
            }
            info.has_key = true;
            if let Some(arg) = d.arguments.iter().find(|a| a.name.as_str() == "fields")
                && let ast::ValueKind::String(s) = &arg.value.kind
                && let Some(fields) = parse_key_top_fields(s.value.as_str())
                && !fields.is_empty()
            {
                info.keys.push(fields);
            }
        }
    }

    fn add_type(&mut self, t: ast::TypeDefinition) {
        use ast::TypeDefinition as T;
        match t {
            T::Scalar(s) => {
                let _ = self.entry_if_kind(s.name.value, Kind::Scalar);
            }
            T::Object(o) => {
                if let Some(info) = self.entry_if_kind(o.name.value, Kind::Object) {
                    info.interfaces
                        .extend(o.interfaces.into_iter().map(|n| n.value));
                    Self::fields(info, o.fields);
                    Self::keyed(info, &o.directives);
                }
            }
            T::Interface(i) => {
                if let Some(info) = self.entry_if_kind(i.name.value, Kind::Interface) {
                    info.interfaces
                        .extend(i.interfaces.into_iter().map(|n| n.value));
                    Self::fields(info, i.fields);
                    Self::keyed(info, &i.directives);
                }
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
                if let Some(info) = self.entry_if_kind(o.name.value, Kind::Object) {
                    info.interfaces
                        .extend(o.interfaces.into_iter().map(|n| n.value));
                    Self::fields(info, o.fields);
                    Self::keyed(info, &o.directives);
                }
            }
            T::Interface(i) => {
                if let Some(info) = self.entry_if_kind(i.name.value, Kind::Interface) {
                    info.interfaces
                        .extend(i.interfaces.into_iter().map(|n| n.value));
                    Self::fields(info, i.fields);
                    Self::keyed(info, &i.directives);
                }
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
        let mut builder = SchemaIndexBuilder::with_capacity(doc.definitions.len());
        builder.add_definitions(doc.definitions);
        builder.finish()
    }

    fn index(docs: Vec<ast::Document>) -> Self {
        let def_count: usize = docs.iter().map(|d| d.definitions.len()).sum();
        let mut builder = SchemaIndexBuilder::with_capacity(def_count);
        for doc in docs {
            builder.add_definitions(doc.definitions);
        }
        builder.finish()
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

/// A loaded schema: its index plus the files it came from (which the
/// expansion `include_str!`s so that Cargo rebuilds when they change).
#[derive(Clone)]
pub(crate) struct Schema {
    pub(crate) index: Arc<SchemaIndex>,
    pub(crate) files: Arc<Vec<PathBuf>>,
}

/// What one expansion checks against, and the files it read to decide:
/// the schema (if any) plus the Cargo.toml its location came from.
#[derive(Default)]
pub(crate) struct Loaded {
    /// The schema, when one is configured.
    pub(crate) schema: Option<Schema>,
    /// The crate's Cargo.toml, when the expansion consulted its
    /// `[package.metadata.artemis]` (found or not).
    manifest: Option<Arc<PathBuf>>,
}

impl Loaded {
    /// Emit `const _: &str = ::core::include_str!("...");` directly into `out`
    /// for every file the expansion depends on, so that changing one re-runs
    /// the macros (proc macros have no other way to declare file dependencies
    /// on stable Rust, and Cargo does not rebuild a crate when only its
    /// `[package.metadata]` changes).
    pub(crate) fn emit_tracking(&self, out: &mut TokenStream) {
        let span = Span::call_site();
        let files = self
            .manifest
            .iter()
            .map(Arc::as_ref)
            .chain(self.schema.iter().flat_map(|s| s.files.iter()))
            .filter_map(|f| f.to_str());
        for file in files {
            emit::ident(out, "const", span);
            emit::ident(out, "_", span);
            emit::punct(out, ':', Spacing::Alone, span);
            emit::punct(out, '&', Spacing::Alone, span);
            emit::ident(out, "str", span);
            emit::punct(out, '=', Spacing::Alone, span);
            emit::path(out, &["core", "include_str"], span);
            emit::punct(out, '!', Spacing::Alone, span);
            emit::group(out, Delimiter::Parenthesis, span, |g| {
                emit::str_lit(g, file, span);
            });
            emit::punct(out, ';', Spacing::Alone, span);
        }
    }
}

/// Where the schema comes from (`spec/SchemaSource.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Origin {
    /// `schema = ...` on the macro.
    Explicit,
    /// The crate's `[package.metadata.artemis] schema`.
    Crate,
}

/// What the crate's Cargo.toml says about the schema.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Config {
    /// No `[package.metadata.artemis] schema`.
    Absent,
    /// A schema path list.
    Present,
    /// Unreadable, or a `schema` that is not a path or list of paths.
    Invalid,
}

/// How an expansion gets its schema: `Decide` in `spec/SchemaSource.tla`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Resolution {
    /// No SDL checks.
    Unchecked {
        /// Track Cargo.toml (adding a schema there must re-run the macro).
        track_manifest: bool,
    },
    /// Load the paths of `origin`.
    Load {
        /// Where the paths come from.
        origin: Origin,
        /// Track Cargo.toml (changing the paths there must re-run it).
        track_manifest: bool,
    },
    /// A compile error: the configuration of `Origin`.
    Error(ResolveError),
}

/// Why the schema cannot be located.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ResolveError {
    /// `schema = ...` without `CARGO_MANIFEST_DIR` to resolve it against.
    NoManifestDir,
    /// Cargo.toml's `[package.metadata.artemis]` is invalid.
    Config,
}

/// `Decide` in `spec/SchemaSource.tla`: `config` is read only when the
/// crate's configuration is consulted.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn decide_source(
    origin: Origin,
    manifest_dir: bool,
    config: impl FnOnce() -> Config,
) -> Resolution {
    match origin {
        // An explicit schema is never silently skipped.
        Origin::Explicit => {
            if manifest_dir {
                Resolution::Load {
                    origin,
                    track_manifest: false,
                }
            } else {
                Resolution::Error(ResolveError::NoManifestDir)
            }
        }
        Origin::Crate => {
            if manifest_dir {
                match config() {
                    Config::Absent => Resolution::Unchecked {
                        track_manifest: true,
                    },
                    Config::Present => Resolution::Load {
                        origin,
                        track_manifest: true,
                    },
                    Config::Invalid => Resolution::Error(ResolveError::Config),
                }
            } else {
                Resolution::Unchecked {
                    track_manifest: false,
                }
            }
        }
    }
}

/// Where a macro gets its schema from.
pub(crate) enum SchemaSource {
    /// `schema = "..."` (the common single-path case, avoiding a `Vec` alloc).
    ExplicitOne(String, Span),
    /// `schema = [..]` on the macro (paths relative to `CARGO_MANIFEST_DIR`).
    Explicit(Vec<String>, Span),
    /// No argument: the crate's `[package.metadata.artemis] schema`, if
    /// any.
    Crate(Span),
}

impl SchemaSource {
    /// The schema source of macro arguments `args` (`schema = ...`).
    pub(crate) fn from_args(args: &Args, default_span: Span) -> syn::Result<Self> {
        match args.get("schema") {
            None => Ok(Self::Crate(default_span)),
            Some(n) => match &n.value {
                Value::Str(s) => Ok(Self::ExplicitOne(s.value(), s.span())),
                Value::StrList(items, span) if !items.is_empty() => Ok(Self::Explicit(
                    items.iter().map(syn::LitStr::value).collect(),
                    *span,
                )),
                other => Err(syn::Error::new(
                    other.span(),
                    "`schema` takes a path or a list of paths (files or directories, \
                     relative to the crate's Cargo.toml), e.g. schema = \"schema/app.graphql\"",
                )),
            },
        }
    }

    /// Load the schema (`schema: None` when no schema is configured).
    pub(crate) fn load(&self) -> syn::Result<Loaded> {
        let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR").map(PathBuf::from);
        self.load_from(manifest_dir.as_deref())
    }

    /// [`load`](Self::load) with the crate directory given.
    pub(crate) fn load_from(&self, manifest_dir: Option<&Path>) -> syn::Result<Loaded> {
        let (origin, span) = match self {
            Self::ExplicitOne(_, span) | Self::Explicit(_, span) => (Origin::Explicit, *span),
            Self::Crate(span) => (Origin::Crate, *span),
        };
        let mut config: Result<CrateConfig, String> = Err(String::new());
        let resolution = decide_source(origin, manifest_dir.is_some(), || {
            config = crate_schema(manifest_dir.expect("consulted with a directory"));
            match &config {
                Ok((None, _)) => Config::Absent,
                Ok((Some(_), _)) => Config::Present,
                Err(_) => Config::Invalid,
            }
        });
        let (origin, track_manifest) = match resolution {
            Resolution::Unchecked { track_manifest } => {
                let manifest = if track_manifest {
                    config
                        .ok()
                        .map(|(_, path)| path)
                        .or_else(|| manifest_dir.map(|d| Arc::new(d.join("Cargo.toml"))))
                } else {
                    None
                };
                return Ok(Loaded {
                    schema: None,
                    manifest,
                });
            }
            Resolution::Error(ResolveError::NoManifestDir) => {
                return Err(syn::Error::new(
                    span,
                    "`schema`: CARGO_MANIFEST_DIR is not set, so the path cannot be resolved \
                     (paths are relative to the crate's Cargo.toml; build with Cargo)",
                ));
            }
            Resolution::Error(ResolveError::Config) => {
                let e = config.err().unwrap_or_default();
                return Err(syn::Error::new(span, e));
            }
            Resolution::Load {
                origin,
                track_manifest,
            } => (origin, track_manifest),
        };
        let manifest_dir = manifest_dir.expect("decided with a directory");
        let (crate_paths, cached_manifest) = match config {
            Ok((paths, manifest_path)) => (paths, Some(manifest_path)),
            Err(_) => (None, None),
        };
        let (paths, what): (&[String], &str) = match (origin, self) {
            (Origin::Explicit, Self::ExplicitOne(path, _)) => {
                (std::slice::from_ref(path), "`schema`")
            }
            (Origin::Explicit, Self::Explicit(paths, _)) => (paths.as_slice(), "`schema`"),
            _ => (
                crate_paths.as_deref().unwrap_or(&[]),
                "[package.metadata.artemis] schema",
            ),
        };
        let schema = load_cached(manifest_dir, paths)
            .map_err(|e| syn::Error::new(span, format!("{what}: {e}")))?;
        let manifest = if track_manifest {
            cached_manifest.or_else(|| Some(Arc::new(manifest_dir.join("Cargo.toml"))))
        } else {
            None
        };
        Ok(Loaded {
            schema: Some(schema),
            manifest,
        })
    }
}

/// A file's `(mtime, size)`: the same staleness fingerprint as Cargo's own
/// fingerprints. Only constructible when both `metadata()` and
/// `Metadata::modified()` succeed, so missing/unreadable files and
/// filesystems without mtime are represented as `Option<FileStamp>::None`
/// and can never produce a false cache hit.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct FileStamp {
    modified: SystemTime,
    len: u64,
}

fn stamp_of(meta: &std::fs::Metadata) -> Option<FileStamp> {
    Some(FileStamp {
        modified: meta.modified().ok()?,
        len: meta.len(),
    })
}

/// `Some(stamp)` if `path` exists and its mtime is readable.
fn file_stamp(path: &Path) -> Option<FileStamp> {
    let meta = std::fs::metadata(path).ok()?;
    stamp_of(&meta)
}

/// `Some(stamp)` if `path` exists, is a regular (non-directory) file, and
/// its mtime is readable.
fn regular_file_stamp(path: &Path) -> Option<FileStamp> {
    let meta = std::fs::metadata(path).ok()?;
    (!meta.is_dir()).then(|| stamp_of(&meta)).flatten()
}

/// Maximum number of entries retained in each process-global proc-macro
/// cache (`CONFIG` and `CACHE`), preventing unbounded growth in long-lived
/// proc-macro servers such as `rust-analyzer`.
const MAX_CACHE_ENTRIES: usize = 256;

/// Lifecycle state of a single cache slot (`spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SlotStatus {
    /// No valid value cached (absent or invalidated after an error or
    /// uncacheable read).
    Empty,
    /// A verified `(stamp, value)` pair is cached.
    Ready,
}

/// Result of comparing a live filesystem stamp against a cached stamp
/// (`spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum StampMatch {
    /// Live stamp was readable and equaled the cached stamp.
    Matched,
    /// Live stamp was readable and differed from the cached stamp.
    Mismatched,
    /// `metadata()` or `Metadata::modified()` failed (file missing,
    /// unreadable, or filesystem has no mtime).
    Unavailable,
}

/// Decision for a cache lookup (`CheckHit` in `spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum LookupOutcome {
    /// Reuse the cached value without reading disk.
    Hit,
    /// Proceed to read and parse from disk.
    Reload,
}

/// Pure `const fn` hit/reload rule (`CheckHit` in `spec/MacroSdlCache.tla`).
/// A hit requires both a `Ready` slot and a readable, matching live stamp.
#[deny(clippy::wildcard_enum_match_arm)]
const fn check_cached_hit(status: SlotStatus, stamp_match: StampMatch) -> LookupOutcome {
    match status {
        SlotStatus::Ready => match stamp_match {
            StampMatch::Matched => LookupOutcome::Hit,
            StampMatch::Mismatched | StampMatch::Unavailable => LookupOutcome::Reload,
        },
        SlotStatus::Empty => match stamp_match {
            StampMatch::Matched | StampMatch::Mismatched | StampMatch::Unavailable => {
                LookupOutcome::Reload
            }
        },
    }
}

/// Whether a completed read produced a consistent, cacheable stamp
/// (`VerifyReadStamp` in `spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum StampVerdict {
    /// Pre-read and post-read stamps were both available and equal.
    Consistent,
    /// Pre-read or post-read stamp was unavailable, or the file changed
    /// between pre-read stat and post-read stat (TOCTOU).
    Uncacheable,
}

/// Pure `const fn` post-read stamp verification (`VerifyReadStamp` in
/// `spec/MacroSdlCache.tla`).
const fn verify_read_stamp(pre_valid: bool, post_valid: bool, stamps_equal: bool) -> StampVerdict {
    match (pre_valid, post_valid, stamps_equal) {
        (true, true, true) => StampVerdict::Consistent,
        _ => StampVerdict::Uncacheable,
    }
}

/// Event sent to a cache slot after a reload finishes (`spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CommitEvent {
    /// Read + parse succeeded and `verify_read_stamp` returned `Consistent`.
    StoreConsistent,
    /// Read + parse succeeded, but `verify_read_stamp` returned `Uncacheable`.
    StoreUncacheable,
    /// Stat/collect, read, or parse failed with an error.
    LoadFailed,
}

/// Effect of applying a `CommitEvent` to a cache slot (`spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SlotAction {
    /// Store the verified `(stamp, value)` and advance `generation`.
    WriteAndBump,
    /// Clear the cached `(stamp, value)` (transitioning to `Empty`) and
    /// advance `generation`.
    InvalidateAndBump,
    /// Leave the slot and `generation` untouched.
    Ignore,
}

/// Result of `transition_slot` (`TransitionSlot` in `spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct SlotTransition {
    next_status: SlotStatus,
    action: SlotAction,
}

/// Pure `const fn` transition table for cache slot commits
/// (`TransitionSlot` in `spec/MacroSdlCache.tla`).
#[deny(clippy::wildcard_enum_match_arm)]
const fn transition_slot(
    status: SlotStatus,
    gen_matches: bool,
    event: CommitEvent,
) -> SlotTransition {
    if !gen_matches {
        return match status {
            SlotStatus::Empty | SlotStatus::Ready => match event {
                CommitEvent::StoreConsistent
                | CommitEvent::StoreUncacheable
                | CommitEvent::LoadFailed => SlotTransition {
                    next_status: status,
                    action: SlotAction::Ignore,
                },
            },
        };
    }
    match event {
        CommitEvent::StoreConsistent => match status {
            SlotStatus::Empty | SlotStatus::Ready => SlotTransition {
                next_status: SlotStatus::Ready,
                action: SlotAction::WriteAndBump,
            },
        },
        CommitEvent::StoreUncacheable | CommitEvent::LoadFailed => match status {
            SlotStatus::Ready => SlotTransition {
                next_status: SlotStatus::Empty,
                action: SlotAction::InvalidateAndBump,
            },
            SlotStatus::Empty => SlotTransition {
                next_status: SlotStatus::Empty,
                action: SlotAction::Ignore,
            },
        },
    }
}

/// Concrete payload of a cache slot: data only exists in `Ready`, making
/// invalid combinations (such as a cached value without a verified stamp)
/// unrepresentable.
#[derive(Clone)]
enum SlotState<S, V> {
    Empty,
    Ready { stamp: S, value: V },
}

impl<S, V> SlotState<S, V> {
    const fn status(&self) -> SlotStatus {
        match self {
            Self::Empty => SlotStatus::Empty,
            Self::Ready { .. } => SlotStatus::Ready,
        }
    }
}

struct CacheSlot<K, S, V> {
    key: K,
    generation: u64,
    state: SlotState<S, V>,
}

struct CacheTable<K, S, V> {
    entries: Vec<CacheSlot<K, S, V>>,
    next_gen: u64,
    absent_gen: u64,
    max_entries: usize,
}

impl<K, S, V> CacheTable<K, S, V> {
    const fn new(max_entries: usize) -> Self {
        Self {
            entries: Vec::new(),
            next_gen: 1,
            absent_gen: 0,
            max_entries,
        }
    }

    fn alloc_gen(&mut self) -> u64 {
        let g = self.next_gen;
        self.next_gen = self.next_gen.wrapping_add(1).max(1);
        g
    }

    fn evict_one_if_full(&mut self) {
        if self.max_entries == 0 || self.entries.len() < self.max_entries {
            return;
        }
        let idx = self
            .entries
            .iter()
            .position(|e| matches!(e.state, SlotState::Empty))
            .unwrap_or(0);
        self.entries.remove(idx);
        self.absent_gen = self.alloc_gen();
    }

    fn apply_commit(
        &mut self,
        find: impl Fn(&K) -> bool,
        make_key: impl FnOnce() -> K,
        observed_gen: u64,
        event: CommitEvent,
        payload: Option<(S, V)>,
    ) {
        if let Some(slot_idx) = self.entries.iter().position(|e| find(&e.key)) {
            let status = self.entries[slot_idx].state.status();
            let gen_matches = observed_gen == self.entries[slot_idx].generation;
            let tr = transition_slot(status, gen_matches, event);
            match tr.action {
                SlotAction::WriteAndBump => {
                    let (stamp, value) = payload.expect("StoreConsistent supplies payload");
                    let new_gen = self.alloc_gen();
                    let slot = &mut self.entries[slot_idx];
                    slot.generation = new_gen;
                    slot.state = SlotState::Ready { stamp, value };
                }
                SlotAction::InvalidateAndBump => {
                    let new_gen = self.alloc_gen();
                    let slot = &mut self.entries[slot_idx];
                    slot.generation = new_gen;
                    slot.state = SlotState::Empty;
                }
                SlotAction::Ignore => {}
            }
            debug_assert_eq!(self.entries[slot_idx].state.status(), tr.next_status);
        } else {
            let gen_matches = observed_gen == self.absent_gen;
            let tr = transition_slot(SlotStatus::Empty, gen_matches, event);
            match tr.action {
                SlotAction::WriteAndBump => {
                    if self.max_entries == 0 {
                        return;
                    }
                    let (stamp, value) = payload.expect("StoreConsistent supplies payload");
                    self.evict_one_if_full();
                    let new_gen = self.alloc_gen();
                    self.entries.push(CacheSlot {
                        key: make_key(),
                        generation: new_gen,
                        state: SlotState::Ready { stamp, value },
                    });
                }
                SlotAction::InvalidateAndBump | SlotAction::Ignore => {}
            }
        }
    }
}

impl<K, S, V> Default for CacheTable<K, S, V> {
    fn default() -> Self {
        Self::new(MAX_CACHE_ENTRIES)
    }
}

/// Lock a process-global cache mutex, recovering cleanly if a prior panic
/// poisoned it rather than disabling caching for the life of the process.
fn lock_cache<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct ConfigKey {
    manifest_dir: PathBuf,
    manifest_path: Arc<PathBuf>,
}

type ConfigCache = Mutex<CacheTable<ConfigKey, FileStamp, Option<Arc<[String]>>>>;

type CrateConfig = (Option<Arc<[String]>>, Arc<PathBuf>);

/// `schema` from `[package.metadata.artemis]` in `<dir>/Cargo.toml`: a
/// string or a (single- or multi-line) array of strings. Cached per process
/// while Cargo.toml's stamp is unchanged (a long-lived proc-macro server, such
/// as rust-analyzer's, sees edits).
fn crate_schema(manifest_dir: &Path) -> Result<CrateConfig, String> {
    static CONFIG: OnceLock<ConfigCache> = OnceLock::new();
    let cache = CONFIG.get_or_init(Mutex::default);
    crate_schema_with(cache, manifest_dir, file_stamp, |path| {
        std::fs::read_to_string(path).map_err(|e| format!("cannot read {}: {e}", path.display()))
    })
}

fn crate_schema_with(
    cache: &ConfigCache,
    manifest_dir: &Path,
    mut stat: impl FnMut(&Path) -> Option<FileStamp>,
    mut read: impl FnMut(&Path) -> Result<String, String>,
) -> Result<CrateConfig, String> {
    // Fast path: reuse the cached `<dir>/Cargo.toml` PathBuf and check its
    // stamp with a single `stat` and zero path allocations.
    let (observed_gen, manifest_path, cached) = {
        let table = lock_cache(cache);
        if let Some(slot) = table
            .entries
            .iter()
            .find(|e| e.key.manifest_dir == manifest_dir)
        {
            let cached = match &slot.state {
                SlotState::Empty => None,
                SlotState::Ready { stamp, value } => Some((*stamp, value.clone())),
            };
            (slot.generation, Arc::clone(&slot.key.manifest_path), cached)
        } else {
            (
                table.absent_gen,
                Arc::new(manifest_dir.join("Cargo.toml")),
                None,
            )
        }
    };

    let pre_stamp = stat(&manifest_path);
    let (status, stamp_match) = match (&cached, pre_stamp) {
        (Some((cached_stamp, _)), Some(live)) if live == *cached_stamp => {
            (SlotStatus::Ready, StampMatch::Matched)
        }
        (Some(_), Some(_)) => (SlotStatus::Ready, StampMatch::Mismatched),
        (Some(_), None) => (SlotStatus::Ready, StampMatch::Unavailable),
        (None, Some(_)) => (SlotStatus::Empty, StampMatch::Mismatched),
        (None, None) => (SlotStatus::Empty, StampMatch::Unavailable),
    };
    if check_cached_hit(status, stamp_match) == LookupOutcome::Hit {
        let (_, found) = cached.expect("Hit only when Ready");
        return Ok((found, manifest_path));
    }

    let commit_err = |cache: &ConfigCache| {
        let mut table = lock_cache(cache);
        table.apply_commit(
            |k| k.manifest_dir == manifest_dir,
            || ConfigKey {
                manifest_dir: manifest_dir.to_owned(),
                manifest_path: Arc::clone(&manifest_path),
            },
            observed_gen,
            CommitEvent::LoadFailed,
            None,
        );
    };

    let text = match read(&manifest_path) {
        Ok(t) => t,
        Err(e) => {
            commit_err(cache);
            return Err(e);
        }
    };
    let found: Option<Arc<[String]>> = match parse_crate_config(&text) {
        Ok(parsed) => parsed.map(Arc::from),
        Err(e) => {
            commit_err(cache);
            return Err(e);
        }
    };

    let post_stamp = stat(&manifest_path);
    let verdict = verify_read_stamp(
        pre_stamp.is_some(),
        post_stamp.is_some(),
        pre_stamp == post_stamp,
    );
    let (event, payload) = match (verdict, pre_stamp) {
        (StampVerdict::Consistent, Some(verified)) => (
            CommitEvent::StoreConsistent,
            Some((verified, found.clone())),
        ),
        _ => (CommitEvent::StoreUncacheable, None),
    };
    {
        let mut table = lock_cache(cache);
        table.apply_commit(
            |k| k.manifest_dir == manifest_dir,
            || ConfigKey {
                manifest_dir: manifest_dir.to_owned(),
                manifest_path: Arc::clone(&manifest_path),
            },
            observed_gen,
            event,
            payload,
        );
    }
    Ok((found, manifest_path))
}

/// Prefix of every `[package.metadata.artemis]` diagnostic.
const CONFIG_ERR: &str = "[package.metadata.artemis] schema";

/// Full dotted key path of the `schema` setting (table path + key path).
const SCHEMA_KEY_PATH: [&str; 4] = ["package", "metadata", "artemis", "schema"];

/// Skip ASCII horizontal whitespace (`' '` and `'\t'`).
fn skip_hws(s: &str) -> &str {
    s.trim_start_matches([' ', '\t'])
}

/// Skip whitespace (including newlines) and `# ...` comments.
fn skip_ws_and_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start_matches([' ', '\t', '\n', '\r']);
        if let Some(comment) = s.strip_prefix('#') {
            s = skip_line(comment);
        } else {
            return s;
        }
    }
}

/// Everything after the next `\n` (or `""` on the last line).
fn skip_line(s: &str) -> &str {
    s.find('\n').map_or("", |nl| &s[nl + 1..])
}

/// Ensure nothing except horizontal whitespace or a `#` comment follows a
/// parsed value on the same line.
fn check_line_trailer(rest: &str) -> Result<(), String> {
    let line = rest.split(['\n', '\r']).next().unwrap_or(rest);
    let trailer = skip_hws(line);
    if trailer.is_empty() || trailer.starts_with('#') {
        Ok(())
    } else {
        Err(format!(
            "{CONFIG_ERR} has unexpected trailing token `{}`",
            trailer.trim_end()
        ))
    }
}

/// Read `N` hex digits of a `\u` / `\U` escape as a Unicode scalar value.
fn parse_unicode_escape<const N: usize>(
    chars: &mut std::str::CharIndices<'_>,
) -> Result<char, String> {
    let mut code = 0u32;
    for _ in 0..N {
        let digit = chars
            .next()
            .and_then(|(_, c)| c.to_digit(16))
            .ok_or_else(|| format!("{CONFIG_ERR} has an invalid unicode escape"))?;
        code = code * 16 + digit;
    }
    char::from_u32(code).ok_or_else(|| format!("{CONFIG_ERR} has an invalid unicode escape"))
}

/// Parse a single-line TOML basic string whose opening `"` the caller has
/// already consumed (`body` starts right after it). Returns the unescaped
/// value and the input after the closing `"`.
fn parse_basic_string(body: &str) -> Result<(String, &str), String> {
    if body.starts_with("\"\"") {
        return Err(format!(
            "{CONFIG_ERR} does not support multi-line strings (`\"\"\"`)"
        ));
    }
    let unterminated = || format!("{CONFIG_ERR} has an unterminated string");
    let mut out = String::new();
    let mut chars = body.char_indices();
    while let Some((idx, ch)) = chars.next() {
        match ch {
            '"' => return Ok((out, &body[idx + 1..])),
            '\\' => match chars.next().map(|(_, c)| c) {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('b') => out.push('\u{8}'),
                Some('f') => out.push('\u{c}'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('u') => out.push(parse_unicode_escape::<4>(&mut chars)?),
                Some('U') => out.push(parse_unicode_escape::<8>(&mut chars)?),
                Some(other) => {
                    return Err(format!(
                        "{CONFIG_ERR} has unsupported escape sequence `\\{other}`"
                    ));
                }
                None => return Err(unterminated()),
            },
            '\n' | '\r' => return Err(unterminated()),
            c => out.push(c),
        }
    }
    Err(unterminated())
}

/// Parse a single-line TOML literal string whose opening `'` the caller has
/// already consumed (`body` starts right after it).
fn parse_literal_string(body: &str) -> Result<(String, &str), String> {
    if body.starts_with("''") {
        return Err(format!(
            "{CONFIG_ERR} does not support multi-line literal strings (`'''`)"
        ));
    }
    for (idx, ch) in body.char_indices() {
        match ch {
            '\'' => return Ok((body[..idx].to_owned(), &body[idx + 1..])),
            '\n' | '\r' => break,
            _ => {}
        }
    }
    Err(format!("{CONFIG_ERR} has an unterminated literal string"))
}

/// A schema path must name something: `""` would resolve to the crate root
/// and recursively pull in every `.graphql` file under it (`target/`
/// included).
fn non_empty_path(path: String) -> Result<String, String> {
    if path.is_empty() {
        Err(format!("{CONFIG_ERR} paths must not be empty strings"))
    } else {
        Ok(path)
    }
}

/// Explicit state of the TOML string-array parser for `[package.metadata.artemis] schema`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArrayParseState {
    /// Before the first element: expects a string or `]`.
    Start,
    /// After a `,`: expects another string or `]` (trailing comma).
    ExpectElemOrClose,
    /// After a string element: expects `,` or `]`.
    ExpectCommaOrClose,
}

/// Next token class observed by the TOML string-array parser after skipping
/// whitespace and `#` comments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArrayToken {
    Eof,
    CloseBracket,
    Comma,
    BasicString,
    LiteralString,
    Other,
}

/// Pure transition action for the TOML string-array parser.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArrayStep {
    Finish,
    ConsumeComma(ArrayParseState),
    ParseBasicString(ArrayParseState),
    ParseLiteralString(ArrayParseState),
    ErrUnterminated,
    ErrUnexpectedComma,
    ErrMissingComma,
    ErrNonStringElement,
}

#[deny(clippy::wildcard_enum_match_arm)]
const fn array_parse_transition(state: ArrayParseState, token: ArrayToken) -> ArrayStep {
    match state {
        ArrayParseState::Start | ArrayParseState::ExpectElemOrClose => match token {
            ArrayToken::Eof => ArrayStep::ErrUnterminated,
            ArrayToken::CloseBracket => ArrayStep::Finish,
            ArrayToken::Comma => ArrayStep::ErrUnexpectedComma,
            ArrayToken::BasicString => {
                ArrayStep::ParseBasicString(ArrayParseState::ExpectCommaOrClose)
            }
            ArrayToken::LiteralString => {
                ArrayStep::ParseLiteralString(ArrayParseState::ExpectCommaOrClose)
            }
            ArrayToken::Other => ArrayStep::ErrNonStringElement,
        },
        ArrayParseState::ExpectCommaOrClose => match token {
            ArrayToken::Eof => ArrayStep::ErrUnterminated,
            ArrayToken::CloseBracket => ArrayStep::Finish,
            ArrayToken::Comma => ArrayStep::ConsumeComma(ArrayParseState::ExpectElemOrClose),
            ArrayToken::BasicString | ArrayToken::LiteralString => ArrayStep::ErrMissingComma,
            ArrayToken::Other => ArrayStep::ErrNonStringElement,
        },
    }
}

/// Extract a short offending token snippet for diagnostics.
fn token_snippet(s: &str) -> &str {
    let end = s
        .find([' ', '\t', '\n', '\r', ',', ']', '#'])
        .unwrap_or(s.len());
    let tok = &s[..end];
    if tok.is_empty() {
        s.chars().next().map_or("", |c| &s[..c.len_utf8()])
    } else {
        tok
    }
}

/// Parse a single- or multi-line TOML array of strings starting immediately
/// after `[`.
fn parse_string_array(mut rest: &str) -> Result<Vec<String>, String> {
    let mut items = Vec::new();
    let mut state = ArrayParseState::Start;
    loop {
        rest = skip_ws_and_comments(rest);
        let token = match rest.as_bytes().first().copied() {
            None => ArrayToken::Eof,
            Some(b']') => ArrayToken::CloseBracket,
            Some(b',') => ArrayToken::Comma,
            Some(b'"') => ArrayToken::BasicString,
            Some(b'\'') => ArrayToken::LiteralString,
            Some(_) => ArrayToken::Other,
        };
        // Every token but `Eof` / `Other` is one ASCII byte, so `&rest[1..]`
        // below is always on a char boundary.
        match array_parse_transition(state, token) {
            ArrayStep::Finish => {
                check_line_trailer(&rest[1..])?;
                if items.is_empty() {
                    return Err(format!("{CONFIG_ERR} array must not be empty"));
                }
                return Ok(items);
            }
            ArrayStep::ConsumeComma(next) => {
                rest = &rest[1..];
                state = next;
            }
            ArrayStep::ParseBasicString(next) => {
                let (s, after) = parse_basic_string(&rest[1..])?;
                items.push(non_empty_path(s)?);
                rest = after;
                state = next;
            }
            ArrayStep::ParseLiteralString(next) => {
                let (s, after) = parse_literal_string(&rest[1..])?;
                items.push(non_empty_path(s)?);
                rest = after;
                state = next;
            }
            ArrayStep::ErrUnterminated => {
                return Err(format!(
                    "{CONFIG_ERR} array is unterminated (missing closing `]`)"
                ));
            }
            ArrayStep::ErrUnexpectedComma => {
                return Err(format!("{CONFIG_ERR} array has unexpected `,`"));
            }
            ArrayStep::ErrMissingComma => {
                return Err(format!(
                    "{CONFIG_ERR} array is missing `,` between elements"
                ));
            }
            ArrayStep::ErrNonStringElement => {
                let tok = token_snippet(rest);
                if tok.starts_with('[') {
                    return Err(format!(
                        "{CONFIG_ERR} array is unterminated or contains non-string element `{tok}`"
                    ));
                }
                return Err(format!(
                    "{CONFIG_ERR} array elements must be strings, found `{tok}`"
                ));
            }
        }
    }
}

/// Parse the value of `schema = ...`, starting right after `=`.
fn parse_schema_value(input: &str) -> Result<Vec<String>, String> {
    let rest = skip_hws(input);
    if let Some(body) = rest.strip_prefix('"') {
        let (s, after) = parse_basic_string(body)?;
        check_line_trailer(after)?;
        return Ok(vec![non_empty_path(s)?]);
    }
    if let Some(body) = rest.strip_prefix('\'') {
        let (s, after) = parse_literal_string(body)?;
        check_line_trailer(after)?;
        return Ok(vec![non_empty_path(s)?]);
    }
    if let Some(body) = rest.strip_prefix('[') {
        return parse_string_array(body);
    }
    let line = rest.split(['\n', '\r']).next().unwrap_or(rest).trim_end();
    if line.is_empty() || line.starts_with('#') {
        return Err(format!(
            "{CONFIG_ERR} must be a string or an array of strings, found empty value"
        ));
    }
    Err(format!(
        "{CONFIG_ERR} must be a string or an array of strings, found `{line}`"
    ))
}

/// Parse a TOML key (`a`, `"a"`, `'a'`, or a dotted `a."b".c`), returning
/// its segments and the input after it. `None` when `s` does not start with
/// a key.
fn parse_key(mut s: &str) -> Option<(Vec<String>, &str)> {
    let mut segments = Vec::new();
    loop {
        s = skip_hws(s);
        let (segment, after) = if let Some(body) = s.strip_prefix('"') {
            parse_basic_string(body).ok()?
        } else if let Some(body) = s.strip_prefix('\'') {
            parse_literal_string(body).ok()?
        } else {
            let end = s
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
                .unwrap_or(s.len());
            if end == 0 {
                return None;
            }
            (s[..end].to_owned(), &s[end..])
        };
        segments.push(segment);
        s = skip_hws(after);
        match s.strip_prefix('.') {
            Some(next) => s = next,
            None => return Some((segments, s)),
        }
    }
}

/// Skip a TOML basic string (single- or multi-line) starting at its
/// opening `"`, without interpreting escapes. Unterminated: `""`.
fn skip_basic_string(s: &str) -> &str {
    let (body, multi) = match s.strip_prefix("\"\"\"") {
        Some(body) => (body, true),
        None => (s.get(1..).unwrap_or(""), false),
    };
    let mut chars = body.char_indices();
    while let Some((idx, ch)) = chars.next() {
        match ch {
            '\\' => {
                chars.next();
            }
            '"' if !multi => return &body[idx + 1..],
            '"' if body[idx..].starts_with("\"\"\"") => {
                // Up to two more quotes right before the delimiter are content.
                let mut end = idx + 3;
                for _ in 0..2 {
                    if body[end..].starts_with('"') {
                        end += 1;
                    }
                }
                return &body[end..];
            }
            '\n' if !multi => return &body[idx..],
            _ => {}
        }
    }
    ""
}

/// Skip a TOML literal string (single- or multi-line) starting at its
/// opening `'`. Unterminated: `""`.
fn skip_literal_string(s: &str) -> &str {
    if let Some(body) = s.strip_prefix("'''") {
        return body.find("'''").map_or("", |idx| {
            let mut end = idx + 3;
            for _ in 0..2 {
                if body[end..].starts_with('\'') {
                    end += 1;
                }
            }
            &body[end..]
        });
    }
    let body = s.get(1..).unwrap_or("");
    match body.find(['\'', '\n']) {
        Some(idx) if body[idx..].starts_with('\'') => &body[idx + 1..],
        Some(idx) => &body[idx..],
        None => "",
    }
}

/// Skip the value of a key other than `schema` (starting right after `=`),
/// so nothing inside it (multi-line strings and arrays, inline tables, `#`
/// or `[` inside strings) is mistaken for a key or a table header. Cargo
/// rejects malformed TOML before any macro runs, so this does not validate:
/// an unterminated value just ends the scan.
fn skip_value(s: &str) -> &str {
    let mut s = skip_hws(s);
    let mut depth = 0usize;
    loop {
        match s.as_bytes().first().copied() {
            None => return "",
            Some(b'"') => s = skip_basic_string(s),
            Some(b'\'') => s = skip_literal_string(s),
            Some(b'#') if depth > 0 => s = skip_line(s),
            Some(b'[' | b'{') => {
                depth += 1;
                s = &s[1..];
            }
            Some(b']' | b'}') if depth > 0 => {
                depth -= 1;
                s = &s[1..];
            }
            // A scalar (or the rest of the line after a string): the value
            // ends with the line.
            Some(_) if depth == 0 => return skip_line(s),
            Some(_) => {
                let first = s.chars().next().map_or(1, char::len_utf8);
                let next = s[first..]
                    .find(['"', '\'', '#', '[', ']', '{', '}'])
                    .map_or(s.len(), |idx| idx + first);
                s = &s[next..];
            }
        }
        if depth == 0 {
            return skip_line(s);
        }
    }
}

/// Which table the scanner is in: the key paths of a `[table]` prefix
/// every key below it; keys under `[[array.of.tables]]` (or a malformed
/// header) never name `package.metadata.artemis.schema`.
enum TableContext {
    Table(Vec<String>),
    Unmatched,
}

/// The `schema` key of the `[package.metadata.artemis]` table of a
/// Cargo.toml, read without a TOML crate. The value is a basic (`"..."`,
/// with escapes) or literal (`'...'`) single-line string, or a single- or
/// multi-line array of them (with `#` comments and a trailing comma). The
/// key may also be written as a dotted or quoted key (`artemis.schema = ...`
/// under `[package.metadata]`). Other keys' values are skipped structurally,
/// so their strings, multi-line strings, arrays and inline tables cannot be
/// mistaken for a header or for `schema`.
///
/// ```
/// use artemis_macros_impl::sdl::parse_crate_config;
/// let toml = "[package]\nname = \"x\"\n\n[package.metadata.artemis]\nschema = \"schema/app.graphql\"\n";
/// assert_eq!(parse_crate_config(toml).unwrap(), Some(vec!["schema/app.graphql".to_owned()]));
/// let toml = "[package.metadata.artemis]\nschema = [\n  \"a.graphql\", # comment\n  'b/',\n]\n";
/// assert_eq!(parse_crate_config(toml).unwrap().unwrap().len(), 2);
/// assert_eq!(parse_crate_config("[package]\n").unwrap(), None);
/// ```
pub fn parse_crate_config(toml: &str) -> Result<Option<Vec<String>>, String> {
    let mut table = TableContext::Table(Vec::new());
    let mut rest = toml;
    loop {
        rest = skip_ws_and_comments(rest);
        if rest.is_empty() {
            return Ok(None);
        }
        if let Some(header) = rest.strip_prefix('[') {
            let (array, header) = match header.strip_prefix('[') {
                Some(inner) => (true, inner),
                None => (false, header),
            };
            table = match parse_key(header) {
                Some((path, after)) if !array && after.starts_with(']') => {
                    TableContext::Table(path)
                }
                Some(_) | None => TableContext::Unmatched,
            };
            rest = skip_line(rest);
            continue;
        }
        let Some((key, after_key)) = parse_key(rest) else {
            rest = skip_line(rest);
            continue;
        };
        let Some(value) = after_key.strip_prefix('=') else {
            rest = skip_line(rest);
            continue;
        };
        let is_schema = match &table {
            TableContext::Table(prefix) => prefix
                .iter()
                .chain(&key)
                .map(String::as_str)
                .eq(SCHEMA_KEY_PATH),
            TableContext::Unmatched => false,
        };
        if is_schema {
            return parse_schema_value(value).map(Some);
        }
        let is_artemis_inline_table = match &table {
            TableContext::Table(prefix) => {
                skip_hws(value).starts_with('{')
                    && prefix
                        .iter()
                        .chain(&key)
                        .map(String::as_str)
                        .eq(SCHEMA_KEY_PATH[..3].iter().copied())
            }
            TableContext::Unmatched => false,
        };
        if is_artemis_inline_table {
            return Err(
                "[package.metadata.artemis] must be a `[package.metadata.artemis]` table \
                 header, not an inline table"
                    .to_owned(),
            );
        }
        rest = skip_value(value);
    }
}

/// Files of `path`: itself, or every `.graphql` / `.graphqls` / `.gql`
/// file under a directory (recursively, in path order), like
/// `ServerBuilder::sdl_path`, collecting each file's `(mtime, size)` stamp
/// from the same `metadata` call.
fn collect_files(
    path: &Path,
    out: &mut Vec<(PathBuf, Option<FileStamp>)>,
    saw_dir: &mut bool,
) -> Result<(), String> {
    let Ok(meta) = std::fs::metadata(path) else {
        return Err(format!(
            "schema file {} does not exist (paths are relative to the crate's Cargo.toml)",
            path.display()
        ));
    };
    collect_with_meta(path, &meta, out, saw_dir)
}

fn collect_with_meta(
    path: &Path,
    meta: &std::fs::Metadata,
    out: &mut Vec<(PathBuf, Option<FileStamp>)>,
    saw_dir: &mut bool,
) -> Result<(), String> {
    if meta.is_dir() {
        *saw_dir = true;
        let mut entries: Vec<PathBuf> = std::fs::read_dir(path)
            .map_err(|e| format!("cannot read directory {}: {e}", path.display()))?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .collect();
        entries.sort();
        for entry in entries {
            let is_sdl = entry
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| matches!(e, "graphql" | "graphqls" | "gql"));
            if let Ok(entry_meta) = std::fs::metadata(&entry)
                && (entry_meta.is_dir() || is_sdl)
            {
                collect_with_meta(&entry, &entry_meta, out, saw_dir)?;
            }
        }
        Ok(())
    } else {
        out.push((path.to_owned(), stamp_of(meta)));
        Ok(())
    }
}

/// Verified stamp of a cached schema entry: separates file-only configs
/// (validated via zero-allocation per-file `stat`) from directory configs
/// (re-enumerated on every lookup and post-read check so adding or removing a
/// `.graphql`/`.graphqls`/`.gql` file always invalidates the cache).
#[derive(Clone, PartialEq, Eq, Debug)]
enum SchemaStamp {
    FilesOnly(Arc<[(PathBuf, FileStamp)]>),
    WithDirectories(Arc<[(PathBuf, FileStamp)]>),
}

impl SchemaStamp {
    /// The stamp of a collection: `WithDirectories` when any configured path
    /// was a directory.
    fn new(saw_dir: bool, entries: Vec<(PathBuf, FileStamp)>) -> Self {
        if saw_dir {
            Self::WithDirectories(Arc::from(entries))
        } else {
            Self::FilesOnly(Arc::from(entries))
        }
    }

    /// The stamp of `collected`, or `None` when any file's stamp is unavailable.
    fn of_collected(collected: &CollectedSchemaFiles) -> Option<Self> {
        let entries = collected
            .stamped
            .iter()
            .map(|(p, s)| s.map(|fs| (p.clone(), fs)))
            .collect::<Option<Vec<_>>>()?;
        Some(Self::new(collected.saw_dir, entries))
    }
}

struct SchemaKey {
    manifest_dir: PathBuf,
    paths: Vec<String>,
}

type SchemaCache = Mutex<CacheTable<SchemaKey, SchemaStamp, Schema>>;

/// Load and index `paths` (relative to `manifest_dir`), reusing the index
/// of an earlier expansion in the same compilation while no file changed.
fn load_cached(manifest_dir: &Path, paths: &[String]) -> Result<Schema, String> {
    static CACHE: OnceLock<SchemaCache> = OnceLock::new();
    let cache = CACHE.get_or_init(Mutex::default);
    load_cached_with(
        cache,
        manifest_dir,
        paths,
        regular_file_stamp,
        collect_files,
        |f, name| {
            std::fs::read_to_string(f).map_err(|e| format!("cannot read schema file {name}: {e}"))
        },
    )
}

fn lookup_schema_slot(
    cache: &SchemaCache,
    manifest_dir: &Path,
    paths: &[String],
) -> (u64, Option<(SchemaStamp, Schema)>) {
    let table = lock_cache(cache);
    if let Some(slot) = table
        .entries
        .iter()
        .find(|e| e.key.manifest_dir == manifest_dir && e.key.paths.as_slice() == paths)
    {
        let cached = match &slot.state {
            SlotState::Empty => None,
            SlotState::Ready { stamp, value } => Some((stamp.clone(), value.clone())),
        };
        (slot.generation, cached)
    } else {
        (table.absent_gen, None)
    }
}

fn commit_schema_slot(
    cache: &SchemaCache,
    manifest_dir: &Path,
    paths: &[String],
    observed_gen: u64,
    event: CommitEvent,
    payload: Option<(SchemaStamp, Schema)>,
) {
    let mut table = lock_cache(cache);
    table.apply_commit(
        |k| k.manifest_dir == manifest_dir && k.paths.as_slice() == paths,
        || SchemaKey {
            manifest_dir: manifest_dir.to_owned(),
            paths: paths.to_vec(),
        },
        observed_gen,
        event,
        payload,
    );
}

fn check_file_only_stamp_hit(
    stamp: &[(PathBuf, FileStamp)],
    regular_stat: &mut impl FnMut(&Path) -> Option<FileStamp>,
) -> LookupOutcome {
    let mut stamp_match = StampMatch::Matched;
    for (p, expected) in stamp {
        match regular_stat(p) {
            None => {
                stamp_match = StampMatch::Unavailable;
                break;
            }
            Some(actual) if actual != *expected => {
                stamp_match = StampMatch::Mismatched;
                break;
            }
            Some(_) => {}
        }
    }
    check_cached_hit(SlotStatus::Ready, stamp_match)
}

struct CollectedSchemaFiles {
    roots: Vec<PathBuf>,
    root_ranges: Vec<std::ops::Range<usize>>,
    stamped: Vec<(PathBuf, Option<FileStamp>)>,
    saw_dir: bool,
}

fn collect_schema_files(
    manifest_dir: &Path,
    paths: &[String],
    collect: &mut impl FnMut(
        &Path,
        &mut Vec<(PathBuf, Option<FileStamp>)>,
        &mut bool,
    ) -> Result<(), String>,
) -> Result<CollectedSchemaFiles, String> {
    let roots: Vec<PathBuf> = paths.iter().map(|p| manifest_dir.join(p)).collect();
    let mut stamped = Vec::new();
    let mut saw_dir = false;
    // Errors name files the way the user wrote their paths.
    let mut root_ranges = Vec::with_capacity(roots.len());
    for (given, root) in paths.iter().zip(&roots) {
        let before = stamped.len();
        collect(root, &mut stamped, &mut saw_dir).map_err(|e| {
            e.replace(
                &root.display().to_string(),
                &format!("`{given}` ({})", root.display()),
            )
        })?;
        root_ranges.push(before..stamped.len());
    }
    if stamped.is_empty() {
        return Err(format!(
            "no .graphql files found in {}",
            roots
                .iter()
                .map(|r| r.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    Ok(CollectedSchemaFiles {
        roots,
        root_ranges,
        stamped,
        saw_dir,
    })
}

fn read_and_parse_schema_files(
    paths: &[String],
    collected: &CollectedSchemaFiles,
    read: &mut impl FnMut(&Path, &str) -> Result<String, String>,
) -> Result<SchemaIndex, String> {
    let mut texts = Vec::with_capacity(collected.stamped.len());
    for ((given, root), range) in paths
        .iter()
        .zip(&collected.roots)
        .zip(&collected.root_ranges)
    {
        for (f, _) in &collected.stamped[range.clone()] {
            let name = match f.strip_prefix(root) {
                Ok(rest) if !rest.as_os_str().is_empty() => {
                    format!("{}/{}", given.trim_end_matches('/'), rest.display())
                }
                _ => given.clone(),
            };
            let text = read(f, &name)?;
            texts.push((name, text));
        }
    }
    let sources: Vec<(&str, &str)> = texts
        .iter()
        .map(|(n, t)| (n.as_str(), t.as_str()))
        .collect();
    SchemaIndex::parse(&sources).map_err(|e| format!("invalid SDL: {e}"))
}

fn load_cached_with(
    cache: &SchemaCache,
    manifest_dir: &Path,
    paths: &[String],
    mut regular_stat: impl FnMut(&Path) -> Option<FileStamp>,
    mut collect: impl FnMut(
        &Path,
        &mut Vec<(PathBuf, Option<FileStamp>)>,
        &mut bool,
    ) -> Result<(), String>,
    mut read: impl FnMut(&Path, &str) -> Result<String, String>,
) -> Result<Schema, String> {
    // Fast path: for file-only entries, verify each cached file's stamp
    // with one `metadata` call and zero path/Vec/String allocations.
    let (observed_gen, cached) = lookup_schema_slot(cache, manifest_dir, paths);
    if let Some((SchemaStamp::FilesOnly(ref stamp), ref schema)) = cached
        && check_file_only_stamp_hit(stamp, &mut regular_stat) == LookupOutcome::Hit
    {
        return Ok(schema.clone());
    }

    let collected = match collect_schema_files(manifest_dir, paths, &mut collect) {
        Ok(c) => c,
        Err(e) => {
            commit_schema_slot(
                cache,
                manifest_dir,
                paths,
                observed_gen,
                CommitEvent::LoadFailed,
                None,
            );
            return Err(e);
        }
    };

    let pre_stamp = SchemaStamp::of_collected(&collected);
    if let Some((ref cached_stamp, ref schema)) = cached {
        // Equal only when both the variant (files only vs. directories) and
        // the full sorted enumeration with every file's stamp match, so an
        // added, removed or renamed file is a mismatch.
        let stamp_match = match &pre_stamp {
            None => StampMatch::Unavailable,
            Some(ps) if ps == cached_stamp => StampMatch::Matched,
            Some(_) => StampMatch::Mismatched,
        };
        if check_cached_hit(SlotStatus::Ready, stamp_match) == LookupOutcome::Hit {
            return Ok(schema.clone());
        }
    }

    let index = match read_and_parse_schema_files(paths, &collected, &mut read) {
        Ok(idx) => idx,
        Err(e) => {
            commit_schema_slot(
                cache,
                manifest_dir,
                paths,
                observed_gen,
                CommitEvent::LoadFailed,
                None,
            );
            return Err(e);
        }
    };

    // Post-read stamp verification: only cache if every read file (and for
    // directories, the entire sorted directory enumeration) still has the exact
    // same valid stamps as before reading (prevents TOCTOU pairs, including a
    // file added, removed or renamed concurrently during the read).
    #[deny(clippy::wildcard_enum_match_arm)]
    let post_stamp = match &pre_stamp {
        Some(SchemaStamp::WithDirectories(_)) => {
            collect_schema_files(manifest_dir, paths, &mut collect)
                .ok()
                .and_then(|post| SchemaStamp::of_collected(&post))
        }
        Some(SchemaStamp::FilesOnly(entries)) => entries
            .iter()
            .map(|(p, _)| regular_stat(p).map(|fs| (p.clone(), fs)))
            .collect::<Option<Vec<_>>>()
            .map(|post| SchemaStamp::FilesOnly(Arc::from(post))),
        None => None,
    };
    let verdict = verify_read_stamp(
        pre_stamp.is_some(),
        post_stamp.is_some(),
        pre_stamp == post_stamp,
    );

    let files: Vec<PathBuf> = collected.stamped.into_iter().map(|(p, _)| p).collect();
    let schema = Schema {
        index: Arc::new(index),
        files: Arc::new(files),
    };
    let (event, payload) = match (verdict, pre_stamp) {
        (StampVerdict::Consistent, Some(verified)) => (
            CommitEvent::StoreConsistent,
            Some((verified, schema.clone())),
        ),
        _ => (CommitEvent::StoreUncacheable, None),
    };
    commit_schema_slot(cache, manifest_dir, paths, observed_gen, event, payload);
    Ok(schema)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    fn stamp(secs: u64, len: u64) -> FileStamp {
        FileStamp {
            modified: SystemTime::UNIX_EPOCH + Duration::from_secs(secs),
            len,
        }
    }

    /// Bug 1 (`NoStaleOverwrite`): a slower thread reading v1 must not overwrite
    /// a newer v2 entry committed by a concurrent thread in `CONFIG`.
    #[test]
    fn config_concurrent_stale_overwrite_does_not_regress() {
        let cache = Arc::new(ConfigCache::default());
        let dir = PathBuf::from("/virtual/crate");
        let (t1_read_done_tx, t1_read_done_rx) = mpsc::channel();
        let (t2_done_tx, t2_done_rx) = mpsc::channel();

        let c1 = Arc::clone(&cache);
        let d1 = dir.clone();
        let t1 = std::thread::spawn(move || {
            crate_schema_with(
                &c1,
                &d1,
                |_| Some(stamp(1, 10)),
                |_| {
                    t1_read_done_tx.send(()).unwrap();
                    t2_done_rx.recv().unwrap();
                    Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned())
                },
            )
            .unwrap()
        });

        t1_read_done_rx.recv().unwrap();

        // Thread 2 reads newer v2 and commits it first.
        let (found2, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(2, 20)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v2.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found2.as_deref(), Some(&["v2.graphql".to_owned()][..]));

        // Let thread 1 finish its stale commit.
        t2_done_tx.send(()).unwrap();
        let _ = t1.join().unwrap();

        // A subsequent lookup at v2 must be a cache HIT returning v2 (not regressed to v1).
        let reads = AtomicUsize::new(0);
        let (found3, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(2, 20)),
            |_| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("[package.metadata.artemis]\nschema = \"v2.graphql\"\n".to_owned())
            },
        )
        .unwrap();
        assert_eq!(found3.as_deref(), Some(&["v2.graphql".to_owned()][..]));
        assert_eq!(
            reads.load(Ordering::SeqCst),
            0,
            "stale thread overwrote v2 cache entry with v1"
        );
    }

    /// Bug 1 (`NoStaleOverwrite`): a slower thread reading v1 must not overwrite
    /// a newer v2 entry committed by a concurrent thread in `CACHE`.
    #[test]
    fn schema_concurrent_stale_overwrite_does_not_regress() {
        let cache = Arc::new(SchemaCache::default());
        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];
        let (t1_read_done_tx, t1_read_done_rx) = mpsc::channel();
        let (t2_done_tx, t2_done_rx) = mpsc::channel();

        let c1 = Arc::clone(&cache);
        let d1 = dir.clone();
        let p1 = paths.clone();
        let t1 = std::thread::spawn(move || {
            load_cached_with(
                &c1,
                &d1,
                &p1,
                |_| Some(stamp(1, 10)),
                |root, out, _| {
                    out.push((root.to_owned(), Some(stamp(1, 10))));
                    Ok(())
                },
                |_, _| {
                    t1_read_done_tx.send(()).unwrap();
                    t2_done_rx.recv().unwrap();
                    Ok("type Query { v1: Int }".to_owned())
                },
            )
            .unwrap()
        });

        t1_read_done_rx.recv().unwrap();

        // Thread 2 loads and commits newer v2 first.
        let s2 = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(2, 20))));
                Ok(())
            },
            |_, _| Ok("type Query { v2: Int }".to_owned()),
        )
        .unwrap();
        assert!(s2.index.get("Query").unwrap().field("v2").is_some());

        // Let thread 1 finish its stale commit.
        t2_done_tx.send(()).unwrap();
        let _ = t1.join().unwrap();

        // Subsequent lookup at v2 must HIT cached v2 (no reload, no regression).
        let reads = AtomicUsize::new(0);
        let s3 = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(2, 20))));
                Ok(())
            },
            |_, _| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("type Query { v2: Int }".to_owned())
            },
        )
        .unwrap();
        assert!(s3.index.get("Query").unwrap().field("v2").is_some());
        assert_eq!(
            reads.load(Ordering::SeqCst),
            0,
            "stale thread overwrote v2 schema cache entry with v1"
        );
    }

    /// Bug 2 (`CacheStampMatchesContent`): concurrent edit between stat and read
    /// must not cache `(old_stamp, new_content)` in `CONFIG`.
    #[test]
    fn config_stat_before_read_toctou_does_not_cache_mismatched_pair() {
        let cache = ConfigCache::default();
        let dir = PathBuf::from("/virtual/crate");
        let stat_calls = AtomicUsize::new(0);
        // Pre-read stat sees stamp 1; disk mutates to stamp 2 before read_to_string.
        let (found, _) = crate_schema_with(
            &cache,
            &dir,
            |_| {
                let n = stat_calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    Some(stamp(1, 10))
                } else {
                    Some(stamp(2, 20))
                }
            },
            |_| Ok("[package.metadata.artemis]\nschema = \"v2.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found.as_deref(), Some(&["v2.graphql".to_owned()][..]));

        // If `(stamp 1, v2)` was mistakenly cached, a lookup observing stamp 1 would
        // get a false hit returning `v2`!
        let (found2, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(
            found2.as_deref(),
            Some(&["v1.graphql".to_owned()][..]),
            "TOCTOU cached mismatched (stamp 1, v2) pair"
        );
    }

    /// Bug 2 (`CacheStampMatchesContent`): concurrent edit between `collect_files`
    /// and `read_to_string` must not cache `(old_stamp, new_content)` in `CACHE`.
    #[test]
    fn schema_stat_before_read_toctou_does_not_cache_mismatched_pair() {
        let cache = SchemaCache::default();
        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];

        // collect_files captures stamp 1; disk mutates to stamp 2 before read_to_string.
        let s = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| Ok("type Query { v2: Int }".to_owned()),
        )
        .unwrap();
        assert!(s.index.get("Query").unwrap().field("v2").is_some());

        // A lookup observing stamp 1 must NOT get a false hit returning v2!
        let s2 = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(1, 10)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| Ok("type Query { v1: Int }".to_owned()),
        )
        .unwrap();
        assert!(
            s2.index.get("Query").unwrap().field("v1").is_some(),
            "TOCTOU cached mismatched (stamp 1, v2) schema pair"
        );
    }

    /// Bug 3 (`NoSentinelStampCached` + `NoFalseHitOnMissingOrUnreadable`):
    /// transient `metadata()` failure producing `None` followed by successful
    /// read must not cache a sentinel and cause a false hit when the file is later deleted.
    #[test]
    fn config_failed_metadata_never_caches_sentinel_or_false_hits_on_delete() {
        let cache = ConfigCache::default();
        let dir = PathBuf::from("/virtual/crate");

        // Call 1: metadata() transiently fails -> None, read_to_string succeeds.
        let (found1, _) = crate_schema_with(
            &cache,
            &dir,
            |_| None,
            |_| Ok("[package.metadata.artemis]\nschema = \"a.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found1.as_deref(), Some(&["a.graphql".to_owned()][..]));

        // Call 2: file is deleted (metadata() fails -> None, read fails).
        let res2 = crate_schema_with(
            &cache,
            &dir,
            |_| None,
            |_| Err("cannot read Cargo.toml: not found".to_owned()),
        );
        assert!(
            res2.is_err(),
            "deleted Cargo.toml got a false cache hit via unavailable stamp"
        );
    }

    /// Bug 4a (`NoStaleEntryRetainedOnError`): an error reloading a previously
    /// cached `CONFIG` entry must invalidate the stale entry.
    #[test]
    fn config_error_evicts_stale_entry() {
        let cache = ConfigCache::default();
        let dir = PathBuf::from("/virtual/crate");

        // Populate cache at stamp 1.
        let (found1, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found1.as_deref(), Some(&["v1.graphql".to_owned()][..]));

        // Disk is edited to invalid config (stamp 2) -> reload fails.
        let err = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(2, 20)),
            |_| Ok("[package.metadata.artemis]\nschema = 123\n".to_owned()),
        );
        assert!(err.is_err());

        // Even if a subsequent check sees stamp 1 again (e.g. coarse mtime / revert),
        // the stale entry must have been evicted so read is invoked.
        let reads = AtomicUsize::new(0);
        let _ = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned())
            },
        )
        .unwrap();
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "stale CONFIG entry was retained after an error"
        );
    }

    /// Bug 4a (`NoStaleEntryRetainedOnError`): an error reloading a previously
    /// cached `CACHE` entry must invalidate the stale entry.
    #[test]
    fn schema_error_evicts_stale_entry() {
        let cache = SchemaCache::default();
        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];

        // Populate cache at stamp 1.
        let _ = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(1, 10)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| Ok("type Query { v1: Int }".to_owned()),
        )
        .unwrap();

        // Disk is edited to invalid SDL (stamp 2) -> reload fails.
        let err = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(2, 20))));
                Ok(())
            },
            |_, _| Ok("type Query { broken".to_owned()),
        );
        assert!(err.is_err());

        // Subsequent check seeing stamp 1 must reload (stale entry evicted).
        let reads = AtomicUsize::new(0);
        let _ = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(1, 10)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("type Query { v1: Int }".to_owned())
            },
        )
        .unwrap();
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "stale CACHE entry was retained after an error"
        );
    }

    /// A stale thread whose reload fails after another thread already committed
    /// a newer valid entry must NOT evict the newer valid entry.
    #[test]
    fn stale_error_does_not_evict_newer_commit() {
        let cache = Arc::new(ConfigCache::default());
        let dir = PathBuf::from("/virtual/crate");
        let _ = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned()),
        )
        .unwrap();

        let (t1_started_tx, t1_started_rx) = mpsc::channel();
        let (t2_done_tx, t2_done_rx) = mpsc::channel();
        let c1 = Arc::clone(&cache);
        let d1 = dir.clone();
        let t1 = std::thread::spawn(move || {
            crate_schema_with(
                &c1,
                &d1,
                |_| Some(stamp(2, 20)),
                |_| {
                    t1_started_tx.send(()).unwrap();
                    t2_done_rx.recv().unwrap();
                    Err("transient read error on v2".to_owned())
                },
            )
        });

        t1_started_rx.recv().unwrap();

        // Thread 2 commits valid v3 while thread 1 is paused before failing.
        let (found3, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(3, 30)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v3.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found3.as_deref(), Some(&["v3.graphql".to_owned()][..]));

        t2_done_tx.send(()).unwrap();
        assert!(t1.join().unwrap().is_err());

        // Cached v3 must still be intact (HIT, 0 reads).
        let reads = AtomicUsize::new(0);
        let (found_hit, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(3, 30)),
            |_| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("[package.metadata.artemis]\nschema = \"v3.graphql\"\n".to_owned())
            },
        )
        .unwrap();
        assert_eq!(found_hit.as_deref(), Some(&["v3.graphql".to_owned()][..]));
        assert_eq!(reads.load(Ordering::SeqCst), 0);
    }

    /// Bug 4b (`PoisonDoesNotDisableCache`): a poisoned `CONFIG` mutex must
    /// recover instead of silently disabling caching forever.
    #[test]
    fn config_poisoned_mutex_recovers_and_caches() {
        let cache = Arc::new(ConfigCache::default());
        let poison_ref = Arc::clone(&cache);
        let _ = std::thread::spawn(move || {
            let _guard = poison_ref.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        assert!(cache.is_poisoned());

        let dir = PathBuf::from("/virtual/crate");
        let reads = AtomicUsize::new(0);
        for _ in 0..2 {
            let _ = crate_schema_with(
                &cache,
                &dir,
                |_| Some(stamp(1, 10)),
                |_| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    Ok("[package.metadata.artemis]\nschema = \"a.graphql\"\n".to_owned())
                },
            )
            .unwrap();
        }
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "poisoned CONFIG mutex disabled caching permanently"
        );
    }

    /// Bug 4b (`PoisonDoesNotDisableCache`): a poisoned `CACHE` mutex must
    /// recover instead of silently disabling caching forever.
    #[test]
    fn schema_poisoned_mutex_recovers_and_caches() {
        let cache = Arc::new(SchemaCache::default());
        let poison_ref = Arc::clone(&cache);
        let _ = std::thread::spawn(move || {
            let _guard = poison_ref.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        assert!(cache.is_poisoned());

        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];
        let reads = AtomicUsize::new(0);
        for _ in 0..2 {
            let _ = load_cached_with(
                &cache,
                &dir,
                &paths,
                |_| Some(stamp(1, 10)),
                |root, out, _| {
                    out.push((root.to_owned(), Some(stamp(1, 10))));
                    Ok(())
                },
                |_, _| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    Ok("type Query { ok: Int }".to_owned())
                },
            )
            .unwrap();
        }
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "poisoned CACHE mutex disabled caching permanently"
        );
    }

    /// Cache table respects `max_entries` bound and rejects pre-eviction stale
    /// commits via `absent_gen`.
    #[test]
    fn cache_table_eviction_bounds_growth_and_rejects_pre_eviction_commit() {
        let mut table: CacheTable<usize, u64, u64> = CacheTable::new(2);
        let gen0 = table.absent_gen;

        table.apply_commit(
            |&k| k == 1,
            || 1,
            gen0,
            CommitEvent::StoreConsistent,
            Some((1, 10)),
        );
        table.apply_commit(
            |&k| k == 2,
            || 2,
            gen0,
            CommitEvent::StoreConsistent,
            Some((2, 20)),
        );
        assert_eq!(table.entries.len(), 2);
        let key1_gen = table.entries[0].generation;

        // Inserting key 3 evicts key 1 and bumps absent_gen.
        table.apply_commit(
            |&k| k == 3,
            || 3,
            gen0,
            CommitEvent::StoreConsistent,
            Some((3, 30)),
        );
        assert_eq!(table.entries.len(), 2);
        assert!(table.entries.iter().all(|e| e.key != 1));

        // A stale commit for evicted key 1 (carrying key1_gen or gen0) is ignored.
        table.apply_commit(
            |&k| k == 1,
            || 1,
            key1_gen,
            CommitEvent::StoreConsistent,
            Some((1, 99)),
        );
        table.apply_commit(
            |&k| k == 1,
            || 1,
            gen0,
            CommitEvent::StoreConsistent,
            Some((1, 99)),
        );
        assert!(table.entries.iter().all(|e| e.key != 1));
    }

    #[test]
    fn parse_crate_config_single_line_and_literal_strings() {
        let basic = "[package]\nname = \"x\"\n\n[package.metadata.artemis]\nschema = \"schema/app.graphql\"\n";
        assert_eq!(
            parse_crate_config(basic).unwrap(),
            Some(vec!["schema/app.graphql".to_owned()])
        );

        let with_comment =
            "[package.metadata.artemis] # config\nschema = \"schema/#v1/app.graphql\" # inline\n";
        assert_eq!(
            parse_crate_config(with_comment).unwrap(),
            Some(vec!["schema/#v1/app.graphql".to_owned()])
        );

        let literal = "[package.metadata.artemis]\nschema = 'schema/app.graphql'\n";
        assert_eq!(
            parse_crate_config(literal).unwrap(),
            Some(vec!["schema/app.graphql".to_owned()])
        );

        let literal_backslash =
            "[package.metadata.artemis]\nschema = 'schema\\app.graphql' # win\n";
        assert_eq!(
            parse_crate_config(literal_backslash).unwrap(),
            Some(vec!["schema\\app.graphql".to_owned()])
        );

        let escaped = "[package.metadata.artemis]\nschema = \"dir\\\\\\\"a\\\".graphql\"\n";
        assert_eq!(
            parse_crate_config(escaped).unwrap(),
            Some(vec!["dir\\\"a\".graphql".to_owned()])
        );

        assert_eq!(
            parse_crate_config("[package]\nname = \"x\"\n").unwrap(),
            None
        );
        assert_eq!(
            parse_crate_config("[package.metadata.artemis.sub]\nschema = \"ignored.graphql\"\n")
                .unwrap(),
            None
        );
    }

    #[test]
    fn parse_crate_config_single_and_multiline_arrays() {
        let single_line = "[package.metadata.artemis]\nschema = [\"a.graphql\", 'b/'] # two\n";
        assert_eq!(
            parse_crate_config(single_line).unwrap(),
            Some(vec!["a.graphql".to_owned(), "b/".to_owned()])
        );

        let single_line_trailing = "[package.metadata.artemis]\nschema = ['a.graphql',]\n";
        assert_eq!(
            parse_crate_config(single_line_trailing).unwrap(),
            Some(vec!["a.graphql".to_owned()])
        );

        let multi_line = "\
[package]
name = \"demo\"

[package.metadata.artemis]
schema = [
    # base schema
    \"schema/globals.graphqls\", # inline comment with ]
    'schema/subgraph/', # trailing comma below
] # closing comment

[dependencies]
";
        assert_eq!(
            parse_crate_config(multi_line).unwrap(),
            Some(vec![
                "schema/globals.graphqls".to_owned(),
                "schema/subgraph/".to_owned(),
            ])
        );

        let multi_line_no_trailing_crlf = "[package.metadata.artemis]\r\nschema = [\r\n  \"a].graphql\",\r\n  'b#1.graphql'\r\n]\r\n";
        assert_eq!(
            parse_crate_config(multi_line_no_trailing_crlf).unwrap(),
            Some(vec!["a].graphql".to_owned(), "b#1.graphql".to_owned()])
        );
    }

    #[test]
    fn parse_crate_config_rejects_malformed_and_unterminated() {
        // Unterminated array at EOF
        let unterminated_eof = "[package.metadata.artemis]\nschema = [\n  \"a.graphql\",\n";
        let err = parse_crate_config(unterminated_eof).unwrap_err();
        assert!(err.contains("unterminated"), "{err}");

        // Unterminated array before next table header
        let unterminated_section =
            "[package.metadata.artemis]\nschema = [\n  \"a.graphql\",\n[dependencies]\n";
        let err = parse_crate_config(unterminated_section).unwrap_err();
        assert!(err.contains("unterminated"), "{err}");

        // Non-string array elements
        let non_string_int = "[package.metadata.artemis]\nschema = [\"a.graphql\", 123]\n";
        let err = parse_crate_config(non_string_int).unwrap_err();
        assert!(
            err.contains("must be strings") && err.contains("123"),
            "{err}"
        );

        let non_string_bool = "[package.metadata.artemis]\nschema = [true]\n";
        let err = parse_crate_config(non_string_bool).unwrap_err();
        assert!(
            err.contains("must be strings") && err.contains("true"),
            "{err}"
        );

        // Empty array
        let empty = "[package.metadata.artemis]\nschema = [\n  # nothing here\n]\n";
        let err = parse_crate_config(empty).unwrap_err();
        assert!(err.contains("empty"), "{err}");

        // Missing comma between elements
        let missing_comma = "[package.metadata.artemis]\nschema = [\"a.graphql\" \"b.graphql\"]\n";
        let err = parse_crate_config(missing_comma).unwrap_err();
        assert!(err.contains("missing `,`"), "{err}");

        // Leading or double comma
        let leading_comma = "[package.metadata.artemis]\nschema = [, \"a.graphql\"]\n";
        assert!(parse_crate_config(leading_comma).is_err());

        let double_comma =
            "[package.metadata.artemis]\nschema = [\"a.graphql\", , \"b.graphql\"]\n";
        assert!(parse_crate_config(double_comma).is_err());

        // Unterminated strings
        assert!(parse_crate_config("[package.metadata.artemis]\nschema = \"a.graphql\n").is_err());
        assert!(parse_crate_config("[package.metadata.artemis]\nschema = 'a.graphql\n").is_err());
        assert!(parse_crate_config("[package.metadata.artemis]\nschema = ['a.graphql]\n").is_err());

        // Non-string scalar & trailing garbage
        assert!(parse_crate_config("[package.metadata.artemis]\nschema = 123\n").is_err());
        assert!(parse_crate_config("[package.metadata.artemis]\nschema = \n").is_err());
        assert!(
            parse_crate_config("[package.metadata.artemis]\nschema = \"a.graphql\" extra\n")
                .is_err()
        );
        assert!(
            parse_crate_config("[package.metadata.artemis]\nschema = [\"a.graphql\"] extra\n")
                .is_err()
        );
    }

    #[test]
    fn parse_crate_config_skips_other_keys_values_structurally() {
        // A nested array element on its own line used to read as a `[table]`
        // header and silently drop `schema`.
        let nested_array = "\
[package.metadata.artemis]
pairs = [
  [\"a\", \"b\"]
]
schema = \"schema/app.graphql\"
";
        assert_eq!(
            parse_crate_config(nested_array).unwrap(),
            Some(vec!["schema/app.graphql".to_owned()])
        );

        // Multi-line strings of other keys may contain `schema = ...` and
        // `[header]` lines (and up to two quotes before the delimiter).
        let multi_line_strings = r#"
[package]
description = """
[package.metadata.artemis]
schema = "evil-basic.graphql"
"""
readme = '''
[package.metadata.artemis]
schema = 'evil-literal.graphql'
'''

[package.metadata.artemis]
notes = """quoted \""" inside"""""
more = '''x'''''
schema = "real.graphql"
"#;
        assert_eq!(
            parse_crate_config(multi_line_strings).unwrap(),
            Some(vec!["real.graphql".to_owned()])
        );

        // `#`, `[`, `]` and `=` inside other keys' strings, inline tables, and
        // a multi-line array with comments containing brackets.
        let tricky = r##"
[package.metadata.artemis]
a = "# not a comment [x] schema = 'no'"
b = { c = "]", d = [1, 2] } # ]
e = [ # [
  'f]', "g#",
]
schema = ["foo#bar.graphql", 'baz]#.graphql']
after = "ignored"
"##;
        assert_eq!(
            parse_crate_config(tricky).unwrap(),
            Some(vec![
                "foo#bar.graphql".to_owned(),
                "baz]#.graphql".to_owned()
            ])
        );

        // A later table, an array of tables, and a same-named key in another
        // table never match.
        assert_eq!(
            parse_crate_config(
                "[package.metadata.artemis]\n[package.metadata.other]\nschema = \"x\"\n"
            )
            .unwrap(),
            None
        );
        assert_eq!(
            parse_crate_config("[[package.metadata.artemis]]\nschema = \"x\"\n").unwrap(),
            None
        );
        assert_eq!(
            parse_crate_config("schema = \"x\"\n[package.metadata.artemis]\n").unwrap(),
            None
        );
    }

    #[test]
    fn parse_crate_config_dotted_and_quoted_keys() {
        let expected = Some(vec!["a.graphql".to_owned()]);
        for toml in [
            "[package.metadata]\nartemis.schema = \"a.graphql\"\n",
            "[package]\nmetadata.artemis.schema = 'a.graphql'\n",
            "package.metadata.artemis.schema = [\"a.graphql\"]\n",
            "[ package . metadata . \"artemis\" ]\n\"schema\" = \"a.graphql\"\n",
            "[package.'metadata'.artemis]\n'schema' = 'a.graphql'\n",
        ] {
            assert_eq!(parse_crate_config(toml).unwrap(), expected, "{toml}");
        }

        // A quoted segment containing a dot is one segment.
        assert_eq!(
            parse_crate_config("[\"package.metadata\".artemis]\nschema = \"a\"\n").unwrap(),
            None
        );

        // An inline table is reported instead of silently ignored.
        let err =
            parse_crate_config("[package.metadata]\nartemis = { schema = \"a\" }\n").unwrap_err();
        assert!(err.contains("inline table"), "{err}");
    }

    #[test]
    fn parse_crate_config_string_escapes_and_empty_paths() {
        assert_eq!(
            parse_crate_config(
                "[package.metadata.artemis]\nschema = \"sch\\u0065ma/\\U0001F600.graphql\"\n"
            )
            .unwrap(),
            Some(vec!["schema/\u{1F600}.graphql".to_owned()])
        );
        for bad in [
            r#"schema = "a\q.graphql""#,
            r#"schema = "a\u12.graphql""#,
            r#"schema = "a\uD800.graphql""#,
        ] {
            let toml = format!("[package.metadata.artemis]\n{bad}\n");
            assert!(parse_crate_config(&toml).is_err(), "{bad}");
        }

        for empty in [r#"schema = """#, "schema = ''", r#"schema = ["a", ""]"#] {
            let toml = format!("[package.metadata.artemis]\n{empty}\n");
            let err = parse_crate_config(&toml).unwrap_err();
            assert!(err.contains("must not be empty"), "{empty}: {err}");
        }

        for multi in [r#"schema = """a.graphql""""#, "schema = '''a.graphql'''"] {
            let toml = format!("[package.metadata.artemis]\n{multi}\n");
            let err = parse_crate_config(&toml).unwrap_err();
            assert!(err.contains("multi-line"), "{multi}: {err}");
        }
    }

    #[test]
    fn parse_crate_config_never_panics_on_truncated_input() {
        let full = r#"
[package.metadata]
x = ["é", '''ü''', { y = """z""" }, ä] # ä
[package.metadata.artemis]
schema = [
  "a\u00e9.graphql", # é
  'b/',
]
"#;
        for (idx, _) in full.char_indices() {
            let _ = parse_crate_config(&full[..idx]);
        }
        assert_eq!(
            parse_crate_config(full).unwrap(),
            Some(vec!["a\u{e9}.graphql".to_owned(), "b/".to_owned()])
        );
    }

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            static COUNTER: AtomicUsize = AtomicUsize::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let dir = std::env::temp_dir().join(format!(
                "artemis-sdl-cache-{tag}-{}-{n}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).expect("create temp dir");
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn directory_cache_detects_added_and_removed_sdl_files() {
        let tmp = TempDir::new("dir-add-remove");
        let schema_dir = tmp.path().join("schema");
        let nested_dir = schema_dir.join("sub");
        std::fs::create_dir_all(&nested_dir).unwrap();
        std::fs::write(
            schema_dir.join("a.graphql"),
            "type Query { hello: String! }",
        )
        .unwrap();

        let cache = SchemaCache::default();
        let paths = vec!["schema".to_owned()];
        let reads = AtomicUsize::new(0);
        let load = || {
            load_cached_with(
                &cache,
                tmp.path(),
                &paths,
                regular_file_stamp,
                collect_files,
                |f, name| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    std::fs::read_to_string(f)
                        .map_err(|e| format!("cannot read schema file {name}: {e}"))
                },
            )
        };

        // 1. Initial load sees Query only.
        let s1 = load().unwrap();
        assert!(s1.index.get("Query").is_some());
        assert!(s1.index.get("User").is_none());
        assert_eq!(reads.load(Ordering::SeqCst), 1);

        // 2. Second load with unchanged directory is a cache HIT (0 extra reads).
        let s2 = load().unwrap();
        assert!(s2.index.get("Query").is_some());
        assert_eq!(reads.load(Ordering::SeqCst), 1);

        // 3. Adding a non-SDL file does not invalidate the cache.
        std::fs::write(schema_dir.join("README.md"), "not graphql").unwrap();
        let _ = load().unwrap();
        assert_eq!(reads.load(Ordering::SeqCst), 1);

        // 4. Adding a new .graphql file invalidates the cache and picks up User.
        let b_file = schema_dir.join("b.graphql");
        std::fs::write(&b_file, "type User { id: ID! }").unwrap();
        let s3 = load().unwrap();
        assert!(s3.index.get("User").is_some(), "added file not picked up");
        assert_eq!(reads.load(Ordering::SeqCst), 3);

        // 5. Adding a .graphqls file in a nested subdirectory also invalidates.
        let nested_file = nested_dir.join("c.graphqls");
        std::fs::write(&nested_file, "type Post { title: String! }").unwrap();
        let s4 = load().unwrap();
        assert!(
            s4.index.get("Post").is_some(),
            "nested added file not picked up"
        );
        assert_eq!(reads.load(Ordering::SeqCst), 6);

        // 6. Removing b.graphql invalidates the cache and drops User.
        std::fs::remove_file(&b_file).unwrap();
        let s5 = load().unwrap();
        assert!(
            s5.index.get("User").is_none(),
            "removed file type still present in cached schema"
        );
        assert!(s5.index.get("Post").is_some());
        assert_eq!(reads.load(Ordering::SeqCst), 8);

        // 7. Renaming a file (same size and mtime) changes the enumeration.
        let renamed = schema_dir.join("z.gql");
        std::fs::rename(schema_dir.join("a.graphql"), &renamed).unwrap();
        let s6 = load().unwrap();
        assert!(s6.index.get("Query").is_some());
        assert!(
            s6.files.iter().any(|f| f == &renamed),
            "renamed file not picked up: {:?}",
            s6.files
        );
        assert_eq!(reads.load(Ordering::SeqCst), 10);
        let _ = load().unwrap();
        assert_eq!(reads.load(Ordering::SeqCst), 10, "unchanged after rename");

        // 8. An empty new subdirectory adds no SDL file; one with a file does.
        let deeper = nested_dir.join("deeper");
        std::fs::create_dir_all(&deeper).unwrap();
        let _ = load().unwrap();
        assert_eq!(reads.load(Ordering::SeqCst), 10);
        std::fs::write(deeper.join("d.graphql"), "type Deep { x: Int }").unwrap();
        let s7 = load().unwrap();
        assert!(s7.index.get("Deep").is_some());
        assert_eq!(reads.load(Ordering::SeqCst), 13);

        // 9. Deleting a whole nested subdirectory drops its types.
        std::fs::remove_dir_all(&nested_dir).unwrap();
        let s8 = load().unwrap();
        assert!(s8.index.get("Post").is_none());
        assert!(s8.index.get("Deep").is_none());
        assert!(s8.index.get("Query").is_some());
        assert_eq!(reads.load(Ordering::SeqCst), 14);

        // 10. Removing all SDL files returns an error and invalidates the slot.
        std::fs::remove_file(&renamed).unwrap();
        assert!(load().is_err());
        let (_, cached) = lookup_schema_slot(&cache, tmp.path(), &paths);
        assert!(cached.is_none(), "failed load left a cached schema");
    }

    #[test]
    fn directory_cache_toctou_file_added_during_read_is_uncacheable() {
        let tmp = TempDir::new("dir-toctou");
        let schema_dir = tmp.path().join("schema");
        std::fs::create_dir_all(&schema_dir).unwrap();
        std::fs::write(
            schema_dir.join("a.graphql"),
            "type Query { hello: String! }",
        )
        .unwrap();

        let cache = SchemaCache::default();
        let paths = vec!["schema".to_owned()];
        let injected = AtomicUsize::new(0);
        let b_file = schema_dir.join("b.graphql");

        // During read of a.graphql, concurrently add b.graphql to the directory.
        let s1 = load_cached_with(
            &cache,
            tmp.path(),
            &paths,
            regular_file_stamp,
            collect_files,
            |f, name| {
                if injected.fetch_add(1, Ordering::SeqCst) == 0 {
                    std::fs::write(&b_file, "type AddedMidRead { id: ID! }").unwrap();
                }
                std::fs::read_to_string(f)
                    .map_err(|e| format!("cannot read schema file {name}: {e}"))
            },
        )
        .unwrap();
        assert!(s1.index.get("AddedMidRead").is_none());

        // The slot must NOT have cached the stale pre-addition snapshot.
        let (_, cached) = lookup_schema_slot(&cache, tmp.path(), &paths);
        assert!(
            cached.is_none(),
            "TOCTOU directory addition cached a stale snapshot"
        );

        // Next load picks up the newly added file and caches it cleanly.
        let s2 = load_cached_with(
            &cache,
            tmp.path(),
            &paths,
            regular_file_stamp,
            collect_files,
            |f, name| {
                std::fs::read_to_string(f)
                    .map_err(|e| format!("cannot read schema file {name}: {e}"))
            },
        )
        .unwrap();
        assert!(s2.index.get("AddedMidRead").is_some());
    }

    /// Bug 1 (`NoMissingRootPanic`): an explicit `schema { query: MissingQuery }`
    /// must not leave `index.root(Root::Query)` pointing at an unindexed type.
    #[test]
    fn schema_index_missing_explicit_root_is_not_reported_as_valid_root() {
        let index = SchemaIndex::parse(&[("s.graphql", "schema { query: MissingQuery }")]).unwrap();
        assert_eq!(index.root(Root::Query), None);
        assert!(index.get("MissingQuery").is_none());
    }

    /// Bug 2 (`ExplicitSchemaIgnoresDefaults`): once an explicit `schema { ... }`
    /// block is present, default-named `type Mutation` and `type Subscription`
    /// are ordinary object types, NOT root operation types.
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

    /// Bug 3 (`ResolvedRootIsObject`): non-Object types named `Query`, `Mutation`,
    /// or `Subscription` must never be bound as implicit defaults, and non-Object
    /// explicit roots (`schema { query: MyInput }`, `interface`, built-in scalar)
    /// must never be returned by `root()`.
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

    /// Table-driven verification pinning every `(RootState, RootEvent)` transition
    /// and `finish` from both states against `spec/SchemaIndex.tla`. Events after
    /// `finish` do not compile (it consumes the state).
    #[test]
    #[allow(clippy::too_many_lines)]
    fn root_state_transition_table_agrees_with_model() {
        let bind_schema = |root, name| RootEvent::BindSchema(root, CompactStr::new(name));
        let bind_ext = |root, name| RootEvent::BindExt(root, CompactStr::new(name));
        let s = CompactStr::new;

        // 1. Implicit + BindExt: Unbound -> Bound -> Duplicate (absorbing, first-wins).
        let imp_bound = RootState::new().transition(bind_ext(Root::Mutation, "CustomM"));
        assert_eq!(
            imp_bound,
            RootState::Implicit {
                declared: [
                    ExtRoot::Unbound,
                    ExtRoot::Bound(s("CustomM")),
                    ExtRoot::Unbound,
                ],
            }
        );

        let imp_dup = imp_bound
            .clone()
            .transition(bind_ext(Root::Mutation, "OtherM"));
        assert_eq!(
            imp_dup,
            RootState::Implicit {
                declared: [
                    ExtRoot::Unbound,
                    ExtRoot::Duplicate {
                        first: s("CustomM"),
                        duplicate: s("OtherM"),
                    },
                    ExtRoot::Unbound,
                ],
            }
        );
        // Third BindExt preserves original first and duplicate.
        assert_eq!(
            imp_dup
                .clone()
                .transition(bind_ext(Root::Mutation, "ThirdM")),
            imp_dup
        );

        // 2. Implicit + SchemaDef promotes ExtRoot -> ExplicitRoot preserving bindings.
        let exp_from_ext = imp_bound.clone().transition(RootEvent::SchemaDef);
        assert_eq!(
            exp_from_ext,
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::FromExt(s("CustomM")),
                    ExplicitRoot::Unbound,
                ],
            }
        );
        // Duplicate SchemaDef in Explicit is idempotent and keeps bindings.
        assert_eq!(
            exp_from_ext.clone().transition(RootEvent::SchemaDef),
            exp_from_ext
        );

        let exp_dup_from_ext = imp_dup.clone().transition(RootEvent::SchemaDef);
        assert_eq!(
            exp_dup_from_ext,
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::DuplicateFromExt {
                        first: s("CustomM"),
                        duplicate: s("OtherM"),
                    },
                    ExplicitRoot::Unbound,
                ],
            }
        );

        // 3. Implicit + BindSchema promotes to Explicit directly with schema precedence.
        assert_eq!(
            RootState::new().transition(bind_schema(Root::Query, "SchemaQ")),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::FromSchema(s("SchemaQ")),
                    ExplicitRoot::Unbound,
                    ExplicitRoot::Unbound,
                ],
            }
        );
        assert_eq!(
            imp_bound
                .clone()
                .transition(bind_schema(Root::Mutation, "SchemaM")),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::DuplicateFromSchema {
                        first: s("SchemaM"),
                        duplicate: s("CustomM"),
                    },
                    ExplicitRoot::Unbound,
                ],
            }
        );
        assert_eq!(
            imp_dup
                .clone()
                .transition(bind_schema(Root::Mutation, "SchemaM")),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::DuplicateFromSchema {
                        first: s("SchemaM"),
                        duplicate: s("CustomM"),
                    },
                    ExplicitRoot::Unbound,
                ],
            }
        );

        // 4. Explicit + BindSchema and Explicit + BindExt across all 5 ExplicitRoot states.
        let exp_schema = RootState::new()
            .transition(RootEvent::SchemaDef)
            .transition(bind_schema(Root::Query, "SchemaQ"));
        let exp_schema_dup = exp_schema
            .clone()
            .transition(bind_schema(Root::Query, "SchemaQ2"));
        assert_eq!(
            exp_schema_dup,
            RootState::Explicit {
                declared: [
                    ExplicitRoot::DuplicateFromSchema {
                        first: s("SchemaQ"),
                        duplicate: s("SchemaQ2"),
                    },
                    ExplicitRoot::Unbound,
                    ExplicitRoot::Unbound,
                ],
            }
        );
        assert_eq!(
            exp_schema_dup
                .clone()
                .transition(bind_schema(Root::Query, "SchemaQ3")),
            exp_schema_dup
        );
        assert_eq!(
            exp_schema_dup
                .clone()
                .transition(bind_ext(Root::Query, "ExtQ")),
            exp_schema_dup
        );
        assert_eq!(
            exp_schema.transition(bind_ext(Root::Query, "ExtQ")),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::DuplicateFromSchema {
                        first: s("SchemaQ"),
                        duplicate: s("ExtQ"),
                    },
                    ExplicitRoot::Unbound,
                    ExplicitRoot::Unbound,
                ],
            }
        );
        assert_eq!(
            exp_from_ext
                .clone()
                .transition(bind_schema(Root::Mutation, "SchemaM")),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::DuplicateFromSchema {
                        first: s("SchemaM"),
                        duplicate: s("CustomM"),
                    },
                    ExplicitRoot::Unbound,
                ],
            }
        );
        assert_eq!(
            exp_dup_from_ext
                .clone()
                .transition(bind_schema(Root::Mutation, "SchemaM")),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::DuplicateFromSchema {
                        first: s("SchemaM"),
                        duplicate: s("CustomM"),
                    },
                    ExplicitRoot::Unbound,
                ],
            }
        );
        assert_eq!(
            exp_dup_from_ext
                .clone()
                .transition(bind_ext(Root::Mutation, "ThirdM")),
            exp_dup_from_ext
        );

        // 5. Implicit finish applies default Object for unbound slots, keeps
        //    explicit Bind/Duplicate for bound slots, and leaves non-Object defaults Unset.
        let lookup = |name: &str| match name {
            "Query" => Some((0, Kind::Object)),
            "Mutation" => Some((1, Kind::Object)),
            "CustomM" => Some((2, Kind::Object)),
            "Subscription" => Some((3, Kind::Enum)),
            "SchemaQ" => Some((4, Kind::Object)),
            _ => None,
        };
        assert_eq!(
            imp_bound.finish(lookup),
            [RootSlot::Valid(0), RootSlot::Valid(2), RootSlot::Unset]
        );
        assert_eq!(
            imp_dup.finish(lookup),
            [
                RootSlot::Valid(0),
                RootSlot::Duplicate {
                    first: PrimaryRootSlot::Valid(2),
                    duplicate: s("OtherM"),
                },
                RootSlot::Unset,
            ]
        );

        // 6. Explicit finish never binds default Query/Mutation/Subscription.
        assert_eq!(
            exp_from_ext.finish(lookup),
            [RootSlot::Unset, RootSlot::Valid(2), RootSlot::Unset]
        );
        assert_eq!(
            exp_schema_dup.finish(lookup),
            [
                RootSlot::Duplicate {
                    first: PrimaryRootSlot::Valid(4),
                    duplicate: s("SchemaQ2"),
                },
                RootSlot::Unset,
                RootSlot::Unset,
            ]
        );

        // 7. Missing explicit binding produces Missing; duplicate with missing
        //    first produces Duplicate { first: Missing, .. }.
        assert_eq!(
            RootState::new()
                .transition(bind_ext(Root::Subscription, "GhostSub"))
                .finish(|_| None),
            [
                RootSlot::Unset,
                RootSlot::Unset,
                RootSlot::Missing(s("GhostSub")),
            ]
        );
        assert_eq!(
            RootState::new()
                .transition(bind_schema(Root::Query, "GhostQ"))
                .transition(bind_ext(Root::Query, "SchemaQ"))
                .finish(lookup),
            [
                RootSlot::Duplicate {
                    first: PrimaryRootSlot::Missing(s("GhostQ")),
                    duplicate: s("SchemaQ"),
                },
                RootSlot::Unset,
                RootSlot::Unset,
            ]
        );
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

    /// Pins first-wins duplicate root operation binding across `schema`,
    /// `extend schema`, same-block duplicates, and document orderings against
    /// `spec/SchemaIndex.tla` and `artemis-core`.
    #[test]
    fn schema_index_duplicate_roots_keep_first_wins_and_record_duplicate() {
        // 1. `schema { query: A }` + `extend schema { query: B }` in both orders.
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

        // 2. Duplicate inside one `schema` block.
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

        // 3. Duplicate across two `extend schema` blocks preserves implicit `Query`.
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

        // 4. Missing / non-Object first + valid second never exposes second as valid root.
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

    /// A repeated `schema { ... }` definition is ignored like in
    /// `artemis-core`: it neither displaces an `extend schema` root nor binds
    /// an operation nothing else declares.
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

    /// Order-independence & `Schema` vs `SchemaExtension` semantics pinned
    /// against `spec/SchemaIndex.tla`.
    #[test]
    fn schema_index_order_independence_agrees_with_model() {
        // SchemaExtension without Schema keeps Implicit defaults for unbound ops.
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

        // Schema + SchemaExtension in either order suppresses default Subscription
        // and recognizes a shared root for both Query and Mutation.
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

        // Directive-only `extend schema` (Apollo Federation v2) + `extend type Query`
        // keeps Query bound as default Object root.
        let fed_sdl = r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@key"])
            extend type Query { me: String }
        "#;
        let fed_index = SchemaIndex::parse(&[("fed.graphql", fed_sdl)]).unwrap();
        assert_eq!(fed_index.root(Root::Query), Some("Query"));
        assert_eq!(fed_index.root(Root::Mutation), None);

        // `extend schema { mutation: MissingM }` without `schema { ... }` still
        // preserves implicit `Query` while classifying `Mutation` as `Missing`.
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

        // Explicit `schema { query: Query }` suppresses implicit Mutation/Subscription.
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

    /// Mismatched-kind definitions/extensions do not corrupt an existing type's
    /// kind or fields, and built-in scalars cannot be overwritten as Objects.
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

        // Built-in scalar `String` cannot be redefined as an Object type.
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

        // Valid Object definition + Object extension merges in both orders.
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

    /// A definition decides its type's kind wherever it appears: an extension
    /// of another kind listed first (e.g. in an earlier schema file) must not
    /// claim the name and drop the definition.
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

        // Matching extensions survive a mismatched one, in every position.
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
