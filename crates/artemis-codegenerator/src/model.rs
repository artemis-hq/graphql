//! The merged schema the generator works from: every SDL source parsed,
//! definitions and extensions merged (as `artemis-server` merges them,
//! including federation subgraphs that extend types they do not define),
//! references checked, and federation `@key`s and `@external`s recorded.

use std::fmt::{self, Write as _};

use artemis_core::Value;
use artemis_parser::{self as ast, CompactStr, OperationType};

use crate::arena::{IdxRange, StrArena, Sym};
use crate::error::{Diagnostic, Location};
use crate::hash::{FxBuildHasher, FxHashMap, FxHashSet};
use crate::source::Source;

/// A position in one of the sources, resolved to a line and column only
/// when a diagnostic needs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Pos {
    pub(crate) source: usize,
    pub(crate) offset: u32,
}

/// A type reference (`Named`, `Named!`, `[T]`, `[T!]`, `[T]!`, `[T!]!`, or
/// nested lists).
///
/// Flattening `NonNull` and 1-D lists onto `Sym` avoids `Box` heap allocations
/// for every scalar/object type and every non-nested list (nearly 100% of
/// fields in real schemas), while keeping `size_of::<TypeRef>() == 16`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TypeRef {
    Named(Sym),
    NonNullNamed(Sym),
    ListNamed(Sym),
    ListNonNullNamed(Sym),
    NonNullListNamed(Sym),
    NonNullListNonNullNamed(Sym),
    List(Box<TypeRef>),
    NonNullList(Box<TypeRef>),
}

impl TypeRef {
    fn from_ast(ty: ast::Type, arena: &mut StrArena) -> Self {
        match ty {
            ast::Type::Named(n) => Self::Named(arena.push(n.value.as_str())),
            ast::Type::NonNullNamed { name, .. } => {
                Self::NonNullNamed(arena.push(name.value.as_str()))
            }
            ast::Type::List { inner, .. } => match Self::from_ast(*inner, arena) {
                Self::Named(s) => Self::ListNamed(s),
                Self::NonNullNamed(s) => Self::ListNonNullNamed(s),
                other => Self::List(Box::new(other)),
            },
            ast::Type::NonNullList { inner, .. } => match Self::from_ast(*inner, arena) {
                Self::Named(s) => Self::NonNullListNamed(s),
                Self::NonNullNamed(s) => Self::NonNullListNonNullNamed(s),
                other => Self::NonNullList(Box::new(other)),
            },
        }
    }

    /// The named type handle at the bottom of the wrappers.
    #[inline]
    pub(crate) fn base_sym(&self) -> Sym {
        match self {
            Self::Named(n)
            | Self::NonNullNamed(n)
            | Self::ListNamed(n)
            | Self::ListNonNullNamed(n)
            | Self::NonNullListNamed(n)
            | Self::NonNullListNonNullNamed(n) => *n,
            Self::List(inner) | Self::NonNullList(inner) => inner.base_sym(),
        }
    }

    /// The named type at the bottom of the wrappers.
    #[inline]
    pub(crate) fn base<'a>(&self, arena: &'a StrArena) -> &'a str {
        arena.get(self.base_sym())
    }

    /// Is the outermost wrapper non-null (`T!` or `[T]!`)?
    #[inline]
    pub(crate) const fn is_non_null(&self) -> bool {
        matches!(
            self,
            Self::NonNullNamed(_)
                | Self::NonNullListNamed(_)
                | Self::NonNullListNonNullNamed(_)
                | Self::NonNullList(_)
        )
    }

    /// The item type of a list type (`[T]`, `[T]!`), `None` if it is not a
    /// list.
    #[inline]
    pub(crate) fn list_item(&self) -> Option<Self> {
        match self {
            Self::Named(_) | Self::NonNullNamed(_) => None,
            Self::ListNamed(n) | Self::NonNullListNamed(n) => Some(Self::Named(*n)),
            Self::ListNonNullNamed(n) | Self::NonNullListNonNullNamed(n) => {
                Some(Self::NonNullNamed(*n))
            }
            Self::List(item) | Self::NonNullList(item) => Some((**item).clone()),
        }
    }

    /// Does a list wrap the named type?
    #[inline]
    pub(crate) const fn has_list(&self) -> bool {
        !matches!(self, Self::Named(_) | Self::NonNullNamed(_))
    }

    pub(crate) const fn display<'a>(&'a self, arena: &'a StrArena) -> TypeRefDisplay<'a> {
        TypeRefDisplay { ty: self, arena }
    }
}

pub(crate) struct TypeRefDisplay<'a> {
    ty: &'a TypeRef,
    arena: &'a StrArena,
}

impl fmt::Display for TypeRefDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.ty {
            TypeRef::Named(n) => f.write_str(self.arena.get(*n)),
            TypeRef::NonNullNamed(n) => write!(f, "{}!", self.arena.get(*n)),
            TypeRef::ListNamed(n) => write!(f, "[{}]", self.arena.get(*n)),
            TypeRef::ListNonNullNamed(n) => write!(f, "[{}!]", self.arena.get(*n)),
            TypeRef::NonNullListNamed(n) => write!(f, "[{}]!", self.arena.get(*n)),
            TypeRef::NonNullListNonNullNamed(n) => write!(f, "[{}!]!", self.arena.get(*n)),
            TypeRef::List(inner) => write!(f, "[{}]", inner.display(self.arena)),
            TypeRef::NonNullList(inner) => write!(f, "[{}]!", inner.display(self.arena)),
        }
    }
}

/// A default value on an input field or argument, with its GraphQL text for
/// documentation and its source position for diagnostics.
#[derive(Debug, Clone)]
pub(crate) struct DefaultValue {
    pub(crate) value: Value,
    pub(crate) text: Sym,
    pub(crate) pos: Pos,
}

/// An argument or input field.
#[derive(Debug, Clone)]
pub(crate) struct InputValue {
    pub(crate) name: Sym,
    pub(crate) description: Option<Sym>,
    pub(crate) ty: TypeRef,
    pub(crate) ty_pos: Pos,
    pub(crate) default: Option<DefaultValue>,
    pub(crate) deprecated: Option<Sym>,
    pub(crate) pos: Pos,
}

/// A field of an object or interface.
#[derive(Debug, Clone)]
pub(crate) struct Field {
    pub(crate) name: Sym,
    pub(crate) description: Option<Sym>,
    /// Range into [`Model::all_args`].
    pub(crate) args: IdxRange,
    pub(crate) ty: TypeRef,
    pub(crate) ty_pos: Pos,
    pub(crate) deprecated: Option<Sym>,
    /// Federation `@external` in a federation subgraph: its value comes
    /// from the representation (always `false` outside one).
    pub(crate) external: bool,
    pub(crate) pos: Pos,
}

/// A value of an enum type.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EnumValue {
    pub(crate) name: Sym,
    pub(crate) description: Option<Sym>,
    pub(crate) deprecated: Option<Sym>,
}

/// One federation `@key`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Key {
    pub(crate) fields: Sym,
    pub(crate) resolvable: bool,
    pub(crate) pos: Pos,
}

/// The kind of a named type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Scalar,
    Object,
    Interface,
    Union,
    Enum,
    InputObject,
}

impl Kind {
    pub(crate) const fn describe(self) -> &'static str {
        match self {
            Self::Scalar => "a scalar",
            Self::Object => "an object type",
            Self::Interface => "an interface",
            Self::Union => "a union",
            Self::Enum => "an enum",
            Self::InputObject => "an input object type",
        }
    }

    const fn is_output(self) -> bool {
        !matches!(self, Self::InputObject)
    }

    const fn is_input(self) -> bool {
        matches!(self, Self::Scalar | Self::Enum | Self::InputObject)
    }
}

/// A named type: its definition merged with every extension.
#[derive(Debug, Clone)]
pub(crate) struct TypeDef {
    pub(crate) name: Sym,
    pub(crate) kind: Kind,
    pub(crate) description: Option<Sym>,
    pub(crate) pos: Pos,
    /// A built-in scalar (`Int`, `Float`, `String`, `Boolean`, `ID`).
    pub(crate) builtin: bool,
    /// Seen as a definition (not only extended).
    defined: bool,
    pub(crate) fields: Vec<Field>,
    pub(crate) implements: Vec<(Sym, Pos)>,
    pub(crate) members: Vec<(Sym, Pos)>,
    pub(crate) values: Vec<EnumValue>,
    pub(crate) input_fields: Vec<InputValue>,
    pub(crate) keys: Vec<Key>,
    pub(crate) one_of: bool,
}

impl TypeDef {
    fn new(name: Sym, kind: Kind, pos: Pos) -> Self {
        Self {
            name,
            kind,
            description: None,
            pos,
            builtin: false,
            defined: false,
            fields: Vec::new(),
            implements: Vec::new(),
            members: Vec::new(),
            values: Vec::new(),
            input_fields: Vec::new(),
            keys: Vec::new(),
            one_of: false,
        }
    }

    #[inline]
    pub(crate) fn field(&self, name: &str, arena: &StrArena) -> Option<&Field> {
        self.fields.iter().find(|f| arena.get(f.name) == name)
    }

    /// Is this an entity whose representations the router sends here?
    pub(crate) fn is_resolvable_entity(&self) -> bool {
        self.keys.iter().any(|k| k.resolvable)
    }
}

const BUILTIN_SCALARS: [&str; 5] = ["Int", "Float", "String", "Boolean", "ID"];

/// Whether the schema is a plain GraphQL schema or an Apollo Federation
/// subgraph, detected up front across every document before merging types so
/// federation type skipping and `@external` handling are order-independent
/// (spec/ModelBuild.tla).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum FederationMode {
    #[default]
    Plain,
    /// Apollo Federation v1 (detected from `@key` or `@extends` on any type or
    /// type extension).
    V1,
    /// Apollo Federation v2 (detected from `@link(url: "...specs.apollo.dev/federation/...")`).
    V2,
}

impl FederationMode {
    #[inline]
    pub(crate) const fn is_federated(self) -> bool {
        !matches!(self, Self::Plain)
    }
}

/// One explicit root operation binding (`op: TypeName`) with its source
/// position for duplicate-root diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RootBinding {
    pub(crate) sym: Sym,
    pub(crate) pos: Pos,
}

/// Per-operation binding slot while [`RootState`] is [`RootState::Implicit`]:
/// no `schema { ... }` definition has been seen yet, so only `extend schema`
/// bindings can exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ExtRoot<T> {
    #[default]
    Unbound,
    Bound(T),
    Duplicate {
        first: T,
        duplicate: T,
    },
}

impl<T: Copy> ExtRoot<T> {
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn into_explicit(self) -> ExplicitRoot<T> {
        match self {
            Self::Unbound => ExplicitRoot::Unbound,
            Self::Bound(t) => ExplicitRoot::FromExt(t),
            Self::Duplicate { first, duplicate } => {
                ExplicitRoot::DuplicateFromExt { first, duplicate }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn bind_ext(self, op: OperationType, new: T) -> (Self, RootEffect<T>) {
        match self {
            Self::Unbound => (Self::Bound(new), RootEffect::None),
            Self::Bound(first) => (
                Self::Duplicate {
                    first,
                    duplicate: new,
                },
                RootEffect::Duplicate { op, rejected: new },
            ),
            Self::Duplicate { first, duplicate } => (
                Self::Duplicate { first, duplicate },
                RootEffect::Duplicate { op, rejected: new },
            ),
        }
    }
}

/// Per-operation binding slot while [`RootState`] is [`RootState::Explicit`].
/// `schema { ... }` bindings always win over `extend schema { ... }` bindings
/// regardless of document order (matching `artemis-core`'s ingestion pass
/// followed by schema-extension application), and first binding wins within
/// each source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ExplicitRoot<T> {
    #[default]
    Unbound,
    FromSchema(T),
    FromExt(T),
    DuplicateFromSchema {
        first: T,
        duplicate: T,
    },
    DuplicateFromExt {
        first: T,
        duplicate: T,
    },
}

impl<T: Copy> ExplicitRoot<T> {
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn bind_schema(self, op: OperationType, new: T) -> (Self, RootEffect<T>) {
        match self {
            Self::Unbound => (Self::FromSchema(new), RootEffect::None),
            Self::FromSchema(first) => (
                Self::DuplicateFromSchema {
                    first,
                    duplicate: new,
                },
                RootEffect::Duplicate { op, rejected: new },
            ),
            Self::FromExt(ext_first)
            | Self::DuplicateFromExt {
                first: ext_first,
                duplicate: _,
            } => (
                Self::DuplicateFromSchema {
                    first: new,
                    duplicate: ext_first,
                },
                RootEffect::Duplicate {
                    op,
                    rejected: ext_first,
                },
            ),
            Self::DuplicateFromSchema { first, duplicate } => (
                Self::DuplicateFromSchema { first, duplicate },
                RootEffect::Duplicate { op, rejected: new },
            ),
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn bind_ext(self, op: OperationType, new: T) -> (Self, RootEffect<T>) {
        match self {
            Self::Unbound => (Self::FromExt(new), RootEffect::None),
            Self::FromSchema(first) => (
                Self::DuplicateFromSchema {
                    first,
                    duplicate: new,
                },
                RootEffect::Duplicate { op, rejected: new },
            ),
            Self::FromExt(first) => (
                Self::DuplicateFromExt {
                    first,
                    duplicate: new,
                },
                RootEffect::Duplicate { op, rejected: new },
            ),
            Self::DuplicateFromSchema { first, duplicate } => (
                Self::DuplicateFromSchema { first, duplicate },
                RootEffect::Duplicate { op, rejected: new },
            ),
            Self::DuplicateFromExt { first, duplicate } => (
                Self::DuplicateFromExt { first, duplicate },
                RootEffect::Duplicate { op, rejected: new },
            ),
        }
    }
}

/// Resolved state of one root operation slot after [`RootState::finish`]
/// (`spec/ModelBuild.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum RootSlot<T> {
    /// No root type was declared (and no implicit default applies).
    #[default]
    Unset,
    /// Bound once (explicitly or via implicit default).
    Bound(T),
    /// Declared more than once; keeps first-wins `first` (matching
    /// `artemis-core`) alongside the first conflicting `duplicate`.
    Duplicate { first: T, duplicate: T },
}

impl<T: Copy> RootSlot<T> {
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn winner(self) -> Option<T> {
        match self {
            Self::Unset => None,
            Self::Bound(t) | Self::Duplicate { first: t, .. } => Some(t),
        }
    }
}

/// Diagnostic side effect emitted by [`RootState::transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootEffect<T> {
    /// No diagnostic to report.
    None,
    /// A duplicate root operation binding was rejected (first binding wins;
    /// `rejected` is the conflicting binding to report).
    Duplicate { op: OperationType, rejected: T },
}

/// Explicit root-operation resolution state during [`Model::build`]
/// (`spec/ModelBuild.tla`). [`finish`](Self::finish) consumes the state and
/// returns the resolved [`RootSlot`]s, so an event after resolution does not
/// compile.
///
/// - [`Implicit`](Self::Implicit): no `schema { ... }` definition has been
///   seen yet. `extend schema { op: T }` records explicit bindings (first-wins,
///   emitting [`RootEffect::Duplicate`] on repeats) while keeping default names
///   (`Query`, `Mutation`, `Subscription`) active for any unbound operation.
/// - [`Explicit`](Self::Explicit): a `schema { ... }` definition was seen;
///   only explicitly declared root operations (with `schema` taking precedence
///   over `extend schema` and first-wins within each) are bound, never default
///   names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootState<T> {
    Implicit { declared: [ExtRoot<T>; 3] },
    Explicit { declared: [ExplicitRoot<T>; 3] },
}

/// Events that advance [`RootState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootEvent<T> {
    /// A `schema { ... }` definition was encountered.
    SchemaDef,
    /// A `schema { op: T }` root binding.
    BindSchema(OperationType, T),
    /// An `extend schema { op: T }` root binding.
    BindExt(OperationType, T),
}

impl<T: Copy> RootState<T> {
    pub(crate) const fn new() -> Self {
        Self::Implicit {
            declared: [ExtRoot::Unbound; 3],
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn transition(self, event: RootEvent<T>) -> (Self, RootEffect<T>) {
        match self {
            Self::Implicit { mut declared } => match event {
                RootEvent::SchemaDef => (
                    Self::Explicit {
                        declared: declared.map(ExtRoot::into_explicit),
                    },
                    RootEffect::None,
                ),
                RootEvent::BindSchema(op, ty) => {
                    let mut explicit = declared.map(ExtRoot::into_explicit);
                    let idx = op_index(op);
                    let (next_slot, effect) = explicit[idx].bind_schema(op, ty);
                    explicit[idx] = next_slot;
                    (Self::Explicit { declared: explicit }, effect)
                }
                RootEvent::BindExt(op, ty) => {
                    let idx = op_index(op);
                    let (next_slot, effect) = declared[idx].bind_ext(op, ty);
                    declared[idx] = next_slot;
                    (Self::Implicit { declared }, effect)
                }
            },
            Self::Explicit { mut declared } => match event {
                RootEvent::SchemaDef => (Self::Explicit { declared }, RootEffect::None),
                RootEvent::BindSchema(op, ty) => {
                    let idx = op_index(op);
                    let (next_slot, effect) = declared[idx].bind_schema(op, ty);
                    declared[idx] = next_slot;
                    (Self::Explicit { declared }, effect)
                }
                RootEvent::BindExt(op, ty) => {
                    let idx = op_index(op);
                    let (next_slot, effect) = declared[idx].bind_ext(op, ty);
                    declared[idx] = next_slot;
                    (Self::Explicit { declared }, effect)
                }
            },
        }
    }

    /// End of all documents: apply default object types `[Query, Mutation,
    /// Subscription]` to unbound slots when `Implicit`, and freeze the
    /// resolved [`RootSlot`]s.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn finish<U: Copy>(
        self,
        defaults: [Option<U>; 3],
        map_binding: impl Fn(T) -> U,
    ) -> [RootSlot<U>; 3] {
        match self {
            Self::Implicit { declared } => [0, 1, 2].map(|i| match declared[i] {
                ExtRoot::Unbound => match defaults[i] {
                    Some(d) => RootSlot::Bound(d),
                    None => RootSlot::Unset,
                },
                ExtRoot::Bound(t) => RootSlot::Bound(map_binding(t)),
                ExtRoot::Duplicate { first, duplicate } => RootSlot::Duplicate {
                    first: map_binding(first),
                    duplicate: map_binding(duplicate),
                },
            }),
            Self::Explicit { declared } => [0, 1, 2].map(|i| match declared[i] {
                ExplicitRoot::Unbound => RootSlot::Unset,
                ExplicitRoot::FromSchema(t) | ExplicitRoot::FromExt(t) => {
                    RootSlot::Bound(map_binding(t))
                }
                ExplicitRoot::DuplicateFromSchema { first, duplicate }
                | ExplicitRoot::DuplicateFromExt { first, duplicate } => RootSlot::Duplicate {
                    first: map_binding(first),
                    duplicate: map_binding(duplicate),
                },
            }),
        }
    }
}

/// The merged schema.
#[derive(Debug, Default)]
pub(crate) struct Model {
    pub(crate) arena: StrArena,
    /// Types in first-seen order (built-in scalars last).
    pub(crate) types: Vec<TypeDef>,
    /// Flat pool of all field arguments, indexed by [`Field::args`].
    pub(crate) all_args: Vec<InputValue>,
    index: FxHashMap<CompactStr, usize>,
    /// Single source of truth for root operation bindings `[Query, Mutation, Subscription]`.
    roots: [RootSlot<Sym>; 3],
    /// Whether the schema is a federation subgraph, detected before merging.
    pub(crate) federation: FederationMode,
}

/// The local names of the federation directives the generator reads.
#[derive(Debug, Default)]
struct FederationNames {
    key: Vec<CompactStr>,
    external: Vec<CompactStr>,
    extends: Vec<CompactStr>,
}

/// Is `name` one of `names`?
fn is_one_of(names: &[CompactStr], name: &str) -> bool {
    names.iter().any(|n| n.as_bytes() == name.as_bytes())
}

const fn op_index(op: OperationType) -> usize {
    match op {
        OperationType::Query => 0,
        OperationType::Mutation => 1,
        OperationType::Subscription => 2,
    }
}

fn string_arg<'a>(directive: &'a ast::Directive, name: &str) -> Option<&'a str> {
    directive
        .arguments
        .iter()
        .find(|a| a.name.value.as_bytes() == name.as_bytes())
        .and_then(|a| match &a.value.kind {
            ast::ValueKind::String(s) => Some(s.value.as_str()),
            _ => None,
        })
}

fn deprecation(directives: &[ast::Directive], arena: &mut StrArena) -> Option<Sym> {
    directives
        .iter()
        .find(|d| d.name.value.as_bytes() == b"deprecated")
        .map(|d| arena.push(string_arg(d, "reason").unwrap_or("No longer supported")))
}

fn description(d: Option<&ast::StringValue>, arena: &mut StrArena) -> Option<Sym> {
    d.map(|s| arena.push(s.value.as_str()))
}

/// Federation directive names: from a federation `@link` (imports,
/// renames and the namespace prefix), or the unprefixed v1 names.
fn federation_names(docs: &[(usize, ast::Document)]) -> (FederationNames, bool) {
    let schema_directives =
        docs.iter()
            .flat_map(|(_, d)| &d.definitions)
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
            .find(|a| a.name.value.as_bytes() == b"import")
            .and_then(|a| Value::from_const_ast(&a.value));
        for import in imports
            .as_ref()
            .and_then(Value::as_list)
            .unwrap_or_default()
        {
            let (name, alias) = match import {
                Value::String(s) => (s.as_str(), s.as_str()),
                Value::SharedStr(s) => (s.as_ref(), s.as_ref()),
                Value::Object(o) => {
                    let name = o.get("name").and_then(Value::as_str).unwrap_or_default();
                    (name, o.get("as").and_then(Value::as_str).unwrap_or(name))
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
    if !linked {
        names.key.push(CompactStr::new("key"));
        names.external.push(CompactStr::new("external"));
        names.extends.push(CompactStr::new("extends"));
    }
    (names, linked)
}

/// Directives on a type definition or type extension.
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
        _ => &[],
    }
}

/// Detect federation mode and directive names across all documents before
/// merging any type definitions, so skipping federation built-in types and
/// recording `@external` do not depend on definition order.
fn detect_federation(docs: &[(usize, ast::Document)]) -> (FederationNames, FederationMode) {
    let (names, linked) = federation_names(docs);
    if linked {
        return (names, FederationMode::V2);
    }
    let has_v1_directive = docs
        .iter()
        .flat_map(|(_, d)| &d.definitions)
        .flat_map(type_or_ext_directives)
        .any(|d| {
            let n = d.name.value.as_str();
            is_one_of(&names.key, n) || is_one_of(&names.extends, n)
        });
    let mode = if has_v1_directive {
        FederationMode::V1
    } else {
        FederationMode::Plain
    };
    (names, mode)
}

/// Types the federation transform adds (or that federation v1 subgraphs
/// declare themselves); the generator leaves them alone.
fn is_federation_type(name: &str) -> bool {
    matches!(
        name,
        "_Any"
            | "_Service"
            | "_Entity"
            | "_FieldSet"
            | "FieldSet"
            | "link__Import"
            | "link__Purpose"
    ) || name.starts_with("link__")
        || name.starts_with("federation__")
}

struct Builder<'a> {
    model: Model,
    names: FederationNames,
    sources: &'a [Source<'a>],
    diags: Vec<Diagnostic>,
    source: usize,
    root_state: RootState<RootBinding>,
}

impl Model {
    /// Parse and merge `sources`. Returns the model and every problem
    /// found (syntax errors, conflicting definitions, unknown or misused
    /// types).
    pub(crate) fn build(sources: &[Source<'_>]) -> (Self, Vec<Diagnostic>) {
        let mut diags = Vec::new();
        let mut docs = Vec::with_capacity(sources.len());
        let mut total_defs = 0usize;
        let mut total_bytes = 0usize;
        for (i, src) in sources.iter().enumerate() {
            total_bytes += src.text.len();
            let output = ast::parse_type_system(&src.text);
            for e in &output.errors {
                diags.push(Diagnostic::new(
                    Location::Sdl {
                        source: src.name.as_ref().to_owned(),
                        line: e.location.line,
                        column: e.location.column,
                    },
                    e.message.clone(),
                ));
            }
            total_defs += output.document.definitions.len();
            docs.push((i, output.document));
        }
        if !diags.is_empty() {
            return (Self::default(), diags);
        }
        let (names, federation) = detect_federation(&docs);
        let cap = total_defs + BUILTIN_SCALARS.len();
        let mut b = Builder {
            model: Self {
                arena: StrArena::with_capacity((total_bytes / 2).max(1024)),
                types: Vec::with_capacity(cap),
                all_args: Vec::with_capacity(cap),
                index: FxHashMap::with_capacity_and_hasher(cap, FxBuildHasher::default()),
                roots: [RootSlot::Unset; 3],
                federation,
            },
            names,
            sources,
            diags,
            source: 0,
            root_state: RootState::new(),
        };
        for (i, doc) in docs {
            b.source = i;
            b.add_document(doc);
        }
        b.finish()
    }

    #[inline]
    pub(crate) fn str(&self, sym: Sym) -> &str {
        self.arena.get(sym)
    }

    #[inline]
    pub(crate) fn field_args(&self, field: &Field) -> &[InputValue] {
        &self.all_args[field.args.range()]
    }

    #[inline]
    pub(crate) fn get(&self, name: &str) -> Option<&TypeDef> {
        self.index.get(name).map(|&i| &self.types[i])
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn root_slot(&self, op: OperationType) -> RootSlot<Sym> {
        self.roots[op_index(op)]
    }

    #[inline]
    pub(crate) fn root(&self, op: OperationType) -> Option<&str> {
        self.roots[op_index(op)]
            .winner()
            .map(|sym| self.arena.get(sym))
    }

    /// Is `name` bound to at least one root operation (`Query`, `Mutation`, or
    /// `Subscription`)? Derived directly from [`Self::roots`].
    #[inline]
    pub(crate) fn is_root(&self, name: &str) -> bool {
        self.roots
            .iter()
            .any(|slot| slot.winner().is_some_and(|sym| self.arena.get(sym) == name))
    }

    /// Is `name` bound as the root type for `op`? Derived directly from
    /// [`Self::roots`].
    #[inline]
    pub(crate) fn is_root_op(&self, name: &str, op: OperationType) -> bool {
        self.root(op) == Some(name)
    }
}

/// Resolve `pos` in `sources` to a diagnostic location.
pub(crate) fn location(sources: &[Source<'_>], pos: Pos) -> Location {
    let src = &sources[pos.source];
    let loc = ast::SourceLocation::from_offset(&src.text, pos.offset as usize);
    Location::Sdl {
        source: src.name.as_ref().to_owned(),
        line: loc.line,
        column: loc.column,
    }
}

impl Builder<'_> {
    const fn pos(&self, span: ast::Span) -> Pos {
        Pos {
            source: self.source,
            offset: span.start,
        }
    }

    fn error(&mut self, pos: Pos, message: impl Into<String>) -> &mut Diagnostic {
        self.diags
            .push(Diagnostic::new(location(self.sources, pos), message));
        self.diags.last_mut().expect("just pushed")
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn advance_roots(&mut self, event: RootEvent<RootBinding>) {
        let (next, effect) = self.root_state.transition(event);
        self.root_state = next;
        match effect {
            RootEffect::None => {}
            RootEffect::Duplicate { op, rejected } => {
                self.error(
                    rejected.pos,
                    format!("Must provide only one {} type in schema.", op.as_str()),
                );
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn add_document(&mut self, doc: ast::Document) {
        for def in doc.definitions {
            match def {
                ast::Definition::Schema(s) => match self.root_state {
                    RootState::Implicit { .. } => {
                        self.advance_roots(RootEvent::SchemaDef);
                        self.add_schema_roots(s.root_operation_types);
                    }
                    // Like `artemis-core`: every `schema { ... }` after the
                    // first is an error and its roots never bind.
                    RootState::Explicit { .. } => {
                        let pos = self.pos(s.span);
                        self.error(pos, "Must provide only one schema definition.");
                    }
                },
                ast::Definition::SchemaExtension(s) => {
                    self.add_ext_roots(s.root_operation_types);
                }
                ast::Definition::Type(t) => self.add_type(t),
                ast::Definition::TypeExtension(t) => self.add_extension(t),
                ast::Definition::Directive(_)
                | ast::Definition::DirectiveExtension(_)
                | ast::Definition::Operation(_)
                | ast::Definition::Fragment(_) => {}
            }
        }
    }

    fn add_schema_roots(&mut self, roots: Vec<ast::RootOperationTypeDefinition>) {
        for r in roots {
            let sym = self.model.arena.push(r.type_name.value.as_str());
            let pos = self.pos(r.span);
            self.advance_roots(RootEvent::BindSchema(
                r.operation_type,
                RootBinding { sym, pos },
            ));
        }
    }

    fn add_ext_roots(&mut self, roots: Vec<ast::RootOperationTypeDefinition>) {
        for r in roots {
            let sym = self.model.arena.push(r.type_name.value.as_str());
            let pos = self.pos(r.span);
            self.advance_roots(RootEvent::BindExt(
                r.operation_type,
                RootBinding { sym, pos },
            ));
        }
    }

    /// The entry for `name`, checking that a definition or extension of
    /// another kind does not already exist. `None` for federation types.
    fn entry(&mut self, name: ast::Name, kind: Kind, definition: bool) -> Option<usize> {
        let key = name.value.as_str();
        if self.model.federation.is_federated() && is_federation_type(key) {
            return None;
        }
        let pos = self.pos(name.span);
        if let Some(&i) = self.model.index.get(key) {
            let existing = &self.model.types[i];
            if existing.kind != kind {
                let message = format!(
                    "`{key}` is declared as {} here but as {} elsewhere",
                    kind.describe(),
                    existing.kind.describe()
                );
                self.error(pos, message);
                return None;
            }
            if definition && existing.defined {
                self.error(pos, format!("type `{key}` is defined more than once"))
                    .help = Some(format!(
                    "add fields with an extension instead (`extend {} {key}`)",
                    match kind {
                        Kind::InputObject => "input",
                        Kind::Interface => "interface",
                        Kind::Union => "union",
                        Kind::Enum => "enum",
                        Kind::Scalar => "scalar",
                        Kind::Object => "type",
                    }
                ));
                return None;
            }
            if definition {
                let t = &mut self.model.types[i];
                t.defined = true;
                t.pos = pos;
            }
            return Some(i);
        }
        let idx = self.model.types.len();
        let sym = self.model.arena.push(key);
        let mut t = TypeDef::new(sym, kind, pos);
        t.defined = definition;
        self.model.index.insert(name.value, idx);
        self.model.types.push(t);
        Some(idx)
    }

    fn input_value(&mut self, v: ast::InputValueDefinition) -> InputValue {
        let ty_pos = self.pos(v.ty.span());
        let pos = self.pos(v.name.span);
        let arena = &mut self.model.arena;
        let name = arena.push(v.name.value.as_str());
        let desc = description(v.description.as_ref(), arena);
        let ty = TypeRef::from_ast(v.ty, arena);
        let default = v.default_value.as_ref().and_then(|d| {
            let default_pos = Pos {
                source: self.source,
                offset: d.span.start,
            };
            Value::from_const_ast(d).map(|value| {
                let printed = ast::print_value(d);
                DefaultValue {
                    value,
                    text: arena.push(&printed),
                    pos: default_pos,
                }
            })
        });
        let deprecated = deprecation(&v.directives, arena);
        InputValue {
            name,
            description: desc,
            ty,
            ty_pos,
            default,
            deprecated,
            pos,
        }
    }

    fn add_type(&mut self, def: ast::TypeDefinition) {
        let (name, kind, desc, body) = match def {
            ast::TypeDefinition::Scalar(s) => {
                (s.name, Kind::Scalar, s.description, Body::new(s.directives))
            }
            ast::TypeDefinition::Object(o) => (
                o.name,
                Kind::Object,
                o.description,
                Body {
                    fields: o.fields,
                    implements: o.interfaces,
                    ..Body::new(o.directives)
                },
            ),
            ast::TypeDefinition::Interface(i) => (
                i.name,
                Kind::Interface,
                i.description,
                Body {
                    fields: i.fields,
                    implements: i.interfaces,
                    ..Body::new(i.directives)
                },
            ),
            ast::TypeDefinition::Union(u) => (
                u.name,
                Kind::Union,
                u.description,
                Body {
                    members: u.member_types,
                    ..Body::new(u.directives)
                },
            ),
            ast::TypeDefinition::Enum(e) => (
                e.name,
                Kind::Enum,
                e.description,
                Body {
                    values: e.values,
                    ..Body::new(e.directives)
                },
            ),
            ast::TypeDefinition::InputObject(i) => (
                i.name,
                Kind::InputObject,
                i.description,
                Body {
                    input_fields: i.fields,
                    ..Body::new(i.directives)
                },
            ),
        };
        let Some(i) = self.entry(name, kind, true) else {
            return;
        };
        self.model.types[i].description = description(desc.as_ref(), &mut self.model.arena);
        self.add_body(i, body);
    }

    fn add_extension(&mut self, ext: ast::TypeExtension) {
        let (name, kind, body) = match ext {
            ast::TypeExtension::Scalar(s) => (s.name, Kind::Scalar, Body::new(s.directives)),
            ast::TypeExtension::Object(o) => (
                o.name,
                Kind::Object,
                Body {
                    fields: o.fields,
                    implements: o.interfaces,
                    ..Body::new(o.directives)
                },
            ),
            ast::TypeExtension::Interface(i) => (
                i.name,
                Kind::Interface,
                Body {
                    fields: i.fields,
                    implements: i.interfaces,
                    ..Body::new(i.directives)
                },
            ),
            ast::TypeExtension::Union(u) => (
                u.name,
                Kind::Union,
                Body {
                    members: u.member_types,
                    ..Body::new(u.directives)
                },
            ),
            ast::TypeExtension::Enum(e) => (
                e.name,
                Kind::Enum,
                Body {
                    values: e.values,
                    ..Body::new(e.directives)
                },
            ),
            ast::TypeExtension::InputObject(i) => (
                i.name,
                Kind::InputObject,
                Body {
                    input_fields: i.fields,
                    ..Body::new(i.directives)
                },
            ),
        };
        let Some(i) = self.entry(name, kind, false) else {
            return;
        };
        self.add_body(i, body);
    }

    #[allow(clippy::too_many_lines)]
    fn add_body(&mut self, i: usize, body: Body) {
        for d in &body.directives {
            let dname = d.name.value.as_str();
            if dname == "oneOf" {
                self.model.types[i].one_of = true;
            }
            if is_one_of(&self.names.key, dname) {
                let fields_sym = self
                    .model
                    .arena
                    .push(string_arg(d, "fields").unwrap_or_default());
                let key = Key {
                    fields: fields_sym,
                    resolvable: !d.arguments.iter().any(|a| {
                        a.name.value.as_bytes() == b"resolvable"
                            && matches!(a.value.kind, ast::ValueKind::Boolean(false))
                    }),
                    pos: self.pos(d.span),
                };
                self.model.types[i].keys.push(key);
            }
        }
        if !body.fields.is_empty() {
            let is_federated = self.model.federation.is_federated();
            self.model.types[i].fields.reserve(body.fields.len());
            for f in body.fields {
                let ty_pos = self.pos(f.ty.span());
                let pos = self.pos(f.name.span);
                // `@external` means something only in a federation subgraph: in
                // a plain schema (one that declares the directive itself) the
                // server treats it as any other directive, and so does
                // classification.
                let external = is_federated
                    && f.directives
                        .iter()
                        .any(|d| is_one_of(&self.names.external, d.name.value.as_str()));
                let args_start = self.model.all_args.len();
                for a in f.arguments {
                    let arg = self.input_value(a);
                    self.model.all_args.push(arg);
                }
                let args = IdxRange::new(args_start, self.model.all_args.len());
                let arena = &mut self.model.arena;
                let fname = arena.push(f.name.value.as_str());
                let desc = description(f.description.as_ref(), arena);
                let ty = TypeRef::from_ast(f.ty, arena);
                let deprecated = deprecation(&f.directives, arena);
                let field = Field {
                    name: fname,
                    description: desc,
                    args,
                    ty,
                    ty_pos,
                    deprecated,
                    external,
                    pos,
                };
                let fname_str = self.model.arena.get(field.name);
                if self.model.types[i]
                    .field(fname_str, &self.model.arena)
                    .is_some()
                {
                    let message = format!(
                        "field `{}.{}` is declared more than once",
                        self.model.arena.get(self.model.types[i].name),
                        fname_str
                    );
                    self.error(field.pos, message);
                } else {
                    self.model.types[i].fields.push(field);
                }
            }
        }
        if !body.implements.is_empty() {
            let source = self.source;
            self.model.types[i]
                .implements
                .reserve(body.implements.len());
            for n in body.implements {
                let sym = self.model.arena.push(n.value.as_str());
                self.model.types[i].implements.push((
                    sym,
                    Pos {
                        source,
                        offset: n.span.start,
                    },
                ));
            }
        }
        if !body.members.is_empty() {
            let source = self.source;
            self.model.types[i].members.reserve(body.members.len());
            for n in body.members {
                let sym = self.model.arena.push(n.value.as_str());
                self.model.types[i].members.push((
                    sym,
                    Pos {
                        source,
                        offset: n.span.start,
                    },
                ));
            }
        }
        if !body.values.is_empty() {
            self.model.types[i].values.reserve(body.values.len());
            for v in body.values {
                let arena = &mut self.model.arena;
                let name = arena.push(v.name.value.as_str());
                let desc = description(v.description.as_ref(), arena);
                let deprecated = deprecation(&v.directives, arena);
                self.model.types[i].values.push(EnumValue {
                    name,
                    description: desc,
                    deprecated,
                });
            }
        }
        if !body.input_fields.is_empty() {
            self.model.types[i]
                .input_fields
                .reserve(body.input_fields.len());
            for v in body.input_fields {
                let v = self.input_value(v);
                let vname = self.model.arena.get(v.name);
                let t = &self.model.types[i];
                if t.input_fields
                    .iter()
                    .any(|f| self.model.arena.get(f.name) == vname)
                {
                    let message = format!(
                        "input field `{}.{}` is declared more than once",
                        self.model.arena.get(t.name),
                        vname
                    );
                    self.error(v.pos, message);
                } else {
                    self.model.types[i].input_fields.push(v);
                }
            }
        }
    }

    fn finish(self) -> (Model, Vec<Diagnostic>) {
        let Self {
            mut model,
            names: _,
            sources,
            mut diags,
            source: _,
            root_state,
        } = self;
        for name in BUILTIN_SCALARS {
            if !model.index.contains_key(name) {
                let sym = model.arena.push(name);
                let mut t = TypeDef::new(
                    sym,
                    Kind::Scalar,
                    Pos {
                        source: 0,
                        offset: 0,
                    },
                );
                t.builtin = true;
                t.defined = true;
                let idx = model.types.len();
                model.index.insert(CompactStr::new(name), idx);
                model.types.push(t);
            }
        }
        let default_root = |name: &str| {
            model
                .index
                .get(name)
                .filter(|&&idx| model.types[idx].kind == Kind::Object)
                .map(|&idx| model.types[idx].name)
        };
        let defaults = [
            default_root("Query"),
            default_root("Mutation"),
            default_root("Subscription"),
        ];
        model.roots = root_state.finish(defaults, |b| b.sym);
        if model.federation.is_federated()
            && let Some(query_sym) = model.roots[0].winner()
            && let Some(&i) = model.index.get(model.arena.get(query_sym))
        {
            let arena = &model.arena;
            model.types[i]
                .fields
                .retain(|f| !matches!(arena.get(f.name), "_service" | "_entities"));
        }
        check_declared_roots(
            &model,
            sources,
            root_state.finish([None; 3], |b| b),
            &mut diags,
        );
        check_references(&model, sources, &mut diags);
        check_input_default_cycles(&model, sources, &mut diags);
        (model, diags)
    }
}

/// Reject explicitly declared roots (the winner, when declared more than once)
/// that name a missing or non-object type. The federation transform defines a
/// subgraph's missing query root itself, so that one is accepted.
fn check_declared_roots(
    model: &Model,
    sources: &[Source<'_>],
    declared: [RootSlot<RootBinding>; 3],
    diags: &mut Vec<Diagnostic>,
) {
    for op in [
        OperationType::Query,
        OperationType::Mutation,
        OperationType::Subscription,
    ] {
        let Some(binding) = declared[op_index(op)].winner() else {
            continue;
        };
        let name = model.str(binding.sym);
        match model.get(name).map(|t| t.kind) {
            Some(Kind::Object) => {}
            Some(kind) => diags.push(Diagnostic::new(
                location(sources, binding.pos),
                format!(
                    "the schema's {} root type `{name}` is {}, not an object type",
                    op.as_str(),
                    kind.describe()
                ),
            )),
            None if op == OperationType::Query && model.federation.is_federated() => {}
            None => {
                let mut d = Diagnostic::new(
                    location(sources, binding.pos),
                    format!(
                        "the schema's {} root type `{name}` is not defined",
                        op.as_str()
                    ),
                );
                d.help = suggest_type(model, name);
                diags.push(d);
            }
        }
    }
}

fn check_type(
    model: &Model,
    sources: &[Source<'_>],
    ty: &TypeRef,
    pos: Pos,
    output: bool,
    owner: impl FnOnce() -> String,
    diags: &mut Vec<Diagnostic>,
) {
    let name = ty.base(&model.arena);
    if matches!(name, "String" | "ID" | "Int" | "Boolean" | "Float") {
        return;
    }
    let (what, ok) = match model.get(name) {
        None => {
            let owner = owner();
            let mut d = Diagnostic::new(
                location(sources, pos),
                format!("`{owner}` refers to unknown type `{name}`"),
            );
            d.help = suggest_type(model, name);
            diags.push(d);
            return;
        }
        Some(t) if output => ("an output", t.kind.is_output()),
        Some(t) => ("an input", t.kind.is_input()),
    };
    if !ok {
        let owner = owner();
        let kind = model.get(name).map_or("", |t| t.kind.describe());
        diags.push(Diagnostic::new(
            location(sources, pos),
            format!("`{owner}` must have {what} type, but `{name}` is {kind}"),
        ));
    }
}

fn suggest_type(model: &Model, name: &str) -> Option<String> {
    crate::plan::did_you_mean(name, model.types.iter().map(|t| model.str(t.name)))
}

fn check_references(model: &Model, sources: &[Source<'_>], diags: &mut Vec<Diagnostic>) {
    for t in &model.types {
        let tname = model.str(t.name);
        for f in &t.fields {
            let fname = model.str(f.name);
            check_type(
                model,
                sources,
                &f.ty,
                f.ty_pos,
                true,
                || format!("{tname}.{fname}"),
                diags,
            );
            for a in model.field_args(f) {
                check_type(
                    model,
                    sources,
                    &a.ty,
                    a.ty_pos,
                    false,
                    || format!("{tname}.{fname}({}:)", model.str(a.name)),
                    diags,
                );
            }
        }
        for v in &t.input_fields {
            check_type(
                model,
                sources,
                &v.ty,
                v.ty_pos,
                false,
                || format!("{tname}.{}", model.str(v.name)),
                diags,
            );
        }
        for &(m_sym, pos) in &t.members {
            let m = model.str(m_sym);
            match model.get(m).map(|d| d.kind) {
                Some(Kind::Object) => {}
                Some(k) => {
                    diags.push(Diagnostic::new(
                        location(sources, pos),
                        format!(
                            "`{tname}` refers to `{m}` as {}, but it is {}",
                            Kind::Object.describe(),
                            k.describe()
                        ),
                    ));
                }
                None => {
                    let mut d = Diagnostic::new(
                        location(sources, pos),
                        format!("`{tname}` refers to unknown type `{m}`"),
                    );
                    d.help = suggest_type(model, m);
                    diags.push(d);
                }
            }
        }
        for &(i_sym, pos) in &t.implements {
            let i = model.str(i_sym);
            match model.get(i).map(|d| d.kind) {
                Some(Kind::Interface) => {}
                Some(k) => {
                    diags.push(Diagnostic::new(
                        location(sources, pos),
                        format!(
                            "`{tname}` refers to `{i}` as {}, but it is {}",
                            Kind::Interface.describe(),
                            k.describe()
                        ),
                    ));
                }
                None => {
                    let mut d = Diagnostic::new(
                        location(sources, pos),
                        format!("`{tname}` refers to unknown type `{i}`"),
                    );
                    d.help = suggest_type(model, i);
                    diags.push(d);
                }
            }
        }
    }
}

/// Reject input-object field defaults whose expansion cycles
/// (GraphQL spec, Input Objects type validation:
/// `InputObjectDefaultValueHasCycle`).
fn check_input_default_cycles(model: &Model, sources: &[Source<'_>], diags: &mut Vec<Diagnostic>) {
    let has_candidate = model.types.iter().any(|t| {
        t.kind == Kind::InputObject
            && t.input_fields.iter().any(|f| {
                f.default.is_some()
                    && model
                        .get(f.ty.base(&model.arena))
                        .is_some_and(|target| target.kind == Kind::InputObject)
            })
    });
    if !has_candidate {
        return;
    }

    let mut checker = DefaultCycleChecker {
        model,
        sources,
        state: FxHashMap::default(),
        reported: FxHashSet::default(),
        trace: Vec::new(),
        diags: Vec::new(),
    };
    for (type_idx, ty) in model.types.iter().enumerate() {
        if ty.kind != Kind::InputObject {
            continue;
        }
        for (field_idx, field) in ty.input_fields.iter().enumerate() {
            if field.default.is_some() {
                checker.visit_field_default(type_idx, field_idx);
            }
        }
    }
    diags.extend(checker.diags);
}

/// Explicit 3-state DFS visit state for [`DefaultCycleChecker`].
#[derive(Clone, Copy, PartialEq, Eq)]
enum DefaultVisit {
    Unvisited,
    /// Active on the current DFS path at `trace_idx`.
    Visiting(usize),
    /// Fully explored (acyclic or cycle already reported).
    Visited,
}

struct DefaultCycleChecker<'a> {
    model: &'a Model,
    sources: &'a [Source<'a>],
    state: FxHashMap<(usize, usize), DefaultVisit>,
    reported: FxHashSet<(usize, usize)>,
    trace: Vec<(usize, usize)>,
    diags: Vec<Diagnostic>,
}

impl DefaultCycleChecker<'_> {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn visit_field_default(&mut self, type_idx: usize, field_idx: usize) {
        let key = (type_idx, field_idx);
        let visit = self
            .state
            .get(&key)
            .copied()
            .unwrap_or(DefaultVisit::Unvisited);
        match visit {
            DefaultVisit::Visited => return,
            DefaultVisit::Visiting(cycle_start) => {
                if self.reported.insert(key) {
                    let (entry_t, entry_f) = self.trace[cycle_start];
                    let entry_field = &self.model.types[entry_t].input_fields[entry_f];
                    let pos = entry_field
                        .default
                        .as_ref()
                        .map_or(entry_field.pos, |d| d.pos);
                    let entry_name = format!(
                        "{}.{}",
                        self.model.str(self.model.types[entry_t].name),
                        self.model.str(entry_field.name),
                    );
                    let mut chain = String::new();
                    for &(ti, fi) in &self.trace[cycle_start..] {
                        let tn = self.model.str(self.model.types[ti].name);
                        let fn_ = self.model.str(self.model.types[ti].input_fields[fi].name);
                        let _ = write!(chain, "{tn}.{fn_} -> ");
                    }
                    chain.push_str(&entry_name);
                    self.diags.push(
                        Diagnostic::new(
                            location(self.sources, pos),
                            format!(
                                "default value of input field `{entry_name}` contains a cycle: `{chain}`"
                            ),
                        )
                        .help("break the cycle by setting a field (for example to `null`) or removing one of the default values"),
                    );
                }
                return;
            }
            DefaultVisit::Unvisited => {}
        }

        let field = &self.model.types[type_idx].input_fields[field_idx];
        let Some(default) = &field.default else {
            self.state.insert(key, DefaultVisit::Visited);
            return;
        };
        let target_name = field.ty.base(&self.model.arena);
        let Some(&target_idx) = self.model.index.get(target_name) else {
            self.state.insert(key, DefaultVisit::Visited);
            return;
        };
        if self.model.types[target_idx].kind != Kind::InputObject {
            self.state.insert(key, DefaultVisit::Visited);
            return;
        }

        let start = self.trace.len();
        self.trace.push(key);
        self.state.insert(key, DefaultVisit::Visiting(start));
        self.walk_value(target_idx, &default.value);
        self.trace.pop();
        self.state.insert(key, DefaultVisit::Visited);
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn walk_value(&mut self, target_type_idx: usize, value: &Value) {
        match value {
            Value::List(items) => {
                for item in items {
                    self.walk_value(target_type_idx, item);
                }
            }
            Value::Object(map) => {
                let field_count = self.model.types[target_type_idx].input_fields.len();
                for fi in 0..field_count {
                    let field = &self.model.types[target_type_idx].input_fields[fi];
                    let base_name = field.ty.base(&self.model.arena);
                    let Some(&base_idx) = self.model.index.get(base_name) else {
                        continue;
                    };
                    if self.model.types[base_idx].kind != Kind::InputObject {
                        continue;
                    }
                    let fname = self.model.str(field.name);
                    if let Some(explicit_val) = map.get(fname) {
                        self.trace.push((target_type_idx, fi));
                        self.walk_value(base_idx, explicit_val);
                        self.trace.pop();
                    } else if field.default.is_some() {
                        self.visit_field_default(target_type_idx, fi);
                    }
                }
            }
            Value::Null
            | Value::Int(_)
            | Value::Float(_)
            | Value::String(_)
            | Value::SharedStr(_)
            | Value::Boolean(_)
            | Value::Enum(_)
            | Value::Typed(_) => {}
        }
    }
}

/// The parts of a definition or extension the builder merges.
struct Body {
    directives: Vec<ast::Directive>,
    fields: Vec<ast::FieldDefinition>,
    implements: Vec<ast::Name>,
    members: Vec<ast::Name>,
    values: Vec<ast::EnumValueDefinition>,
    input_fields: Vec<ast::InputValueDefinition>,
}

impl Body {
    const fn new(directives: Vec<ast::Directive>) -> Self {
        Self {
            directives,
            fields: Vec::new(),
            implements: Vec::new(),
            members: Vec::new(),
            values: Vec::new(),
            input_fields: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::*;

    fn src(text: &str) -> Source<'_> {
        Source {
            name: Cow::Borrowed("s.graphql"),
            text: Cow::Borrowed(text),
            path: None,
        }
    }

    fn permutations<T: Copy>(items: &[T]) -> Vec<Vec<T>> {
        if items.is_empty() {
            return vec![Vec::new()];
        }
        let mut out = Vec::new();
        for i in 0..items.len() {
            let mut rest = items.to_vec();
            let picked = rest.remove(i);
            for mut p in permutations(&rest) {
                p.insert(0, picked);
                out.push(p);
            }
        }
        out
    }

    /// Conformance test pinning `Model::build` to `spec/ModelBuild.tla` across
    /// every permutation of SDL definitions.
    #[test]
    fn model_build_agrees_with_the_model_across_all_orders() {
        // 1. Federation v1: `_Any`, `_Service`, `Query`, `Entity @key`, `extend schema { mutation: CustomM }`.
        let fed_v1_defs = [
            "scalar _Any",
            "type _Service { sdl: String }",
            "type Query { _service: _Service! ok: Boolean }",
            "type Entity @key(fields: \"id\") { id: ID! ext: String @external }",
            "extend schema { mutation: CustomM }\ntype CustomM { go: Boolean }",
        ];
        for perm in permutations(&fed_v1_defs) {
            let sdl = perm.join("\n");
            let (model, diags) = Model::build(&[src(&sdl)]);
            assert!(diags.is_empty(), "diags {diags:?} for:\n{sdl}");
            assert_eq!(model.federation, FederationMode::V1);
            // FederationTypesAlwaysSkipped
            assert!(model.get("_Any").is_none());
            assert!(model.get("_Service").is_none());
            // ImplicitQueryPreserved & SchemaExtensionRootPreserved
            assert_eq!(model.root(OperationType::Query), Some("Query"));
            assert_eq!(model.root(OperationType::Mutation), Some("CustomM"));
            assert!(model.is_root("Query"));
            assert!(model.is_root("CustomM"));
            // ServiceFieldStripped
            let q = model.get("Query").unwrap();
            assert!(q.field("_service", &model.arena).is_none());
            assert!(q.field("ok", &model.arena).is_some());
            // `@external` kept in federation
            let e = model.get("Entity").unwrap();
            assert!(e.field("ext", &model.arena).unwrap().external);
        }

        // 2. Explicit `schema { query: CustomQ }` + `extend schema { mutation: CustomQ }`
        //    alongside `type Query` and `type Mutation`: shared root recognized for both ops,
        //    defaults ignored.
        let shared_root_defs = [
            "schema { query: CustomQ }",
            "extend schema { mutation: CustomQ }",
            "type CustomQ { ok: Boolean }",
            "type Query { ignored: Int }",
            "type Mutation { ignored: Int }",
        ];
        for perm in permutations(&shared_root_defs) {
            let sdl = perm.join("\n");
            let (model, diags) = Model::build(&[src(&sdl)]);
            assert!(diags.is_empty(), "diags {diags:?} for:\n{sdl}");
            assert_eq!(model.federation, FederationMode::Plain);
            assert_eq!(model.root(OperationType::Query), Some("CustomQ"));
            assert_eq!(model.root(OperationType::Mutation), Some("CustomQ"));
            assert!(model.is_root("CustomQ"));
            assert!(model.is_root_op("CustomQ", OperationType::Query));
            assert!(model.is_root_op("CustomQ", OperationType::Mutation));
            assert!(!model.is_root("Query"));
            assert!(!model.is_root("Mutation"));
        }

        // 3. Plain schema with `@external` directive: `ExternalOnlyInFederation`.
        let plain_sdl = "type Query { a: A }\ntype A { x: String @external }";
        let (model, diags) = Model::build(&[src(plain_sdl)]);
        assert!(diags.is_empty(), "diags {diags:?}");
        assert_eq!(model.federation, FederationMode::Plain);
        assert!(
            !model
                .get("A")
                .unwrap()
                .field("x", &model.arena)
                .unwrap()
                .external
        );
    }

    /// Table-driven conformance test pinning every `(RootState, RootEvent)`
    /// transition, emitted [`RootEffect`], and `finish` against
    /// `spec/ModelBuild.tla`.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn root_state_transition_table_agrees_with_model() {
        // 1. Implicit + BindExt: Unbound -> Bound -> Duplicate (absorbing, first-wins).
        let (imp_bound, eff) =
            RootState::new().transition(RootEvent::BindExt(OperationType::Mutation, "ExtM1"));
        assert_eq!(eff, RootEffect::None);
        assert_eq!(
            imp_bound,
            RootState::Implicit {
                declared: [ExtRoot::Unbound, ExtRoot::Bound("ExtM1"), ExtRoot::Unbound],
            }
        );

        let (imp_dup, eff) =
            imp_bound.transition(RootEvent::BindExt(OperationType::Mutation, "ExtM2"));
        assert_eq!(
            eff,
            RootEffect::Duplicate {
                op: OperationType::Mutation,
                rejected: "ExtM2",
            }
        );
        assert_eq!(
            imp_dup,
            RootState::Implicit {
                declared: [
                    ExtRoot::Unbound,
                    ExtRoot::Duplicate {
                        first: "ExtM1",
                        duplicate: "ExtM2",
                    },
                    ExtRoot::Unbound,
                ],
            }
        );

        let (imp_dup_again, eff) =
            imp_dup.transition(RootEvent::BindExt(OperationType::Mutation, "ExtM3"));
        assert_eq!(imp_dup_again, imp_dup);
        assert_eq!(
            eff,
            RootEffect::Duplicate {
                op: OperationType::Mutation,
                rejected: "ExtM3",
            }
        );

        // 2. Implicit + SchemaDef promotes ExtRoot -> ExplicitRoot with no effect.
        let (exp_from_ext, eff) = imp_bound.transition(RootEvent::SchemaDef);
        assert_eq!(eff, RootEffect::None);
        assert_eq!(
            exp_from_ext,
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::FromExt("ExtM1"),
                    ExplicitRoot::Unbound,
                ],
            }
        );
        assert_eq!(
            exp_from_ext.transition(RootEvent::SchemaDef),
            (exp_from_ext, RootEffect::None)
        );

        let (exp_dup_from_ext, eff) = imp_dup.transition(RootEvent::SchemaDef);
        assert_eq!(eff, RootEffect::None);
        assert_eq!(
            exp_dup_from_ext,
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::DuplicateFromExt {
                        first: "ExtM1",
                        duplicate: "ExtM2",
                    },
                    ExplicitRoot::Unbound,
                ],
            }
        );

        // 3. Implicit + BindSchema promotes directly to Explicit with schema precedence.
        assert_eq!(
            RootState::new().transition(RootEvent::BindSchema(OperationType::Query, "SchemaQ")),
            (
                RootState::Explicit {
                    declared: [
                        ExplicitRoot::FromSchema("SchemaQ"),
                        ExplicitRoot::Unbound,
                        ExplicitRoot::Unbound,
                    ],
                },
                RootEffect::None,
            )
        );
        assert_eq!(
            imp_bound.transition(RootEvent::BindSchema(OperationType::Mutation, "SchemaM")),
            (
                RootState::Explicit {
                    declared: [
                        ExplicitRoot::Unbound,
                        ExplicitRoot::DuplicateFromSchema {
                            first: "SchemaM",
                            duplicate: "ExtM1",
                        },
                        ExplicitRoot::Unbound,
                    ],
                },
                RootEffect::Duplicate {
                    op: OperationType::Mutation,
                    rejected: "ExtM1",
                },
            )
        );
        assert_eq!(
            imp_dup.transition(RootEvent::BindSchema(OperationType::Mutation, "SchemaM")),
            (
                RootState::Explicit {
                    declared: [
                        ExplicitRoot::Unbound,
                        ExplicitRoot::DuplicateFromSchema {
                            first: "SchemaM",
                            duplicate: "ExtM1",
                        },
                        ExplicitRoot::Unbound,
                    ],
                },
                RootEffect::Duplicate {
                    op: OperationType::Mutation,
                    rejected: "ExtM1",
                },
            )
        );

        // 4. Explicit + BindSchema and Explicit + BindExt across all 5 ExplicitRoot states.
        let (exp_schema, eff) =
            RootState::new().transition(RootEvent::BindSchema(OperationType::Query, "SchemaQ1"));
        assert_eq!(eff, RootEffect::None);
        let (exp_schema_dup, eff) =
            exp_schema.transition(RootEvent::BindSchema(OperationType::Query, "SchemaQ2"));
        assert_eq!(
            eff,
            RootEffect::Duplicate {
                op: OperationType::Query,
                rejected: "SchemaQ2",
            }
        );
        assert_eq!(
            exp_schema_dup,
            RootState::Explicit {
                declared: [
                    ExplicitRoot::DuplicateFromSchema {
                        first: "SchemaQ1",
                        duplicate: "SchemaQ2",
                    },
                    ExplicitRoot::Unbound,
                    ExplicitRoot::Unbound,
                ],
            }
        );
        assert_eq!(
            exp_schema_dup.transition(RootEvent::BindSchema(OperationType::Query, "SchemaQ3")),
            (
                exp_schema_dup,
                RootEffect::Duplicate {
                    op: OperationType::Query,
                    rejected: "SchemaQ3",
                },
            )
        );
        assert_eq!(
            exp_schema_dup.transition(RootEvent::BindExt(OperationType::Query, "ExtQ")),
            (
                exp_schema_dup,
                RootEffect::Duplicate {
                    op: OperationType::Query,
                    rejected: "ExtQ",
                },
            )
        );
        assert_eq!(
            exp_schema.transition(RootEvent::BindExt(OperationType::Query, "ExtQ")),
            (
                RootState::Explicit {
                    declared: [
                        ExplicitRoot::DuplicateFromSchema {
                            first: "SchemaQ1",
                            duplicate: "ExtQ",
                        },
                        ExplicitRoot::Unbound,
                        ExplicitRoot::Unbound,
                    ],
                },
                RootEffect::Duplicate {
                    op: OperationType::Query,
                    rejected: "ExtQ",
                },
            )
        );
        assert_eq!(
            exp_from_ext.transition(RootEvent::BindSchema(OperationType::Mutation, "SchemaM")),
            (
                RootState::Explicit {
                    declared: [
                        ExplicitRoot::Unbound,
                        ExplicitRoot::DuplicateFromSchema {
                            first: "SchemaM",
                            duplicate: "ExtM1",
                        },
                        ExplicitRoot::Unbound,
                    ],
                },
                RootEffect::Duplicate {
                    op: OperationType::Mutation,
                    rejected: "ExtM1",
                },
            )
        );
        assert_eq!(
            exp_dup_from_ext.transition(RootEvent::BindSchema(OperationType::Mutation, "SchemaM")),
            (
                RootState::Explicit {
                    declared: [
                        ExplicitRoot::Unbound,
                        ExplicitRoot::DuplicateFromSchema {
                            first: "SchemaM",
                            duplicate: "ExtM1",
                        },
                        ExplicitRoot::Unbound,
                    ],
                },
                RootEffect::Duplicate {
                    op: OperationType::Mutation,
                    rejected: "ExtM1",
                },
            )
        );
        assert_eq!(
            exp_dup_from_ext.transition(RootEvent::BindExt(OperationType::Mutation, "ExtM3")),
            (
                exp_dup_from_ext,
                RootEffect::Duplicate {
                    op: OperationType::Mutation,
                    rejected: "ExtM3",
                },
            )
        );

        // 5. Finish from Implicit applies defaults only to Unbound slots;
        //    Finish from Explicit never applies defaults.
        let defaults = [Some("Query"), Some("Mutation"), None];
        assert_eq!(
            imp_dup.finish(defaults, |s| s),
            [
                RootSlot::Bound("Query"),
                RootSlot::Duplicate {
                    first: "ExtM1",
                    duplicate: "ExtM2",
                },
                RootSlot::Unset,
            ]
        );
        assert_eq!(
            exp_schema_dup.finish(defaults, |s| s),
            [
                RootSlot::Duplicate {
                    first: "SchemaQ1",
                    duplicate: "SchemaQ2",
                },
                RootSlot::Unset,
                RootSlot::Unset,
            ]
        );
    }

    /// Duplicate root operation bindings keep first-wins (with `schema` taking
    /// precedence over `extend schema` in every document order) and emit
    /// `"Must provide only one {} type in schema."` diagnostics matching
    /// `artemis-core`.
    #[test]
    fn model_build_duplicate_roots_keep_first_wins_and_diagnose() {
        // 1. `schema { query: A }` + `extend schema { query: B }` across all permutations.
        let parts = [
            "schema { query: A }",
            "extend schema { query: B }",
            "type A { a: Int }",
            "type B { b: Int }",
        ];
        for perm in permutations(&parts) {
            let sdl = perm.join("\n");
            let (model, diags) = Model::build(&[src(&sdl)]);
            assert_eq!(
                model.root(OperationType::Query),
                Some("A"),
                "schema must win over extend schema:\n{sdl}"
            );
            assert!(model.is_root("A"), "{sdl}");
            assert!(!model.is_root("B"), "{sdl}");
            assert!(
                matches!(model.root_slot(OperationType::Query), RootSlot::Duplicate { first, duplicate }
                    if model.str(first) == "A" && model.str(duplicate) == "B"),
                "{sdl}"
            );
            assert_eq!(
                diags.iter().map(|d| d.message.as_str()).collect::<Vec<_>>(),
                ["Must provide only one query type in schema."],
                "{sdl}"
            );
        }

        // 2. Duplicate inside one `schema` block.
        let (model, diags) = Model::build(&[src(
            "schema { query: A, query: B } type A { a: Int } type B { b: Int }",
        )]);
        assert_eq!(model.root(OperationType::Query), Some("A"));
        assert_eq!(
            diags.iter().map(|d| d.message.as_str()).collect::<Vec<_>>(),
            ["Must provide only one query type in schema."]
        );

        // 3. Duplicate across two `extend schema` blocks without `schema`:
        //    preserves implicit `Query`, keeps first extension `M1`.
        let (model, diags) = Model::build(&[src(
            "type Query { q: Int } type M1 { a: Int } type M2 { b: Int }
             extend schema { mutation: M1 }
             extend schema { mutation: M2 }",
        )]);
        assert_eq!(model.root(OperationType::Query), Some("Query"));
        assert_eq!(model.root(OperationType::Mutation), Some("M1"));
        assert!(model.is_root("M1"));
        assert!(!model.is_root("M2"));
        assert_eq!(
            diags.iter().map(|d| d.message.as_str()).collect::<Vec<_>>(),
            ["Must provide only one mutation type in schema."]
        );

        // 4. Two extensions before `schema { query: A }`: `schema` wins and both
        //    conflicting extension bindings are reported.
        let (model, diags) = Model::build(&[src("extend schema { query: B }
             extend schema { query: C }
             schema { query: A }
             type A { a: Int } type B { b: Int } type C { c: Int }")]);
        assert_eq!(model.root(OperationType::Query), Some("A"));
        assert_eq!(
            diags.iter().map(|d| d.message.as_str()).collect::<Vec<_>>(),
            [
                "Must provide only one query type in schema.",
                "Must provide only one query type in schema.",
            ]
        );
    }
}
