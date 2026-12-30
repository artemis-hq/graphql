//! SDL sources and the lightweight index the startup verification runs
//! against.
//!
//! Verification uses an index of the user's SDL rather than the built
//! schema so that resolver problems are still reported when the schema
//! itself has errors: one failed build lists everything.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, Hasher};
use std::path::{Path, PathBuf};

use artemis_core::Value;
use artemis_parser as ast;

use crate::diagnostics::{Diagnostic, DiagnosticCode};

/// Fast non-cryptographic FNV-1a hasher for build-time registration maps
/// (trusted server configuration, never untrusted client input).
#[derive(Default, Clone, Copy)]
pub(crate) struct FnvBuildHasher;

pub(crate) struct FnvHasher(u64);

impl BuildHasher for FnvBuildHasher {
    type Hasher = FnvHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FnvHasher(0xcbf2_9ce4_8422_2325)
    }
}

impl Hasher for FnvHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
        }
    }
}

#[inline]
fn hash_str(s: &str) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325_u64;
    for &b in s.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// One SDL text and the optional name used in diagnostics (a file path or
/// caller-provided name; unnamed `.sdl(...)` sources lazily format `"sdl #n"`
/// only when a syntax error is reported).
#[derive(Debug, Clone)]
pub(crate) struct SdlSource {
    pub(crate) name: Option<String>,
    pub(crate) text: String,
}

fn is_sdl_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| matches!(e, "graphql" | "graphqls" | "gql"))
}

fn collect_dir_entries(
    dir_display: &str,
    entries: impl IntoIterator<Item = std::io::Result<PathBuf>>,
    errors: &mut Vec<Diagnostic>,
) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for entry in entries {
        match entry {
            Ok(path) => paths.push(path),
            Err(e) => errors.push(
                Diagnostic::new(
                    DiagnosticCode::SdlRead,
                    format!("cannot read directory entry: {e}"),
                )
                .at(dir_display.to_owned()),
            ),
        }
    }
    paths.sort();
    paths
}

fn read_sdl_file(path: &Path, out: &mut Vec<SdlSource>, errors: &mut Vec<Diagnostic>) {
    let display = path.display().to_string();
    match std::fs::read_to_string(path) {
        Ok(text) => out.push(SdlSource {
            name: Some(display),
            text,
        }),
        Err(e) => errors.push(
            Diagnostic::new(
                DiagnosticCode::SdlRead,
                format!("cannot read SDL file: {e}"),
            )
            .at(display),
        ),
    }
}

/// Canonical paths of the directories and SDL files already read during one
/// [`read_path`] call.
type Visited = HashSet<PathBuf>;

/// Record `path`'s canonical form in `visited`; `false` if it was already
/// read through another path. Paths that cannot be canonicalized return
/// `true` so the subsequent read reports the I/O error.
fn first_visit(path: &Path, visited: &mut Visited) -> bool {
    match std::fs::canonicalize(path) {
        Ok(canonical) => visited.insert(canonical),
        Err(_) => true,
    }
}

fn read_dir_recursive(
    path: &Path,
    visited: &mut Visited,
    out: &mut Vec<SdlSource>,
    errors: &mut Vec<Diagnostic>,
) {
    let display = path.display().to_string();
    match std::fs::canonicalize(path) {
        Ok(canonical) => {
            if !visited.insert(canonical) {
                return;
            }
        }
        Err(e) => {
            errors.push(
                Diagnostic::new(
                    DiagnosticCode::SdlRead,
                    format!("cannot resolve directory: {e}"),
                )
                .at(display),
            );
            return;
        }
    }
    let entries = match std::fs::read_dir(path) {
        Ok(rd) => collect_dir_entries(&display, rd.map(|res| res.map(|e| e.path())), errors),
        Err(e) => {
            errors.push(
                Diagnostic::new(
                    DiagnosticCode::SdlRead,
                    format!("cannot read directory: {e}"),
                )
                .at(display),
            );
            return;
        }
    };
    for entry in entries {
        // `metadata` follows symlinks: a symlinked directory is walked and a
        // symlinked SDL file is read like a regular one.
        match std::fs::metadata(&entry) {
            Ok(meta) if meta.is_dir() => read_dir_recursive(&entry, visited, out, errors),
            Ok(meta) if meta.is_file() && is_sdl_extension(&entry) => {
                if first_visit(&entry, visited) {
                    read_sdl_file(&entry, out, errors);
                }
            }
            // A broken SDL-named symlink (or an entry whose metadata cannot
            // be read) is reported by the read attempt.
            Err(_) if is_sdl_extension(&entry) => read_sdl_file(&entry, out, errors),
            // Non-SDL files, non-SDL broken symlinks and special files.
            Ok(_) | Err(_) => {}
        }
    }
}

/// Read `path`; a directory is read recursively (files ending in
/// `.graphql`, `.graphqls` or `.gql`, in path order).
///
/// Symlinked files and directories are followed. Each directory and SDL file
/// is read at most once per call, keyed by its canonical path: the first path
/// reaching it in sorted depth-first order wins. This breaks symlink cycles
/// (a link to an ancestor or two directories linking to each other) and also
/// collapses a directory or file reachable through several links, since
/// reading the same SDL twice could only produce duplicate-definition errors.
/// Broken SDL-named symlinks and unreadable entries are reported as
/// [`DiagnosticCode::SdlRead`]; other non-SDL entries are ignored.
pub(crate) fn read_path(path: &Path, out: &mut Vec<SdlSource>, errors: &mut Vec<Diagnostic>) {
    if std::fs::metadata(path).is_ok_and(|meta| meta.is_dir()) {
        let mut visited = Visited::new();
        read_dir_recursive(path, &mut visited, out, errors);
        return;
    }
    read_sdl_file(path, out, errors);
}

/// Kind of a named type in the index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Object,
    Interface,
    Union,
    Scalar,
    Enum,
    InputObject,
}

impl Kind {
    pub(crate) const fn describe(self) -> &'static str {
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

/// A byte range `(start, len)` inside [`SchemaIndex::strings`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StrSpan {
    start: u32,
    len: u32,
}

/// A linked chunk of items in a flat arena, used only when a type is extended
/// non-contiguously across definitions.
#[derive(Debug, Clone, Copy)]
struct RangeChunk {
    start: u32,
    len: u32,
    next: u32,
}

const NO_CHUNK: u32 = u32::MAX;
const EMPTY_SLOT: u32 = u32::MAX;
const INDEX_THRESHOLD: usize = 12;

#[derive(Debug, Clone, Copy)]
pub(crate) struct IndexedField {
    name: StrSpan,
    dirs_start: u32,
    dirs_len: u32,
    pub(crate) has_arguments: bool,
    /// `true` if the field's type is a list (`[T]` or `[T]!`).
    pub(crate) is_list: bool,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct IndexedType {
    name: StrSpan,
    pub(crate) kind: Kind,
    fields_start: u32,
    fields_len: u32,
    extra_fields_head: u32,
    extra_fields_tail: u32,
    impls_start: u32,
    impls_len: u32,
    extra_impls_head: u32,
    extra_impls_tail: u32,
}

/// Root operation kinds handled by [`RootState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Root {
    Query,
    Mutation,
    Subscription,
}

impl Root {
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn from_ast(op: ast::OperationType) -> Self {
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
    const fn default_name(self) -> &'static str {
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrimaryRootSlot {
    /// Bound to a defined `Kind::Object` type at `types[idx]`.
    Valid(usize),
    /// Explicitly declared, but no type with that name exists in the schema.
    Missing(StrSpan),
    /// Explicitly declared, but the named type is not an object type.
    NotObject { name: StrSpan, kind: Kind },
}

/// The resolved state of a single root operation slot (`query`, `mutation`, or
/// `subscription`) after [`SchemaIndex`] finishes indexing
/// (`spec/SdlIndex.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum RootSlot {
    /// No root type was declared (and no implicit default `Kind::Object` type applies).
    #[default]
    Unset,
    /// Bound to a defined `Kind::Object` type at `types[idx]`.
    Valid(usize),
    /// Explicitly declared in `schema { ... }` or `extend schema { ... }`, but
    /// no type with that name exists in the schema.
    Missing(StrSpan),
    /// Explicitly declared in `schema { ... }` or `extend schema { ... }`, but
    /// the named type is not an object type.
    NotObject { name: StrSpan, kind: Kind },
    /// Explicitly declared more than once for the same operation. Keeps the
    /// first-wins binding's resolution (`first`, matching `artemis-core`, with
    /// `schema { ... }` taking precedence over `extend schema { ... }`) plus
    /// the first conflicting duplicate binding name (`duplicate`).
    Duplicate {
        first: PrimaryRootSlot,
        duplicate: StrSpan,
    },
}

/// Borrowed view of the winning (first-wins) target of a declared root slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrimaryRoot<'a> {
    /// Valid root object type name (indexed with `Kind::Object`).
    Valid(&'a str),
    /// Explicitly bound to `name`, which is not defined in the schema.
    Missing(&'a str),
    /// Explicitly bound to `name`, which exists with non-object `kind`.
    NotObject { name: &'a str, kind: Kind },
}

/// Borrowed view of a resolved root operation slot on [`SchemaIndex`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResolvedRoot<'a> {
    /// No root type exists for this operation.
    Unset,
    /// Valid root object type name (indexed with `Kind::Object`).
    Valid(&'a str),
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ExtRoot {
    #[default]
    Unbound,
    Bound(StrSpan),
    Duplicate {
        first: StrSpan,
        duplicate: StrSpan,
    },
}

impl ExtRoot {
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn into_explicit(self) -> ExplicitRoot {
        match self {
            Self::Unbound => ExplicitRoot::Unbound,
            Self::Bound(span) => ExplicitRoot::FromExt(span),
            Self::Duplicate { first, duplicate } => {
                ExplicitRoot::DuplicateFromExt { first, duplicate }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn bind_ext(self, span: StrSpan) -> Self {
        match self {
            Self::Unbound => Self::Bound(span),
            Self::Bound(first) => Self::Duplicate {
                first,
                duplicate: span,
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ExplicitRoot {
    #[default]
    Unbound,
    FromSchema(StrSpan),
    FromExt(StrSpan),
    DuplicateFromSchema {
        first: StrSpan,
        duplicate: StrSpan,
    },
    DuplicateFromExt {
        first: StrSpan,
        duplicate: StrSpan,
    },
}

impl ExplicitRoot {
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn bind_schema(self, span: StrSpan) -> Self {
        match self {
            Self::Unbound => Self::FromSchema(span),
            Self::FromSchema(first) => Self::DuplicateFromSchema {
                first,
                duplicate: span,
            },
            Self::FromExt(ext_first)
            | Self::DuplicateFromExt {
                first: ext_first,
                duplicate: _,
            } => Self::DuplicateFromSchema {
                first: span,
                duplicate: ext_first,
            },
            Self::DuplicateFromSchema { first, duplicate } => {
                Self::DuplicateFromSchema { first, duplicate }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    const fn bind_ext(self, span: StrSpan) -> Self {
        match self {
            Self::Unbound => Self::FromExt(span),
            Self::FromSchema(first) => Self::DuplicateFromSchema {
                first,
                duplicate: span,
            },
            Self::FromExt(first) => Self::DuplicateFromExt {
                first,
                duplicate: span,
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
/// (`spec/SdlIndex.tla`). [`finish`](Self::finish) consumes the state and
/// returns the resolved [`RootSlot`]s, so an event after resolution does not
/// compile.
///
/// - [`Implicit`](Self::Implicit): no `schema { ... }` definition has been
///   seen yet. `extend schema { op: T }` records explicit bindings (first-wins,
///   tracking duplicates) while keeping default names (`Query`, `Mutation`,
///   `Subscription`) eligible for any unbound operation.
/// - [`Explicit`](Self::Explicit): a `schema { ... }` definition was seen;
///   only explicitly declared root operations (from `schema` or
///   `extend schema`, with `schema` taking precedence over `extend schema` and
///   first-wins within each) are resolved, never implicit default names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootState {
    Implicit { declared: [ExtRoot; 3] },
    Explicit { declared: [ExplicitRoot; 3] },
}

/// Events that advance [`RootState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootEvent {
    /// A `schema { ... }` definition was encountered.
    SchemaDef,
    /// A `schema { op: T }` root binding.
    BindSchema(Root, StrSpan),
    /// An `extend schema { op: T }` root binding.
    BindExt(Root, StrSpan),
}

/// Classification of a candidate root type name during [`RootState::finish`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootLookup {
    /// Defined as `Kind::Object` at `types[idx]`.
    Object(usize),
    /// Defined with a non-object `Kind` (or a GraphQL built-in scalar).
    NonObject(Kind),
    /// Not defined in the SDL.
    Missing,
}

#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_primary_slot(span: StrSpan, lookup: &impl Fn(StrSpan) -> RootLookup) -> PrimaryRootSlot {
    match lookup(span) {
        RootLookup::Object(idx) => PrimaryRootSlot::Valid(idx),
        RootLookup::NonObject(kind) => PrimaryRootSlot::NotObject { name: span, kind },
        RootLookup::Missing => PrimaryRootSlot::Missing(span),
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_declared_slot(span: StrSpan, lookup: &impl Fn(StrSpan) -> RootLookup) -> RootSlot {
    match resolve_primary_slot(span, lookup) {
        PrimaryRootSlot::Valid(idx) => RootSlot::Valid(idx),
        PrimaryRootSlot::NotObject { name, kind } => RootSlot::NotObject { name, kind },
        PrimaryRootSlot::Missing(name) => RootSlot::Missing(name),
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_default_slot(root: Root, lookup: &impl Fn(&str) -> RootLookup) -> RootSlot {
    match lookup(root.default_name()) {
        RootLookup::Object(idx) => RootSlot::Valid(idx),
        RootLookup::NonObject(_) | RootLookup::Missing => RootSlot::Unset,
    }
}

impl RootState {
    pub(crate) const fn new() -> Self {
        Self::Implicit {
            declared: [ExtRoot::Unbound; 3],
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
                    explicit[idx] = explicit[idx].bind_schema(name);
                    Self::Explicit { declared: explicit }
                }
                RootEvent::BindExt(root, name) => {
                    let idx = root.index();
                    declared[idx] = declared[idx].bind_ext(name);
                    Self::Implicit { declared }
                }
            },
            Self::Explicit { mut declared } => match event {
                RootEvent::SchemaDef => Self::Explicit { declared },
                RootEvent::BindSchema(root, name) => {
                    let idx = root.index();
                    declared[idx] = declared[idx].bind_schema(name);
                    Self::Explicit { declared }
                }
                RootEvent::BindExt(root, name) => {
                    let idx = root.index();
                    declared[idx] = declared[idx].bind_ext(name);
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
    pub(crate) fn finish(
        self,
        resolve_span: impl Fn(StrSpan) -> RootLookup,
        resolve_default: impl Fn(&str) -> RootLookup,
    ) -> [RootSlot; 3] {
        match self {
            Self::Implicit { declared } => ALL_ROOTS.map(|root| match declared[root.index()] {
                ExtRoot::Unbound => resolve_default_slot(root, &resolve_default),
                ExtRoot::Bound(span) => resolve_declared_slot(span, &resolve_span),
                ExtRoot::Duplicate { first, duplicate } => RootSlot::Duplicate {
                    first: resolve_primary_slot(first, &resolve_span),
                    duplicate,
                },
            }),
            Self::Explicit { declared } => ALL_ROOTS.map(|root| match declared[root.index()] {
                ExplicitRoot::Unbound => RootSlot::Unset,
                ExplicitRoot::FromSchema(span) | ExplicitRoot::FromExt(span) => {
                    resolve_declared_slot(span, &resolve_span)
                }
                ExplicitRoot::DuplicateFromSchema { first, duplicate }
                | ExplicitRoot::DuplicateFromExt { first, duplicate } => RootSlot::Duplicate {
                    first: resolve_primary_slot(first, &resolve_span),
                    duplicate,
                },
            }),
        }
    }
}

/// Names, kinds, fields and roots of the user's SDL (definitions and
/// extensions merged across all sources), stored in flat contiguous arenas
/// so startup verification allocates only a handful of buffers regardless of
/// schema size.
#[derive(Debug, Default)]
pub(crate) struct SchemaIndex {
    /// Contiguous UTF-8 arena holding every indexed type, field, directive and
    /// interface name.
    strings: String,
    /// Types in declaration order.
    types: Vec<IndexedType>,
    /// Flat open-addressed `(hash, type_idx)` index populated once
    /// `types.len() > INDEX_THRESHOLD`.
    type_slots: Vec<(u64, u32)>,
    type_mask: usize,
    /// Flat field arena indexed by `IndexedType`'s primary range and optional
    /// `extra_field_chunks`.
    fields: Vec<IndexedField>,
    extra_field_chunks: Vec<RangeChunk>,
    /// Flat field-directive arena (`StrSpan`s into `strings`).
    field_directives: Vec<StrSpan>,
    /// Flat implemented-interface arena (`StrSpan`s into `strings`).
    implements: Vec<StrSpan>,
    extra_impl_chunks: Vec<RangeChunk>,
    roots: [RootSlot; 3],
    directive_definitions: Vec<StrSpan>,
    pub(crate) federation_detected: bool,
}

/// A schema-level application linking the federation spec, under any name:
/// the link spec may be renamed (`@link(url: ".../link/v1.0", as: "lk")`
/// makes the federation link `@lk(url: ".../federation/v2.3")`), and an
/// application of the federation spec under a name that is not the link
/// directive is an error `artemis-federation` reports, so it must reach the
/// federation transform rather than build a plain schema.
fn is_federation_link(directive: &ast::Directive) -> bool {
    directive.arguments.iter().any(|a| {
        a.name.value.as_str() == "url"
            && Value::from_const_ast(&a.value)
                .as_ref()
                .and_then(Value::as_str)
                .is_some_and(|u| u.contains("specs.apollo.dev/federation/"))
    })
}

fn has_key(directives: &[ast::Directive]) -> bool {
    directives
        .iter()
        .any(|d| matches!(d.name.value.as_str(), "key" | "extends"))
}

struct ChunkRangeIter<'a, T> {
    items: &'a [T],
    extra: &'a [RangeChunk],
    cur: &'a [T],
    next_chunk: u32,
}

impl<'a, T> Iterator for ChunkRangeIter<'a, T> {
    type Item = &'a T;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some((first, rest)) = self.cur.split_first() {
                self.cur = rest;
                return Some(first);
            }
            if self.next_chunk == NO_CHUNK {
                return None;
            }
            let chunk = self.extra[self.next_chunk as usize];
            self.next_chunk = chunk.next;
            let start = chunk.start as usize;
            self.cur = &self.items[start..start + chunk.len as usize];
        }
    }
}

#[derive(Default)]
struct IndexCapacities {
    types: usize,
    fields: usize,
    directives: usize,
    implements: usize,
    directive_defs: usize,
    strings: usize,
}

impl IndexCapacities {
    fn count_fields(&mut self, fields: &[ast::FieldDefinition]) {
        self.fields += fields.len();
        for f in fields {
            self.strings += f.name.value.len();
            self.directives += f.directives.len();
            for d in &f.directives {
                self.strings += d.name.value.len();
            }
        }
    }
}

fn estimate_capacities(docs: &[ast::Document]) -> IndexCapacities {
    let mut cap = IndexCapacities::default();
    for doc in docs {
        for def in &doc.definitions {
            match def {
                ast::Definition::Schema(s) => {
                    for r in &s.root_operation_types {
                        cap.strings += r.type_name.value.len();
                    }
                }
                ast::Definition::SchemaExtension(s) => {
                    for r in &s.root_operation_types {
                        cap.strings += r.type_name.value.len();
                    }
                }
                ast::Definition::Directive(d) => {
                    cap.directive_defs += 1;
                    cap.strings += d.name.value.len();
                }
                ast::Definition::Type(t) => {
                    cap.types += 1;
                    cap.strings += t.name().value.len();
                    match t {
                        ast::TypeDefinition::Object(o) => {
                            cap.count_fields(&o.fields);
                            cap.implements += o.interfaces.len();
                            for imp in &o.interfaces {
                                cap.strings += imp.value.len();
                            }
                        }
                        ast::TypeDefinition::Interface(i) => cap.count_fields(&i.fields),
                        _ => {}
                    }
                }
                ast::Definition::TypeExtension(t) => {
                    cap.types += 1;
                    cap.strings += t.name().value.len();
                    match t {
                        ast::TypeExtension::Object(o) => {
                            cap.count_fields(&o.fields);
                            cap.implements += o.interfaces.len();
                            for imp in &o.interfaces {
                                cap.strings += imp.value.len();
                            }
                        }
                        ast::TypeExtension::Interface(i) => cap.count_fields(&i.fields),
                        _ => {}
                    }
                }
                _ => {}
            }
        }
    }
    cap
}

/// Phase-typed builder for [`SchemaIndex`]: resolves canonical definition kinds
/// up front (so a `TypeDefinition` decides its type's kind even when an earlier
/// `TypeExtension` appears in document order, while matching extensions preserve
/// document field order), holds the in-progress [`RootState`], and consumes
/// itself in [`finish`](Self::finish) so an unresolved `SchemaIndex` cannot be
/// constructed.
struct SchemaIndexBuilder<'a> {
    strings: String,
    types: Vec<IndexedType>,
    type_slots: Vec<(u64, u32)>,
    type_mask: usize,
    fields: Vec<IndexedField>,
    extra_field_chunks: Vec<RangeChunk>,
    field_directives: Vec<StrSpan>,
    implements: Vec<StrSpan>,
    extra_impl_chunks: Vec<RangeChunk>,
    directive_definitions: Vec<StrSpan>,
    federation_detected: bool,
    /// Canonical [`Kind`] of each `TypeDefinition` across all documents (first
    /// definition wins), collected before indexing definitions and extensions
    /// in document order so mismatched extensions are rejected even when they
    /// precede the definition.
    def_kinds: HashMap<&'a str, Kind, FnvBuildHasher>,
    root_state: RootState,
}

#[deny(clippy::wildcard_enum_match_arm)]
const fn type_def_kind(def: &ast::TypeDefinition) -> Kind {
    match def {
        ast::TypeDefinition::Object(_) => Kind::Object,
        ast::TypeDefinition::Interface(_) => Kind::Interface,
        ast::TypeDefinition::Union(_) => Kind::Union,
        ast::TypeDefinition::Scalar(_) => Kind::Scalar,
        ast::TypeDefinition::Enum(_) => Kind::Enum,
        ast::TypeDefinition::InputObject(_) => Kind::InputObject,
    }
}

impl<'a> SchemaIndexBuilder<'a> {
    fn with_capacities(cap: &IndexCapacities, docs: &'a [ast::Document]) -> Self {
        let (type_slots, type_mask) = if cap.types > INDEX_THRESHOLD {
            let min_slots = ((cap.types.saturating_mul(10)) / 7).saturating_add(1);
            let slot_cap = min_slots.max(16).next_power_of_two();
            (vec![(0, EMPTY_SLOT); slot_cap], slot_cap - 1)
        } else {
            (Vec::new(), 0)
        };

        let mut def_kinds = HashMap::with_capacity_and_hasher(cap.types, FnvBuildHasher);
        for doc in docs {
            for def in &doc.definitions {
                if let ast::Definition::Type(t) = def {
                    def_kinds
                        .entry(t.name().value.as_str())
                        .or_insert_with(|| type_def_kind(t));
                }
            }
        }

        Self {
            strings: String::with_capacity(cap.strings),
            types: Vec::with_capacity(cap.types),
            type_slots,
            type_mask,
            fields: Vec::with_capacity(cap.fields),
            extra_field_chunks: Vec::new(),
            field_directives: Vec::with_capacity(cap.directives),
            implements: Vec::with_capacity(cap.implements),
            extra_impl_chunks: Vec::new(),
            directive_definitions: Vec::with_capacity(cap.directive_defs),
            federation_detected: false,
            def_kinds,
            root_state: RootState::new(),
        }
    }

    #[inline]
    fn intern(&mut self, s: &str) -> StrSpan {
        let start = u32::try_from(self.strings.len()).expect("SDL index exceeds 4 GiB");
        let len = u32::try_from(s.len()).expect("identifier exceeds 4 GiB");
        self.strings.push_str(s);
        StrSpan { start, len }
    }

    #[inline]
    fn str(&self, span: StrSpan) -> &str {
        let start = span.start as usize;
        &self.strings[start..start + span.len as usize]
    }

    fn advance_roots(&mut self, event: RootEvent) {
        self.root_state = self.root_state.transition(event);
    }

    fn add_schema_roots(&mut self, roots: &[ast::RootOperationTypeDefinition]) {
        for r in roots {
            let span = self.intern(r.type_name.value.as_str());
            self.advance_roots(RootEvent::BindSchema(
                Root::from_ast(r.operation_type),
                span,
            ));
        }
    }

    fn add_ext_roots(&mut self, roots: &[ast::RootOperationTypeDefinition]) {
        for r in roots {
            let span = self.intern(r.type_name.value.as_str());
            self.advance_roots(RootEvent::BindExt(Root::from_ast(r.operation_type), span));
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn add_definitions(&mut self, definitions: &'a [ast::Definition]) {
        for def in definitions {
            match def {
                ast::Definition::Schema(s) => {
                    self.federation_detected |= s.directives.iter().any(is_federation_link);
                    match self.root_state {
                        RootState::Implicit { .. } => {
                            self.advance_roots(RootEvent::SchemaDef);
                            self.add_schema_roots(&s.root_operation_types);
                        }
                        // `artemis-core` ignores every `schema { ... }` after
                        // the first (building the schema reports it), so its
                        // roots never bind.
                        RootState::Explicit { .. } => {}
                    }
                }
                ast::Definition::SchemaExtension(s) => {
                    self.federation_detected |= s.directives.iter().any(is_federation_link);
                    self.add_ext_roots(&s.root_operation_types);
                }
                ast::Definition::Directive(d) => {
                    let span = self.intern(d.name.value.as_str());
                    self.directive_definitions.push(span);
                }
                ast::Definition::Type(t) => self.add_type(t),
                ast::Definition::TypeExtension(t) => self.add_extension(t),
                ast::Definition::DirectiveExtension(_)
                | ast::Definition::Operation(_)
                | ast::Definition::Fragment(_) => {}
            }
        }
    }

    fn rebuild_type_index(&mut self) {
        let min_slots = ((self.types.len().saturating_mul(10)) / 7).saturating_add(1);
        let cap = min_slots.max(16).next_power_of_two();
        let mask = cap - 1;
        let mut slots = vec![(0, EMPTY_SLOT); cap];
        for (i, t) in self.types.iter().enumerate() {
            let h = hash_str(self.str(t.name));
            #[allow(clippy::cast_possible_truncation)]
            let mut pos = (h as usize) & mask;
            while slots[pos].1 != EMPTY_SLOT {
                pos = (pos + 1) & mask;
            }
            slots[pos] = (h, u32::try_from(i).expect("type count fits in u32"));
        }
        self.type_slots = slots;
        self.type_mask = mask;
    }

    /// Return the index for `name` if it matches the canonical definition kind
    /// (when a `TypeDefinition` exists anywhere in the documents) and either
    /// does not yet exist or already has the matching [`Kind`]; mismatched
    /// definitions/extensions return `None` rather than corrupting a type's
    /// kind, fields, or interfaces.
    fn entry_if_kind(&mut self, name: &str, kind: Kind) -> Option<usize> {
        if let Some(&def_kind) = self.def_kinds.get(name)
            && def_kind != kind
        {
            return None;
        }
        if self.type_slots.is_empty() {
            if let Some(idx) = self.types.iter().position(|t| self.str(t.name) == name) {
                return (self.types[idx].kind == kind).then_some(idx);
            }
            let span = self.intern(name);
            let idx = self.types.len();
            self.types.push(IndexedType {
                name: span,
                kind,
                fields_start: 0,
                fields_len: 0,
                extra_fields_head: NO_CHUNK,
                extra_fields_tail: NO_CHUNK,
                impls_start: 0,
                impls_len: 0,
                extra_impls_head: NO_CHUNK,
                extra_impls_tail: NO_CHUNK,
            });
            if self.types.len() > INDEX_THRESHOLD {
                self.rebuild_type_index();
            }
            return Some(idx);
        }

        let h = hash_str(name);
        #[allow(clippy::cast_possible_truncation)]
        let mut pos = (h as usize) & self.type_mask;
        loop {
            let (slot_h, idx) = self.type_slots[pos];
            if idx == EMPTY_SLOT {
                let span = self.intern(name);
                let new_idx = self.types.len();
                self.types.push(IndexedType {
                    name: span,
                    kind,
                    fields_start: 0,
                    fields_len: 0,
                    extra_fields_head: NO_CHUNK,
                    extra_fields_tail: NO_CHUNK,
                    impls_start: 0,
                    impls_len: 0,
                    extra_impls_head: NO_CHUNK,
                    extra_impls_tail: NO_CHUNK,
                });
                if self.types.len().saturating_mul(10) > self.type_slots.len().saturating_mul(7) {
                    self.rebuild_type_index();
                } else {
                    self.type_slots[pos] =
                        (h, u32::try_from(new_idx).expect("type count fits in u32"));
                }
                return Some(new_idx);
            }
            if slot_h == h && self.str(self.types[idx as usize].name) == name {
                let idx = idx as usize;
                return (self.types[idx].kind == kind).then_some(idx);
            }
            pos = (pos + 1) & self.type_mask;
        }
    }

    fn extend_fields(&mut self, type_idx: usize, ast_fields: &[ast::FieldDefinition]) {
        if ast_fields.is_empty() {
            return;
        }
        let start = u32::try_from(self.fields.len()).expect("field count fits in u32");
        for f in ast_fields {
            let name = self.intern(f.name.value.as_str());
            let dirs_start =
                u32::try_from(self.field_directives.len()).expect("directive count fits in u32");
            for d in &f.directives {
                let d_span = self.intern(d.name.value.as_str());
                self.field_directives.push(d_span);
            }
            let dirs_len = u32::try_from(f.directives.len()).expect("directive count fits in u32");
            self.fields.push(IndexedField {
                name,
                dirs_start,
                dirs_len,
                has_arguments: !f.arguments.is_empty(),
                is_list: f.ty.is_list(),
            });
        }
        let len = u32::try_from(ast_fields.len()).expect("field count fits in u32");
        let t = &mut self.types[type_idx];
        if t.fields_len == 0 {
            t.fields_start = start;
            t.fields_len = len;
        } else if t.extra_fields_head == NO_CHUNK && t.fields_start + t.fields_len == start {
            t.fields_len += len;
        } else {
            let chunk_idx =
                u32::try_from(self.extra_field_chunks.len()).expect("chunk count fits in u32");
            self.extra_field_chunks.push(RangeChunk {
                start,
                len,
                next: NO_CHUNK,
            });
            if t.extra_fields_tail == NO_CHUNK {
                t.extra_fields_head = chunk_idx;
            } else {
                self.extra_field_chunks[t.extra_fields_tail as usize].next = chunk_idx;
            }
            t.extra_fields_tail = chunk_idx;
        }
    }

    fn extend_implements(&mut self, type_idx: usize, ast_impls: &[ast::Name]) {
        if ast_impls.is_empty() {
            return;
        }
        let start = u32::try_from(self.implements.len()).expect("implements count fits in u32");
        for imp in ast_impls {
            let span = self.intern(imp.value.as_str());
            self.implements.push(span);
        }
        let len = u32::try_from(ast_impls.len()).expect("implements count fits in u32");
        let t = &mut self.types[type_idx];
        if t.impls_len == 0 {
            t.impls_start = start;
            t.impls_len = len;
        } else if t.extra_impls_head == NO_CHUNK && t.impls_start + t.impls_len == start {
            t.impls_len += len;
        } else {
            let chunk_idx =
                u32::try_from(self.extra_impl_chunks.len()).expect("chunk count fits in u32");
            self.extra_impl_chunks.push(RangeChunk {
                start,
                len,
                next: NO_CHUNK,
            });
            if t.extra_impls_tail == NO_CHUNK {
                t.extra_impls_head = chunk_idx;
            } else {
                self.extra_impl_chunks[t.extra_impls_tail as usize].next = chunk_idx;
            }
            t.extra_impls_tail = chunk_idx;
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn add_type(&mut self, def: &ast::TypeDefinition) {
        let name = def.name().value.as_str();
        match def {
            ast::TypeDefinition::Object(o) => {
                self.federation_detected |= has_key(&o.directives);
                if let Some(idx) = self.entry_if_kind(name, Kind::Object) {
                    self.extend_fields(idx, &o.fields);
                    self.extend_implements(idx, &o.interfaces);
                }
            }
            ast::TypeDefinition::Interface(i) => {
                self.federation_detected |= has_key(&i.directives);
                if let Some(idx) = self.entry_if_kind(name, Kind::Interface) {
                    self.extend_fields(idx, &i.fields);
                }
            }
            ast::TypeDefinition::Union(_) => {
                let _ = self.entry_if_kind(name, Kind::Union);
            }
            ast::TypeDefinition::Scalar(_) => {
                let _ = self.entry_if_kind(name, Kind::Scalar);
            }
            ast::TypeDefinition::Enum(_) => {
                let _ = self.entry_if_kind(name, Kind::Enum);
            }
            ast::TypeDefinition::InputObject(_) => {
                let _ = self.entry_if_kind(name, Kind::InputObject);
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn add_extension(&mut self, ext: &ast::TypeExtension) {
        let name = ext.name().value.as_str();
        // A federation subgraph may extend types it does not define; the
        // extension then stands for the definition (the federation
        // transform promotes it the same way).
        match ext {
            ast::TypeExtension::Object(o) => {
                self.federation_detected |= has_key(&o.directives);
                if let Some(idx) = self.entry_if_kind(name, Kind::Object) {
                    self.extend_fields(idx, &o.fields);
                    self.extend_implements(idx, &o.interfaces);
                }
            }
            ast::TypeExtension::Interface(i) => {
                self.federation_detected |= has_key(&i.directives);
                if let Some(idx) = self.entry_if_kind(name, Kind::Interface) {
                    self.extend_fields(idx, &i.fields);
                }
            }
            ast::TypeExtension::Union(_) => {
                let _ = self.entry_if_kind(name, Kind::Union);
            }
            ast::TypeExtension::Scalar(_) => {
                let _ = self.entry_if_kind(name, Kind::Scalar);
            }
            ast::TypeExtension::Enum(_) => {
                let _ = self.entry_if_kind(name, Kind::Enum);
            }
            ast::TypeExtension::InputObject(_) => {
                let _ = self.entry_if_kind(name, Kind::InputObject);
            }
        }
    }

    fn finish(self) -> SchemaIndex {
        let Self {
            strings,
            types,
            type_slots,
            type_mask,
            fields,
            extra_field_chunks,
            field_directives,
            implements,
            extra_impl_chunks,
            directive_definitions,
            federation_detected,
            def_kinds: _,
            root_state,
        } = self;

        let mut index = SchemaIndex {
            strings,
            types,
            type_slots,
            type_mask,
            fields,
            extra_field_chunks,
            field_directives,
            implements,
            extra_impl_chunks,
            roots: [RootSlot::Unset; 3],
            directive_definitions,
            federation_detected,
        };
        index.roots = root_state.finish(
            |span| index.lookup_root_type(index.str(span)),
            |name| index.lookup_root_type(name),
        );
        index
    }
}

impl SchemaIndex {
    pub(crate) fn new(docs: &[ast::Document]) -> Self {
        let cap = estimate_capacities(docs);
        let mut builder = SchemaIndexBuilder::with_capacities(&cap, docs);
        for doc in docs {
            builder.add_definitions(&doc.definitions);
        }
        builder.finish()
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn lookup_root_type(&self, name: &str) -> RootLookup {
        if artemis_core::is_builtin_scalar(name) {
            return RootLookup::NonObject(Kind::Scalar);
        }
        match self.find_type_idx(name) {
            Some(idx) => match self.types[idx].kind {
                Kind::Object => RootLookup::Object(idx),
                kind @ (Kind::Interface
                | Kind::Union
                | Kind::Scalar
                | Kind::Enum
                | Kind::InputObject) => RootLookup::NonObject(kind),
            },
            None => RootLookup::Missing,
        }
    }

    #[inline]
    pub(crate) fn str(&self, span: StrSpan) -> &str {
        let start = span.start as usize;
        &self.strings[start..start + span.len as usize]
    }

    fn find_type_idx(&self, name: &str) -> Option<usize> {
        if self.type_slots.is_empty() {
            self.types.iter().position(|t| self.str(t.name) == name)
        } else {
            let h = hash_str(name);
            #[allow(clippy::cast_possible_truncation)]
            let mut pos = (h as usize) & self.type_mask;
            loop {
                let (slot_h, idx) = self.type_slots[pos];
                if idx == EMPTY_SLOT {
                    return None;
                }
                if slot_h == h && self.str(self.types[idx as usize].name) == name {
                    return Some(idx as usize);
                }
                pos = (pos + 1) & self.type_mask;
            }
        }
    }

    #[inline]
    pub(crate) fn get(&self, name: &str) -> Option<&IndexedType> {
        self.find_type_idx(name).map(|i| &self.types[i])
    }

    #[inline]
    pub(crate) fn field<'a>(&'a self, t: &IndexedType, name: &str) -> Option<&'a IndexedField> {
        self.type_fields(t).find(|f| self.str(f.name) == name)
    }

    #[inline]
    pub(crate) fn type_fields<'a>(
        &'a self,
        t: &IndexedType,
    ) -> impl Iterator<Item = &'a IndexedField> {
        let start = t.fields_start as usize;
        let len = t.fields_len as usize;
        ChunkRangeIter {
            items: &self.fields,
            extra: &self.extra_field_chunks,
            cur: &self.fields[start..start + len],
            next_chunk: t.extra_fields_head,
        }
    }

    #[inline]
    pub(crate) fn field_name(&self, f: &IndexedField) -> &str {
        self.str(f.name)
    }

    #[inline]
    pub(crate) fn field_directives<'a>(
        &'a self,
        f: &IndexedField,
    ) -> impl Iterator<Item = &'a str> {
        let start = f.dirs_start as usize;
        let len = f.dirs_len as usize;
        self.field_directives[start..start + len]
            .iter()
            .map(|&span| self.str(span))
    }

    #[inline]
    pub(crate) fn directive_definitions(&self) -> impl Iterator<Item = &str> {
        self.directive_definitions
            .iter()
            .map(|&span| self.str(span))
    }

    /// Types in declaration order.
    #[inline]
    pub(crate) fn types(&self) -> impl Iterator<Item = (&str, &IndexedType)> {
        self.types.iter().map(|t| (self.str(t.name), t))
    }

    #[inline]
    pub(crate) fn type_names(&self) -> impl Iterator<Item = &str> {
        self.types.iter().map(|t| self.str(t.name))
    }

    #[inline]
    pub(crate) fn object_type_names(&self) -> impl Iterator<Item = &str> {
        self.types
            .iter()
            .filter(|t| t.kind == Kind::Object)
            .map(|t| self.str(t.name))
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn resolve_primary_root(&self, slot: PrimaryRootSlot) -> PrimaryRoot<'_> {
        match slot {
            PrimaryRootSlot::Valid(idx) => PrimaryRoot::Valid(self.str(self.types[idx].name)),
            PrimaryRootSlot::Missing(span) => PrimaryRoot::Missing(self.str(span)),
            PrimaryRootSlot::NotObject { name, kind } => PrimaryRoot::NotObject {
                name: self.str(name),
                kind,
            },
        }
    }

    /// Resolve a root operation slot to its validated status (`Valid`, `Unset`,
    /// `Missing`, `NotObject`, or `Duplicate`).
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn resolve_root(&self, op: ast::OperationType) -> ResolvedRoot<'_> {
        match self.roots[Root::from_ast(op).index()] {
            RootSlot::Unset => ResolvedRoot::Unset,
            RootSlot::Valid(idx) => ResolvedRoot::Valid(self.str(self.types[idx].name)),
            RootSlot::Missing(span) => ResolvedRoot::Missing(self.str(span)),
            RootSlot::NotObject { name, kind } => ResolvedRoot::NotObject {
                name: self.str(name),
                kind,
            },
            RootSlot::Duplicate { first, duplicate } => ResolvedRoot::Duplicate {
                first: self.resolve_primary_root(first),
                duplicate: self.str(duplicate),
            },
        }
    }

    /// The name of a valid root operation type (defined and `Kind::Object`;
    /// first-wins when declared more than once, matching `artemis-core`).
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn root(&self, op: ast::OperationType) -> Option<&str> {
        match self.resolve_root(op) {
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

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn is_root(&self, name: &str) -> bool {
        self.roots.iter().any(|slot| match *slot {
            RootSlot::Valid(idx) => self.str(self.types[idx].name) == name,
            RootSlot::Duplicate {
                first,
                duplicate: _,
            } => match first {
                PrimaryRootSlot::Valid(idx) => self.str(self.types[idx].name) == name,
                PrimaryRootSlot::Missing(_) | PrimaryRootSlot::NotObject { .. } => false,
            },
            RootSlot::Unset | RootSlot::Missing(_) | RootSlot::NotObject { .. } => false,
        })
    }

    /// Object types implementing `interface`.
    pub(crate) fn implementers<'a>(&'a self, interface: &'a str) -> impl Iterator<Item = &'a str> {
        self.types.iter().filter_map(move |t| {
            let start = t.impls_start as usize;
            let len = t.impls_len as usize;
            let mut iter = ChunkRangeIter {
                items: &self.implements,
                extra: &self.extra_impl_chunks,
                cur: &self.implements[start..start + len],
                next_chunk: t.extra_impls_head,
            };
            iter.any(|&span| self.str(span) == interface)
                .then(|| self.str(t.name))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::path::PathBuf;

    use artemis_parser as ast;

    use crate::diagnostics::{Diagnostic, DiagnosticCode};

    use super::{
        ExplicitRoot, ExtRoot, Kind, PrimaryRoot, PrimaryRootSlot, ResolvedRoot, Root, RootEvent,
        RootLookup, RootSlot, RootState, SchemaIndex, StrSpan, collect_dir_entries,
    };

    fn parse_index(sources: &[&str]) -> SchemaIndex {
        let docs: Vec<ast::Document> = sources
            .iter()
            .map(|src| {
                ast::parse_type_system(src)
                    .into_result()
                    .expect("test SDL must parse")
            })
            .collect();
        SchemaIndex::new(&docs)
    }

    #[test]
    fn collect_dir_entries_records_per_entry_io_errors_and_sorts_valid_paths() {
        let mut errors: Vec<Diagnostic> = Vec::new();
        let entries = vec![
            Ok(PathBuf::from("dir/b.graphql")),
            Err(io::Error::new(io::ErrorKind::PermissionDenied, "denied")),
            Ok(PathBuf::from("dir/a.graphql")),
            Err(io::Error::other("broken entry")),
        ];

        let paths = collect_dir_entries("dir", entries, &mut errors);
        assert_eq!(
            paths,
            vec![
                PathBuf::from("dir/a.graphql"),
                PathBuf::from("dir/b.graphql"),
            ]
        );
        assert_eq!(errors.len(), 2);
        assert!(errors.iter().all(|d| d.code == DiagnosticCode::SdlRead));
        assert!(
            errors
                .iter()
                .all(|d| d.coordinate.as_deref() == Some("dir"))
        );
        assert!(errors[0].message.contains("denied"), "{}", errors[0]);
        assert!(errors[1].message.contains("broken entry"), "{}", errors[1]);
    }

    /// Pins `ImplicitQueryPreserved` from `spec/SdlIndex.tla`.
    #[test]
    fn extend_schema_preserves_implicit_query_root() {
        let index = parse_index(&["type Query { hello: String }
             type CustomMutation { set: String }
             extend schema { mutation: CustomMutation }"]);
        assert_eq!(index.root(ast::OperationType::Query), Some("Query"));
        assert_eq!(
            index.root(ast::OperationType::Mutation),
            Some("CustomMutation")
        );
        assert_eq!(index.root(ast::OperationType::Subscription), None);
        assert!(index.is_root("Query"));
        assert!(index.is_root("CustomMutation"));
    }

    /// Pins `ImplicitQueryPreserved` + `SchemaExtensionRootPreserved`.
    #[test]
    fn extend_schema_preserves_implicit_query_and_overrides_default_mutation() {
        let index = parse_index(&["type Query { hello: String }
             type Mutation { ignored: String }
             type CustomMutation { set: String }
             extend schema { mutation: CustomMutation }"]);
        assert_eq!(index.root(ast::OperationType::Query), Some("Query"));
        assert_eq!(
            index.root(ast::OperationType::Mutation),
            Some("CustomMutation")
        );
        assert!(!index.is_root("Mutation"));
    }

    /// Pins `NoMissingRoot` from `spec/SdlIndex.tla`.
    #[test]
    fn missing_explicit_root_is_not_exposed_as_valid_root() {
        let index = parse_index(&["schema { query: MissingQ }"]);
        assert_eq!(index.root(ast::OperationType::Query), None);
        assert!(!index.is_root("MissingQ"));

        let index_ext = parse_index(&["type Query { hello: String }
             extend schema { mutation: MissingM }"]);
        assert_eq!(index_ext.root(ast::OperationType::Query), Some("Query"));
        assert_eq!(index_ext.root(ast::OperationType::Mutation), None);
        assert!(!index_ext.is_root("MissingM"));
    }

    /// Pins `ResolvedRootIsObject` from `spec/SdlIndex.tla`.
    #[test]
    fn non_object_explicit_root_is_not_exposed_as_valid_root() {
        let index = parse_index(&["schema { query: BadScalar }
             scalar BadScalar"]);
        assert_eq!(index.root(ast::OperationType::Query), None);
        assert!(!index.is_root("BadScalar"));
    }

    /// Pins `NoMismatchedExtensionLeak` from `spec/SdlIndex.tla` in both orders.
    #[test]
    fn mismatched_extension_does_not_leak_fields_or_implements() {
        for sources in [
            [
                "extend type Node implements Marker { ghost: String }",
                "interface Node { id: ID! } interface Marker { id: ID! }",
            ],
            [
                "interface Node { id: ID! } interface Marker { id: ID! }",
                "extend type Node implements Marker { ghost: String }",
            ],
        ] {
            let index = parse_index(&sources);
            let node = index.get("Node").expect("Node indexed");
            assert_eq!(node.kind, Kind::Interface);
            assert!(
                index.field(node, "ghost").is_none(),
                "mismatched extend type leaked field onto interface"
            );
            assert!(
                index.implementers("Marker").next().is_none(),
                "mismatched extend type leaked interface into implementers()"
            );
        }

        for sources in [
            [
                "extend interface Query { ghost: String }",
                "type Query { ok: String }",
            ],
            [
                "type Query { ok: String }",
                "extend interface Query { ghost: String }",
            ],
        ] {
            let index = parse_index(&sources);
            let q = index.get("Query").expect("Query indexed");
            assert_eq!(q.kind, Kind::Object);
            assert!(
                index.field(q, "ghost").is_none(),
                "mismatched extend interface leaked field onto object"
            );
        }
    }

    /// Table-driven conformance test pinning every `(RootState, RootEvent)`
    /// transition and `finish` from both states against `spec/SdlIndex.tla`.
    /// Events after `finish` do not compile because `finish` consumes `self`.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn root_state_transition_table_agrees_with_model() {
        let s_schema_a = StrSpan { start: 0, len: 1 };
        let s_schema_b = StrSpan { start: 1, len: 1 };
        let s_ext_a = StrSpan { start: 2, len: 7 };
        let s_ext_b = StrSpan { start: 9, len: 5 };
        let s_ext_c = StrSpan { start: 14, len: 5 };
        let s_ghost = StrSpan { start: 19, len: 8 };

        // 1. Implicit + BindExt: Unbound -> Bound -> Duplicate (absorbing, first-wins).
        let imp_bound = RootState::new().transition(RootEvent::BindExt(Root::Mutation, s_ext_a));
        assert_eq!(
            imp_bound,
            RootState::Implicit {
                declared: [ExtRoot::Unbound, ExtRoot::Bound(s_ext_a), ExtRoot::Unbound],
            }
        );

        let imp_dup = imp_bound.transition(RootEvent::BindExt(Root::Mutation, s_ext_b));
        assert_eq!(
            imp_dup,
            RootState::Implicit {
                declared: [
                    ExtRoot::Unbound,
                    ExtRoot::Duplicate {
                        first: s_ext_a,
                        duplicate: s_ext_b,
                    },
                    ExtRoot::Unbound,
                ],
            }
        );
        // Third BindExt keeps original first and duplicate.
        assert_eq!(
            imp_dup.transition(RootEvent::BindExt(Root::Mutation, s_ext_c)),
            imp_dup
        );

        // 2. Implicit + SchemaDef promotes ExtRoot -> ExplicitRoot preserving bindings.
        let exp_from_ext = imp_bound.transition(RootEvent::SchemaDef);
        assert_eq!(
            exp_from_ext,
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::FromExt(s_ext_a),
                    ExplicitRoot::Unbound,
                ],
            }
        );
        // Duplicate SchemaDef in Explicit is idempotent and preserves bindings.
        assert_eq!(exp_from_ext.transition(RootEvent::SchemaDef), exp_from_ext);

        let exp_dup_from_ext = imp_dup.transition(RootEvent::SchemaDef);
        assert_eq!(
            exp_dup_from_ext,
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::DuplicateFromExt {
                        first: s_ext_a,
                        duplicate: s_ext_b,
                    },
                    ExplicitRoot::Unbound,
                ],
            }
        );

        // 3. Implicit + BindSchema promotes to Explicit directly and gives schema precedence.
        assert_eq!(
            RootState::new().transition(RootEvent::BindSchema(Root::Query, s_schema_a)),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::FromSchema(s_schema_a),
                    ExplicitRoot::Unbound,
                    ExplicitRoot::Unbound,
                ],
            }
        );
        assert_eq!(
            imp_bound.transition(RootEvent::BindSchema(Root::Mutation, s_schema_a)),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::DuplicateFromSchema {
                        first: s_schema_a,
                        duplicate: s_ext_a,
                    },
                    ExplicitRoot::Unbound,
                ],
            }
        );
        assert_eq!(
            imp_dup.transition(RootEvent::BindSchema(Root::Mutation, s_schema_a)),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::DuplicateFromSchema {
                        first: s_schema_a,
                        duplicate: s_ext_a,
                    },
                    ExplicitRoot::Unbound,
                ],
            }
        );

        // 4. Explicit + BindSchema and Explicit + BindExt across all 5 ExplicitRoot states.
        let exp_schema = RootState::new()
            .transition(RootEvent::SchemaDef)
            .transition(RootEvent::BindSchema(Root::Query, s_schema_a));
        assert_eq!(
            exp_schema,
            RootState::Explicit {
                declared: [
                    ExplicitRoot::FromSchema(s_schema_a),
                    ExplicitRoot::Unbound,
                    ExplicitRoot::Unbound,
                ],
            }
        );
        // Schema then Schema -> DuplicateFromSchema (first wins).
        let exp_schema_dup = exp_schema.transition(RootEvent::BindSchema(Root::Query, s_schema_b));
        assert_eq!(
            exp_schema_dup,
            RootState::Explicit {
                declared: [
                    ExplicitRoot::DuplicateFromSchema {
                        first: s_schema_a,
                        duplicate: s_schema_b,
                    },
                    ExplicitRoot::Unbound,
                    ExplicitRoot::Unbound,
                ],
            }
        );
        // Absorbing: further BindSchema or BindExt cannot change first or duplicate.
        assert_eq!(
            exp_schema_dup.transition(RootEvent::BindSchema(Root::Query, s_ext_c)),
            exp_schema_dup
        );
        assert_eq!(
            exp_schema_dup.transition(RootEvent::BindExt(Root::Query, s_ext_c)),
            exp_schema_dup
        );
        // Schema then Ext -> DuplicateFromSchema (schema wins).
        assert_eq!(
            exp_schema.transition(RootEvent::BindExt(Root::Query, s_ext_a)),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::DuplicateFromSchema {
                        first: s_schema_a,
                        duplicate: s_ext_a,
                    },
                    ExplicitRoot::Unbound,
                    ExplicitRoot::Unbound,
                ],
            }
        );
        // Ext then Schema (after SchemaDef) -> DuplicateFromSchema (schema wins).
        assert_eq!(
            exp_from_ext.transition(RootEvent::BindSchema(Root::Mutation, s_schema_a)),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::DuplicateFromSchema {
                        first: s_schema_a,
                        duplicate: s_ext_a,
                    },
                    ExplicitRoot::Unbound,
                ],
            }
        );
        // DuplicateFromExt + BindSchema -> schema supersedes ext_first.
        assert_eq!(
            exp_dup_from_ext.transition(RootEvent::BindSchema(Root::Mutation, s_schema_a)),
            RootState::Explicit {
                declared: [
                    ExplicitRoot::Unbound,
                    ExplicitRoot::DuplicateFromSchema {
                        first: s_schema_a,
                        duplicate: s_ext_a,
                    },
                    ExplicitRoot::Unbound,
                ],
            }
        );
        // DuplicateFromExt + BindExt -> stays DuplicateFromExt keeping first.
        assert_eq!(
            exp_dup_from_ext.transition(RootEvent::BindExt(Root::Mutation, s_ext_c)),
            exp_dup_from_ext
        );
        // Explicit Unbound + BindExt -> FromExt.
        assert_eq!(
            RootState::new()
                .transition(RootEvent::SchemaDef)
                .transition(RootEvent::BindExt(Root::Mutation, s_ext_a)),
            exp_from_ext
        );

        // 5. Implicit finish fills unbound slots from default Object types,
        //    preserves explicit bindings (including duplicates), and leaves
        //    non-Object defaults Unset.
        let by_span = |span: StrSpan| {
            if span == s_ext_a {
                RootLookup::Object(2)
            } else if span == s_schema_a {
                RootLookup::Object(3)
            } else {
                RootLookup::Missing
            }
        };
        let by_default = |name: &str| match name {
            "Query" => RootLookup::Object(0),
            "Mutation" => RootLookup::Object(1),
            "Subscription" => RootLookup::NonObject(Kind::Enum),
            _ => RootLookup::Missing,
        };
        assert_eq!(
            imp_bound.finish(by_span, by_default),
            [RootSlot::Valid(0), RootSlot::Valid(2), RootSlot::Unset]
        );
        assert_eq!(
            imp_dup.finish(by_span, by_default),
            [
                RootSlot::Valid(0),
                RootSlot::Duplicate {
                    first: PrimaryRootSlot::Valid(2),
                    duplicate: s_ext_b,
                },
                RootSlot::Unset,
            ]
        );

        // 6. Explicit finish never binds default Query/Mutation/Subscription.
        assert_eq!(
            exp_from_ext.finish(by_span, by_default),
            [RootSlot::Unset, RootSlot::Valid(2), RootSlot::Unset]
        );
        assert_eq!(
            exp_schema_dup.finish(by_span, by_default),
            [
                RootSlot::Duplicate {
                    first: PrimaryRootSlot::Valid(3),
                    duplicate: s_schema_b,
                },
                RootSlot::Unset,
                RootSlot::Unset,
            ]
        );

        // 7. Missing explicit binding produces RootSlot::Missing; duplicate
        //    with missing first produces Duplicate { first: Missing, .. }.
        assert_eq!(
            RootState::new()
                .transition(RootEvent::BindExt(Root::Subscription, s_ghost))
                .finish(|_| RootLookup::Missing, |_| RootLookup::Missing),
            [RootSlot::Unset, RootSlot::Unset, RootSlot::Missing(s_ghost)]
        );
        assert_eq!(
            RootState::new()
                .transition(RootEvent::BindSchema(Root::Query, s_ghost))
                .transition(RootEvent::BindExt(Root::Query, s_schema_a))
                .finish(by_span, |_| RootLookup::Missing),
            [
                RootSlot::Duplicate {
                    first: PrimaryRootSlot::Missing(s_ghost),
                    duplicate: s_schema_a,
                },
                RootSlot::Unset,
                RootSlot::Unset,
            ]
        );
    }

    #[test]
    fn root_state_classifies_every_non_object_kind() {
        let s_bad = StrSpan { start: 0, len: 4 };
        for kind in [
            Kind::Interface,
            Kind::Union,
            Kind::Scalar,
            Kind::Enum,
            Kind::InputObject,
        ] {
            assert_eq!(
                RootState::new().finish(
                    |_| RootLookup::Missing,
                    |name| {
                        if name == "Query" {
                            RootLookup::NonObject(kind)
                        } else {
                            RootLookup::Missing
                        }
                    },
                ),
                [RootSlot::Unset, RootSlot::Unset, RootSlot::Unset],
                "default Query with kind {kind:?} should stay Unset"
            );
            assert_eq!(
                RootState::new()
                    .transition(RootEvent::SchemaDef)
                    .transition(RootEvent::BindSchema(Root::Query, s_bad))
                    .finish(
                        |span| {
                            if span == s_bad {
                                RootLookup::NonObject(kind)
                            } else {
                                RootLookup::Missing
                            }
                        },
                        |_| RootLookup::Missing,
                    ),
                [
                    RootSlot::NotObject { name: s_bad, kind },
                    RootSlot::Unset,
                    RootSlot::Unset,
                ],
                "explicit BadQ with kind {kind:?} should be NotObject"
            );
        }
    }

    /// Pins first-wins duplicate root operation binding across `schema`,
    /// `extend schema`, same-block duplicates, and document orderings against
    /// `spec/SdlIndex.tla` and `artemis-core`.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn sdl_index_duplicate_roots_keep_first_wins_and_record_duplicate() {
        // 1. `schema { query: A }` + `extend schema { query: B }` in both orders:
        //    `schema` wins (`A`) and `B` is recorded as duplicate.
        for sources in [
            [
                "schema { query: A }",
                "extend schema { query: B }",
                "type A { a: Int } type B { b: Int }",
            ],
            [
                "extend schema { query: B }",
                "schema { query: A }",
                "type A { a: Int } type B { b: Int }",
            ],
        ] {
            let index = parse_index(&sources);
            assert_eq!(
                index.resolve_root(ast::OperationType::Query),
                ResolvedRoot::Duplicate {
                    first: PrimaryRoot::Valid("A"),
                    duplicate: "B",
                },
                "{sources:?}"
            );
            assert_eq!(index.root(ast::OperationType::Query), Some("A"));
            assert!(index.is_root("A"));
            assert!(!index.is_root("B"));
        }

        // 2. Duplicate inside one `schema` block: first wins.
        let same_block =
            parse_index(&["schema { query: A, query: B } type A { a: Int } type B { b: Int }"]);
        assert_eq!(
            same_block.resolve_root(ast::OperationType::Query),
            ResolvedRoot::Duplicate {
                first: PrimaryRoot::Valid("A"),
                duplicate: "B",
            }
        );
        assert_eq!(same_block.root(ast::OperationType::Query), Some("A"));

        // 3. Duplicate across two `extend schema` blocks without `schema`:
        //    first extension wins and implicit `Query` default is preserved.
        let ext_dup = parse_index(&[
            "type Query { q: Int } type M1 { a: Int } type M2 { b: Int }",
            "extend schema { mutation: M1 }",
            "extend schema { mutation: M2 }",
        ]);
        assert_eq!(ext_dup.root(ast::OperationType::Query), Some("Query"));
        assert_eq!(
            ext_dup.resolve_root(ast::OperationType::Mutation),
            ResolvedRoot::Duplicate {
                first: PrimaryRoot::Valid("M1"),
                duplicate: "M2",
            }
        );
        assert_eq!(ext_dup.root(ast::OperationType::Mutation), Some("M1"));
        assert!(ext_dup.is_root("M1"));
        assert!(!ext_dup.is_root("M2"));

        // 4. Two extensions before `schema { query: A }`: `schema` wins.
        let two_exts_then_schema = parse_index(&[
            "extend schema { query: B }",
            "extend schema { query: C }",
            "schema { query: A }",
            "type A { a: Int } type B { b: Int } type C { c: Int }",
        ]);
        assert_eq!(
            two_exts_then_schema.resolve_root(ast::OperationType::Query),
            ResolvedRoot::Duplicate {
                first: PrimaryRoot::Valid("A"),
                duplicate: "B",
            }
        );
        assert_eq!(
            two_exts_then_schema.root(ast::OperationType::Query),
            Some("A")
        );

        // 5. Same-name duplicate (`query: A` twice) is still classified as Duplicate.
        let same_name = parse_index(&[
            "schema { query: A }",
            "extend schema { query: A }",
            "type A { a: Int }",
        ]);
        assert_eq!(
            same_name.resolve_root(ast::OperationType::Query),
            ResolvedRoot::Duplicate {
                first: PrimaryRoot::Valid("A"),
                duplicate: "A",
            }
        );

        // 6. Duplicate where first is Missing or NotObject and second is a valid
        //    Object: first-wins keeps root() == None (NoMissingRoot / ResolvedRootIsObject).
        let missing_first = parse_index(&[
            "schema { query: MissingA }",
            "extend schema { query: ValidB }",
            "type ValidB { b: Int }",
        ]);
        assert_eq!(
            missing_first.resolve_root(ast::OperationType::Query),
            ResolvedRoot::Duplicate {
                first: PrimaryRoot::Missing("MissingA"),
                duplicate: "ValidB",
            }
        );
        assert_eq!(missing_first.root(ast::OperationType::Query), None);
        assert!(!missing_first.is_root("ValidB"));

        let bad_kind_first = parse_index(&[
            "schema { query: BadScalar }",
            "extend schema { query: ValidB }",
            "scalar BadScalar type ValidB { b: Int }",
        ]);
        assert_eq!(
            bad_kind_first.resolve_root(ast::OperationType::Query),
            ResolvedRoot::Duplicate {
                first: PrimaryRoot::NotObject {
                    name: "BadScalar",
                    kind: Kind::Scalar,
                },
                duplicate: "ValidB",
            }
        );
        assert_eq!(bad_kind_first.root(ast::OperationType::Query), None);
        assert!(!bad_kind_first.is_root("ValidB"));
    }

    /// Order-independence & `Schema` vs `SchemaExtension` semantics pinned
    /// against `spec/SdlIndex.tla`.
    #[test]
    fn sdl_index_order_independence_agrees_with_model() {
        let parts = [
            "extend schema { mutation: CustomM }",
            "type Query { q: Int }",
            "type Mutation { m: Int }",
            "type CustomM { cm: Int }",
        ];
        for order in [[0, 1, 2, 3], [3, 2, 1, 0], [1, 0, 3, 2], [2, 3, 0, 1]] {
            let sources = order.map(|i| parts[i]);
            let index = parse_index(&sources);
            assert_eq!(
                index.root(ast::OperationType::Query),
                Some("Query"),
                "order {order:?}"
            );
            assert_eq!(
                index.root(ast::OperationType::Mutation),
                Some("CustomM"),
                "order {order:?}"
            );
            assert_eq!(
                index.root(ast::OperationType::Subscription),
                None,
                "order {order:?}"
            );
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
            let sources = order.map(|i| shared_parts[i]);
            let index = parse_index(&sources);
            assert_eq!(
                index.root(ast::OperationType::Query),
                Some("CustomQ"),
                "order {order:?}"
            );
            assert_eq!(
                index.root(ast::OperationType::Mutation),
                Some("CustomQ"),
                "order {order:?}"
            );
            assert_eq!(
                index.root(ast::OperationType::Subscription),
                None,
                "order {order:?}"
            );
            assert!(index.is_root("CustomQ"));
            assert!(!index.is_root("Query"));
            assert!(!index.is_root("Subscription"));
        }

        // Directive-only `extend schema` (Apollo Federation v2) + `extend type Query`
        // keeps Query bound as default Object root.
        let fed = parse_index(&[r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@key"])
            extend type Query { me: String }
        "#]);
        assert!(fed.federation_detected);
        assert_eq!(fed.root(ast::OperationType::Query), Some("Query"));
        assert_eq!(fed.root(ast::OperationType::Mutation), None);

        // `extend schema { mutation: MissingM }` without `schema { ... }` still
        // preserves implicit `Query` while classifying `Mutation` as `Missing`.
        let ext_missing = parse_index(&[
            "extend schema { mutation: MissingM }",
            "type Query { ok: Int }",
            "type Mutation { fallbackShouldNotWin: Int }",
        ]);
        assert_eq!(ext_missing.root(ast::OperationType::Query), Some("Query"));
        assert_eq!(ext_missing.root(ast::OperationType::Mutation), None);
        assert_eq!(
            ext_missing.resolve_root(ast::OperationType::Mutation),
            ResolvedRoot::Missing("MissingM")
        );

        // Explicit `schema { query: Query }` suppresses implicit Mutation/Subscription.
        let explicit_default = parse_index(&[
            "schema { query: Query }",
            "type Query { ok: Int }",
            "type Mutation { m: Int }",
            "type Subscription { s: Int }",
        ]);
        assert_eq!(
            explicit_default.root(ast::OperationType::Query),
            Some("Query")
        );
        assert_eq!(explicit_default.root(ast::OperationType::Mutation), None);
        assert_eq!(
            explicit_default.root(ast::OperationType::Subscription),
            None
        );

        // Built-in scalar `String` as explicit root is classified as NotObject,
        // even if a bogus `type String` is declared.
        let builtin_root = parse_index(&["schema { query: String }", "type String { evil: Int }"]);
        assert_eq!(builtin_root.root(ast::OperationType::Query), None);
        assert_eq!(
            builtin_root.resolve_root(ast::OperationType::Query),
            ResolvedRoot::NotObject {
                name: "String",
                kind: Kind::Scalar,
            }
        );
    }

    /// A definition decides its type's kind wherever it appears, for both small
    /// linear-scan indexes and hash-indexed schemas (`> INDEX_THRESHOLD` types).
    #[test]
    fn sdl_index_definition_wins_over_earlier_mismatched_extension() {
        let ext = "extend type Node implements Marker { stray: Int }";
        let mut padding = String::new();
        for i in 0..16 {
            use std::fmt::Write as _;
            let _ = writeln!(padding, "type Pad{i} {{ x: Int }}");
        }

        for (def, kind) in [
            ("interface Node { id: ID! }", Kind::Interface),
            ("union Node = Pad0", Kind::Union),
            ("scalar Node", Kind::Scalar),
            ("enum Node { A }", Kind::Enum),
            ("input Node { id: ID! }", Kind::InputObject),
        ] {
            for extra in ["type Pad0 { x: Int }", padding.as_str()] {
                for sources in [
                    [extra, "interface Marker { id: ID! }", ext, def],
                    [extra, "interface Marker { id: ID! }", def, ext],
                ] {
                    let index = parse_index(&sources);
                    let info = index.get("Node").expect("Node indexed");
                    assert_eq!(info.kind, kind, "{sources:?}");
                    assert!(index.field(info, "stray").is_none(), "{sources:?}");
                    assert!(index.implementers("Marker").next().is_none(), "{sources:?}");
                }
            }
        }

        // Matching extensions survive a mismatched one, in every permutation.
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
            let sources = order.map(|i| parts[i]);
            let index = parse_index(&sources);
            assert_eq!(
                index.root(ast::OperationType::Mutation),
                Some("Mutation"),
                "{order:?}"
            );
            let info = index.get("Mutation").expect("Mutation indexed");
            assert_eq!(info.kind, Kind::Object, "{order:?}");
            assert!(index.field(info, "a").is_some(), "{order:?}");
            assert!(index.field(info, "b").is_some(), "{order:?}");
        }

        // Duplicate mismatched type definitions keep the first definition's kind.
        let dup = parse_index(&["type Foo { a: Int }", "scalar Foo"]);
        let foo = dup.get("Foo").expect("Foo indexed");
        assert_eq!(foo.kind, Kind::Object);
        assert!(dup.field(foo, "a").is_some());
    }
}
