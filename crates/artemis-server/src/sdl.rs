//! SDL sources and the lightweight index the startup verification runs
//! against.
//!
//! Verification uses an index of the user's SDL rather than the built
//! schema so that resolver problems are still reported when the schema
//! itself has errors: one failed build lists everything.

use std::collections::HashSet;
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
    roots: [Option<StrSpan>; 3],
    directive_definitions: Vec<StrSpan>,
    pub(crate) federation_detected: bool,
}

const fn op_index(op: ast::OperationType) -> usize {
    match op {
        ast::OperationType::Query => 0,
        ast::OperationType::Mutation => 1,
        ast::OperationType::Subscription => 2,
    }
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

impl SchemaIndex {
    pub(crate) fn new(docs: &[ast::Document]) -> Self {
        let cap = estimate_capacities(docs);
        let (type_slots, type_mask) = if cap.types > INDEX_THRESHOLD {
            let min_slots = ((cap.types.saturating_mul(10)) / 7).saturating_add(1);
            let slot_cap = min_slots.max(16).next_power_of_two();
            (vec![(0, EMPTY_SLOT); slot_cap], slot_cap - 1)
        } else {
            (Vec::new(), 0)
        };

        let mut index = Self {
            strings: String::with_capacity(cap.strings),
            types: Vec::with_capacity(cap.types),
            type_slots,
            type_mask,
            fields: Vec::with_capacity(cap.fields),
            extra_field_chunks: Vec::new(),
            field_directives: Vec::with_capacity(cap.directives),
            implements: Vec::with_capacity(cap.implements),
            extra_impl_chunks: Vec::new(),
            roots: [None, None, None],
            directive_definitions: Vec::with_capacity(cap.directive_defs),
            federation_detected: false,
        };

        let mut explicit_roots = false;
        for doc in docs {
            for def in &doc.definitions {
                match def {
                    ast::Definition::Schema(s) => {
                        explicit_roots = true;
                        index.federation_detected |= s.directives.iter().any(is_federation_link);
                        index.add_roots(&s.root_operation_types);
                    }
                    ast::Definition::SchemaExtension(s) => {
                        explicit_roots |= !s.root_operation_types.is_empty();
                        index.federation_detected |= s.directives.iter().any(is_federation_link);
                        index.add_roots(&s.root_operation_types);
                    }
                    ast::Definition::Directive(d) => {
                        let span = index.intern(d.name.value.as_str());
                        index.directive_definitions.push(span);
                    }
                    ast::Definition::Type(t) => index.add_type(t),
                    ast::Definition::TypeExtension(t) => index.add_extension(t),
                    _ => {}
                }
            }
        }
        if !explicit_roots {
            for (i, name) in ["Query", "Mutation", "Subscription"]
                .into_iter()
                .enumerate()
            {
                if let Some(t) = index.get(name)
                    && t.kind == Kind::Object
                {
                    index.roots[i] = Some(t.name);
                }
            }
        }
        index
    }

    #[inline]
    fn intern(&mut self, s: &str) -> StrSpan {
        let start = u32::try_from(self.strings.len()).expect("SDL index exceeds 4 GiB");
        let len = u32::try_from(s.len()).expect("identifier exceeds 4 GiB");
        self.strings.push_str(s);
        StrSpan { start, len }
    }

    #[inline]
    pub(crate) fn str(&self, span: StrSpan) -> &str {
        let start = span.start as usize;
        &self.strings[start..start + span.len as usize]
    }

    fn add_roots(&mut self, roots: &[ast::RootOperationTypeDefinition]) {
        for r in roots {
            let span = self.intern(r.type_name.value.as_str());
            self.roots[op_index(r.operation_type)] = Some(span);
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

    fn entry_idx(&mut self, name: &str, kind: Kind) -> usize {
        if self.type_slots.is_empty() {
            if let Some(idx) = self.types.iter().position(|t| self.str(t.name) == name) {
                return idx;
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
            return idx;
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
                return new_idx;
            }
            if slot_h == h && self.str(self.types[idx as usize].name) == name {
                return idx as usize;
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

    fn add_type(&mut self, def: &ast::TypeDefinition) {
        let name = def.name().value.as_str();
        match def {
            ast::TypeDefinition::Object(o) => {
                self.federation_detected |= has_key(&o.directives);
                let idx = self.entry_idx(name, Kind::Object);
                self.types[idx].kind = Kind::Object;
                self.extend_fields(idx, &o.fields);
                self.extend_implements(idx, &o.interfaces);
            }
            ast::TypeDefinition::Interface(i) => {
                self.federation_detected |= has_key(&i.directives);
                let idx = self.entry_idx(name, Kind::Interface);
                self.types[idx].kind = Kind::Interface;
                self.extend_fields(idx, &i.fields);
            }
            ast::TypeDefinition::Union(_) => {
                let idx = self.entry_idx(name, Kind::Union);
                self.types[idx].kind = Kind::Union;
            }
            ast::TypeDefinition::Scalar(_) => {
                let idx = self.entry_idx(name, Kind::Scalar);
                self.types[idx].kind = Kind::Scalar;
            }
            ast::TypeDefinition::Enum(_) => {
                let idx = self.entry_idx(name, Kind::Enum);
                self.types[idx].kind = Kind::Enum;
            }
            ast::TypeDefinition::InputObject(_) => {
                let idx = self.entry_idx(name, Kind::InputObject);
                self.types[idx].kind = Kind::InputObject;
            }
        }
    }

    fn add_extension(&mut self, ext: &ast::TypeExtension) {
        let name = ext.name().value.as_str();
        // A federation subgraph may extend types it does not define; the
        // extension then stands for the definition (the federation
        // transform promotes it the same way).
        match ext {
            ast::TypeExtension::Object(o) => {
                self.federation_detected |= has_key(&o.directives);
                let idx = self.entry_idx(name, Kind::Object);
                self.extend_fields(idx, &o.fields);
                self.extend_implements(idx, &o.interfaces);
            }
            ast::TypeExtension::Interface(i) => {
                self.federation_detected |= has_key(&i.directives);
                let idx = self.entry_idx(name, Kind::Interface);
                self.extend_fields(idx, &i.fields);
            }
            ast::TypeExtension::Union(_) => {
                self.entry_idx(name, Kind::Union);
            }
            ast::TypeExtension::Scalar(_) => {
                self.entry_idx(name, Kind::Scalar);
            }
            ast::TypeExtension::Enum(_) => {
                self.entry_idx(name, Kind::Enum);
            }
            ast::TypeExtension::InputObject(_) => {
                self.entry_idx(name, Kind::InputObject);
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
    pub(crate) fn root(&self, op: ast::OperationType) -> Option<&str> {
        self.roots[op_index(op)].map(|span| self.str(span))
    }

    #[inline]
    pub(crate) fn is_root(&self, name: &str) -> bool {
        self.roots
            .iter()
            .flatten()
            .any(|&span| self.str(span) == name)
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

    use crate::diagnostics::{Diagnostic, DiagnosticCode};

    use super::collect_dir_entries;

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
}
