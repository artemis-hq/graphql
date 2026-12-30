//! SDL sources and the lightweight index the startup verification runs
//! against.
//!
//! Verification uses an index of the user's SDL rather than the built
//! schema so that resolver problems are still reported when the schema
//! itself has errors: one failed build lists everything.

mod fs;
mod roots;

use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};

use artemis_core::Value;
use artemis_parser as ast;

pub(crate) use fs::{SdlSource, read_path};
pub(crate) use roots::{PrimaryRoot, PrimaryRootSlot, ResolvedRoot, RootSlot};
use roots::{Root, RootEvent, RootLookup, RootState};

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

#[inline]
fn to_u32(len: usize, what: &str) -> u32 {
    u32::try_from(len).unwrap_or_else(|_| panic!("{what} exceeds u32::MAX"))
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

/// Primary contiguous range plus optional linked-chunk chain for non-contiguous
/// type extensions in a flat arena.
#[derive(Debug, Clone, Copy)]
struct ChunkList {
    start: u32,
    len: u32,
    extra_head: u32,
    extra_tail: u32,
}

impl ChunkList {
    const EMPTY: Self = Self {
        start: 0,
        len: 0,
        extra_head: NO_CHUNK,
        extra_tail: NO_CHUNK,
    };

    fn push_range(&mut self, start: u32, len: u32, extra_chunks: &mut Vec<RangeChunk>) {
        if self.len == 0 {
            self.start = start;
            self.len = len;
        } else if self.extra_head == NO_CHUNK && self.start + self.len == start {
            self.len += len;
        } else {
            let chunk_idx = to_u32(extra_chunks.len(), "chunk count");
            extra_chunks.push(RangeChunk {
                start,
                len,
                next: NO_CHUNK,
            });
            if self.extra_tail == NO_CHUNK {
                self.extra_head = chunk_idx;
            } else {
                extra_chunks[self.extra_tail as usize].next = chunk_idx;
            }
            self.extra_tail = chunk_idx;
        }
    }

    #[inline]
    fn iter<'a, T>(&self, items: &'a [T], extra: &'a [RangeChunk]) -> ChunkRangeIter<'a, T> {
        let start = self.start as usize;
        let len = self.len as usize;
        ChunkRangeIter {
            items,
            extra,
            cur: &items[start..start + len],
            next_chunk: self.extra_head,
        }
    }
}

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
    fields: ChunkList,
    impls: ChunkList,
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
    /// Flat field arena indexed by `IndexedType::fields`.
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
        let start = to_u32(self.strings.len(), "SDL index string arena");
        let len = to_u32(s.len(), "identifier length");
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
            slots[pos] = (h, to_u32(i, "type count"));
        }
        self.type_slots = slots;
        self.type_mask = mask;
    }

    fn push_type(&mut self, name: &str, kind: Kind) -> usize {
        let span = self.intern(name);
        let idx = self.types.len();
        self.types.push(IndexedType {
            name: span,
            kind,
            fields: ChunkList::EMPTY,
            impls: ChunkList::EMPTY,
        });
        idx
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
            let idx = self.push_type(name, kind);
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
                let new_idx = self.push_type(name, kind);
                if self.types.len().saturating_mul(10) > self.type_slots.len().saturating_mul(7) {
                    self.rebuild_type_index();
                } else {
                    self.type_slots[pos] = (h, to_u32(new_idx, "type count"));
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
        let start = to_u32(self.fields.len(), "field count");
        for f in ast_fields {
            let name = self.intern(f.name.value.as_str());
            let dirs_start = to_u32(self.field_directives.len(), "directive count");
            for d in &f.directives {
                let d_span = self.intern(d.name.value.as_str());
                self.field_directives.push(d_span);
            }
            let dirs_len = to_u32(f.directives.len(), "directive count");
            self.fields.push(IndexedField {
                name,
                dirs_start,
                dirs_len,
                has_arguments: !f.arguments.is_empty(),
                is_list: f.ty.is_list(),
            });
        }
        let len = to_u32(ast_fields.len(), "field count");
        self.types[type_idx]
            .fields
            .push_range(start, len, &mut self.extra_field_chunks);
    }

    fn extend_implements(&mut self, type_idx: usize, ast_impls: &[ast::Name]) {
        if ast_impls.is_empty() {
            return;
        }
        let start = to_u32(self.implements.len(), "implements count");
        for imp in ast_impls {
            let span = self.intern(imp.value.as_str());
            self.implements.push(span);
        }
        let len = to_u32(ast_impls.len(), "implements count");
        self.types[type_idx]
            .impls
            .push_range(start, len, &mut self.extra_impl_chunks);
    }

    fn record_object(
        &mut self,
        name: &str,
        directives: &[ast::Directive],
        fields: &[ast::FieldDefinition],
        interfaces: &[ast::Name],
    ) {
        self.federation_detected |= has_key(directives);
        if let Some(idx) = self.entry_if_kind(name, Kind::Object) {
            self.extend_fields(idx, fields);
            self.extend_implements(idx, interfaces);
        }
    }

    fn record_interface(
        &mut self,
        name: &str,
        directives: &[ast::Directive],
        fields: &[ast::FieldDefinition],
    ) {
        self.federation_detected |= has_key(directives);
        if let Some(idx) = self.entry_if_kind(name, Kind::Interface) {
            self.extend_fields(idx, fields);
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn add_type(&mut self, def: &ast::TypeDefinition) {
        let name = def.name().value.as_str();
        match def {
            ast::TypeDefinition::Object(o) => {
                self.record_object(name, &o.directives, &o.fields, &o.interfaces);
            }
            ast::TypeDefinition::Interface(i) => {
                self.record_interface(name, &i.directives, &i.fields);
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
                self.record_object(name, &o.directives, &o.fields, &o.interfaces);
            }
            ast::TypeExtension::Interface(i) => {
                self.record_interface(name, &i.directives, &i.fields);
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
        t.fields.iter(&self.fields, &self.extra_field_chunks)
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
    pub(crate) fn implementers<'a, 'b>(
        &'a self,
        interface: &'b str,
    ) -> impl Iterator<Item = &'a str> + use<'a, 'b> {
        self.types
            .iter()
            .filter(move |t| {
                t.impls
                    .iter(&self.implements, &self.extra_impl_chunks)
                    .any(|&span| self.str(span) == interface)
            })
            .map(|t| self.str(t.name))
    }
}

#[cfg(test)]
mod tests {
    use artemis_parser as ast;

    use super::{Kind, PrimaryRoot, ResolvedRoot, SchemaIndex};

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

    /// Order-independence, federation directive detection, and built-in scalar
    /// root rejection at the `SchemaIndex` layer (`spec/SdlIndex.tla`).
    #[test]
    fn sdl_index_root_resolution_and_order_independence() {
        let parts = [
            "extend schema { mutation: CustomM }",
            "type Query { q: Int }",
            "type Mutation { m: Int }",
            "type CustomM { cm: Int }",
        ];
        for order in [[0, 1, 2, 3], [3, 2, 1, 0], [1, 0, 3, 2]] {
            let sources = order.map(|i| parts[i]);
            let index = parse_index(&sources);
            assert_eq!(index.root(ast::OperationType::Query), Some("Query"));
            assert_eq!(index.root(ast::OperationType::Mutation), Some("CustomM"));
            assert_eq!(index.root(ast::OperationType::Subscription), None);
        }

        // Duplicate bindings across two `extend schema` blocks before `schema { query: A }`:
        // `schema` takes precedence and records the first ext binding as duplicate.
        let index = parse_index(&[
            "extend schema { query: B }",
            "extend schema { query: C }",
            "schema { query: A }",
            "type A { a: Int } type B { b: Int } type C { c: Int }",
        ]);
        assert_eq!(
            index.resolve_root(ast::OperationType::Query),
            ResolvedRoot::Duplicate {
                first: PrimaryRoot::Valid("A"),
                duplicate: "B",
            }
        );

        // Directive-only `extend schema` detects federation and preserves default Query.
        let fed = parse_index(&[r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@key"])
            extend type Query { me: String }
        "#]);
        assert!(fed.federation_detected);
        assert_eq!(fed.root(ast::OperationType::Query), Some("Query"));

        // Built-in scalar `String` as explicit root is NotObject even if `type String` exists.
        let builtin = parse_index(&["schema { query: String }", "type String { evil: Int }"]);
        assert_eq!(
            builtin.resolve_root(ast::OperationType::Query),
            ResolvedRoot::NotObject {
                name: "String",
                kind: Kind::Scalar,
            }
        );
    }

    /// A definition decides its type's kind wherever it appears, for both small
    /// linear-scan indexes and hash-indexed schemas (`> INDEX_THRESHOLD` types),
    /// and matching extensions survive a mismatched one in every permutation.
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

        let dup = parse_index(&["type Foo { a: Int }", "scalar Foo"]);
        let foo = dup.get("Foo").expect("Foo indexed");
        assert_eq!(foo.kind, Kind::Object);
        assert!(dup.field(foo, "a").is_some());
    }
}
