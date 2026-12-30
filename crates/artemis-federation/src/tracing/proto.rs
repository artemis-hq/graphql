//! Hand-written proto3 wire encoder for Apollo's `Trace` message (`ftv1`).
//!
//! Field numbers and wire types follow `reports.proto` from:
//! - `apollographql/apollo-server` (`packages/usage-reporting-protobuf/src/reports.proto`,
//!   commit `f620f5ea708be8a530fe3fcfaf8348618cdd9654`, fetched 2026-12-06)
//! - `apollographql/federation-jvm` (`graphql-java-support/src/main/proto/reports.proto`,
//!   commit `0eaaf338a0076e09293dd2450e4aec28b4ee09fe`, fetched 2026-12-06)
//! - `protocolbuffers/protobuf` (`src/google/protobuf/timestamp.proto`,
//!   fetched 2026-12-06)
//!
//! Only the inline-trace subset of `Trace` (`start_time`, `end_time`,
//! `duration_ns`, `root`, plus `Node`, `Error`, `Location`, and
//! `google.protobuf.Timestamp`) is encoded.

use std::time::{SystemTime, UNIX_EPOCH};

use artemis_core::TypeRef;

const WIRE_VARINT: u8 = 0;
const WIRE_LEN: u8 = 2;

const fn tag(field_number: u8, wire_type: u8) -> u8 {
    // All inline-trace field numbers are <= 14, so `(field_number << 3) | wire_type`
    // fits in a single-byte varint (< 128).
    debug_assert!(field_number <= 15);
    (field_number << 3) | wire_type
}

// google.protobuf.Timestamp field tags
const TAG_TS_SECONDS: u8 = tag(1, WIRE_VARINT);
const TAG_TS_NANOS: u8 = tag(2, WIRE_VARINT);

// Trace field tags
const TAG_TRACE_END_TIME: u8 = tag(3, WIRE_LEN);
const TAG_TRACE_START_TIME: u8 = tag(4, WIRE_LEN);
const TAG_TRACE_DURATION_NS: u8 = tag(11, WIRE_VARINT);
const TAG_TRACE_ROOT: u8 = tag(14, WIRE_LEN);

// Trace.Node field tags
const TAG_NODE_RESPONSE_NAME: u8 = tag(1, WIRE_LEN);
const TAG_NODE_INDEX: u8 = tag(2, WIRE_VARINT);
const TAG_NODE_TYPE: u8 = tag(3, WIRE_LEN);
const TAG_NODE_START_TIME: u8 = tag(8, WIRE_VARINT);
const TAG_NODE_END_TIME: u8 = tag(9, WIRE_VARINT);
const TAG_NODE_ERROR: u8 = tag(11, WIRE_LEN);
const TAG_NODE_CHILD: u8 = tag(12, WIRE_LEN);
const TAG_NODE_PARENT_TYPE: u8 = tag(13, WIRE_LEN);
const TAG_NODE_ORIGINAL_FIELD_NAME: u8 = tag(14, WIRE_LEN);

// Trace.Error field tags
const TAG_ERROR_MESSAGE: u8 = tag(1, WIRE_LEN);
const TAG_ERROR_LOCATION: u8 = tag(2, WIRE_LEN);
const TAG_ERROR_TIME_NS: u8 = tag(3, WIRE_VARINT);
const TAG_ERROR_JSON: u8 = tag(4, WIRE_LEN);

// Trace.Location field tags
const TAG_LOC_LINE: u8 = tag(1, WIRE_VARINT);
const TAG_LOC_COLUMN: u8 = tag(2, WIRE_VARINT);

/// Sentinel index for empty intrusive links in the node/error arenas.
pub(crate) const NONE: u32 = u32::MAX;

/// Compact handle into [`StringTable`]. `StrId::EMPTY` (`0`) always represents
/// the empty string `""` (and is also the empty-bucket sentinel).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub(crate) struct StrId(pub(crate) u32);

impl StrId {
    pub(crate) const EMPTY: Self = Self(0);

    #[inline]
    pub(crate) const fn is_empty(self) -> bool {
        self.0 == 0
    }
}

/// Byte slice inside [`StringTable`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub(crate) struct StrSpan {
    pub(crate) offset: u32,
    pub(crate) len: u32,
}

impl StrSpan {
    const EMPTY: Self = Self { offset: 0, len: 0 };
}

/// Inline byte comparison fast path for short GraphQL identifiers (`<= 16`
/// bytes) using overlapping fixed-width loads so LLVM inlines the common case
/// without dynamic-library `memcmp` PLT calls or a large jump table.
#[allow(clippy::inline_always)]
#[inline(always)]
pub(crate) fn bytes_eq(a: &[u8], b: &[u8]) -> bool {
    let len = a.len();
    if len != b.len() {
        return false;
    }
    if len >= 8 {
        if len <= 16
            && let (Some(a_lo), Some(b_lo), Some(a_hi), Some(b_hi)) = (
                a.first_chunk::<8>(),
                b.first_chunk::<8>(),
                a.last_chunk::<8>(),
                b.last_chunk::<8>(),
            )
        {
            return u64::from_ne_bytes(*a_lo) == u64::from_ne_bytes(*b_lo)
                && u64::from_ne_bytes(*a_hi) == u64::from_ne_bytes(*b_hi);
        }
        return bytes_eq_long(a, b);
    }
    if len >= 4
        && let (Some(a_lo), Some(b_lo), Some(a_hi), Some(b_hi)) = (
            a.first_chunk::<4>(),
            b.first_chunk::<4>(),
            a.last_chunk::<4>(),
            b.last_chunk::<4>(),
        )
    {
        return u32::from_ne_bytes(*a_lo) == u32::from_ne_bytes(*b_lo)
            && u32::from_ne_bytes(*a_hi) == u32::from_ne_bytes(*b_hi);
    }
    if len >= 2
        && let (Some(a_lo), Some(b_lo), Some(a_hi), Some(b_hi)) = (
            a.first_chunk::<2>(),
            b.first_chunk::<2>(),
            a.last_chunk::<2>(),
            b.last_chunk::<2>(),
        )
    {
        return u16::from_ne_bytes(*a_lo) == u16::from_ne_bytes(*b_lo)
            && u16::from_ne_bytes(*a_hi) == u16::from_ne_bytes(*b_hi);
    }
    len == 0 || a[0] == b[0]
}

#[cold]
#[inline(never)]
fn bytes_eq_long(a: &[u8], b: &[u8]) -> bool {
    a == b
}

#[inline]
pub(crate) fn str_eq(a: &str, b: &str) -> bool {
    bytes_eq(a.as_bytes(), b.as_bytes())
}

const INLINE_BUCKETS: usize = 64;
const INLINE_SPANS: usize = 32;

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
enum BucketStorage {
    Inline([StrId; INLINE_BUCKETS]),
    Heap(Vec<StrId>),
}

impl BucketStorage {
    #[inline]
    fn as_slice(&self) -> &[StrId] {
        match self {
            Self::Inline(arr) => arr,
            Self::Heap(v) => v,
        }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [StrId] {
        match self {
            Self::Inline(arr) => arr,
            Self::Heap(v) => v,
        }
    }
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
enum SpanStorage {
    Inline {
        buf: [StrSpan; INLINE_SPANS],
        len: usize,
    },
    Heap(Vec<StrSpan>),
}

impl SpanStorage {
    fn new() -> Self {
        let mut buf = [StrSpan::EMPTY; INLINE_SPANS];
        buf[0] = StrSpan::EMPTY;
        Self::Inline { buf, len: 1 }
    }

    #[inline]
    fn as_slice(&self) -> &[StrSpan] {
        match self {
            Self::Inline { buf, len } => &buf[..*len],
            Self::Heap(v) => v.as_slice(),
        }
    }

    #[inline]
    fn get(&self, id: StrId) -> StrSpan {
        match self {
            Self::Inline { buf, .. } => buf[id.0 as usize],
            Self::Heap(v) => v[id.0 as usize],
        }
    }

    #[inline]
    fn push(&mut self, span: StrSpan) -> StrId {
        match self {
            Self::Inline { buf, len } if *len < INLINE_SPANS => {
                let id = u32::try_from(*len).expect("ftv1 string table overflow");
                buf[*len] = span;
                *len += 1;
                StrId(id)
            }
            Self::Inline { buf, len } => {
                let mut v = Vec::with_capacity(INLINE_SPANS * 2);
                v.extend_from_slice(&buf[..*len]);
                let id = u32::try_from(v.len()).expect("ftv1 string table overflow");
                v.push(span);
                *self = Self::Heap(v);
                StrId(id)
            }
            Self::Heap(v) => {
                let id = u32::try_from(v.len()).expect("ftv1 string table overflow");
                v.push(span);
                StrId(id)
            }
        }
    }
}

/// Request-local string arena and open-addressed interner for `ftv1` field,
/// parent type, and return type names.
///
/// A typical GraphQL query resolves hundreds or thousands of fields that share
/// only a handful of distinct schema strings, so interning collapses per-field
/// string allocations down to O(unique strings) in one contiguous buffer.
/// Small tables (< 31 unique strings) keep their hash buckets and span index
/// inline in `TraceState` with zero extra heap allocations.
#[derive(Debug)]
pub(crate) struct StringTable {
    buf: String,
    spans: SpanStorage,
    buckets: BucketStorage,
    count: usize,
}

impl StringTable {
    pub(crate) fn new() -> Self {
        Self {
            buf: String::with_capacity(256),
            spans: SpanStorage::new(),
            buckets: BucketStorage::Inline([StrId::EMPTY; INLINE_BUCKETS]),
            count: 0,
        }
    }

    #[inline]
    pub(crate) fn spans_slice(&self) -> &[StrSpan] {
        self.spans.as_slice()
    }

    #[inline]
    pub(crate) fn text(&self) -> &str {
        &self.buf
    }

    #[inline]
    pub(crate) fn get_bytes(&self, id: StrId) -> &[u8] {
        if id.is_empty() {
            return b"";
        }
        let span = self.spans.get(id);
        let start = span.offset as usize;
        let end = start + span.len as usize;
        &self.buf.as_bytes()[start..end]
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn get(&self, id: StrId) -> &str {
        if id.is_empty() {
            return "";
        }
        let span = self.spans.get(id);
        let start = span.offset as usize;
        let end = start + span.len as usize;
        &self.buf[start..end]
    }

    /// Look up an already-interned string without mutating the table.
    #[inline]
    pub(crate) fn lookup(&self, s: &str) -> Option<StrId> {
        if s.is_empty() {
            return Some(StrId::EMPTY);
        }
        let bytes = s.as_bytes();
        let hash = fnv1a_hash(bytes);
        let buckets = self.buckets.as_slice();
        let mask = buckets.len() - 1;
        let mut slot = hash & mask;
        loop {
            let entry = buckets[slot];
            if entry.is_empty() {
                return None;
            }
            let span = self.spans.get(entry);
            if span.len as usize == bytes.len() {
                let start = span.offset as usize;
                let end = start + span.len as usize;
                if bytes_eq(&self.buf.as_bytes()[start..end], bytes) {
                    return Some(entry);
                }
            }
            slot = (slot + 1) & mask;
        }
    }

    /// Intern `s` and return its [`StrId`].
    #[inline]
    pub(crate) fn intern(&mut self, s: &str) -> StrId {
        if s.is_empty() {
            return StrId::EMPTY;
        }
        let bytes = s.as_bytes();
        let hash = fnv1a_hash(bytes);
        let buckets = self.buckets.as_slice();
        let mask = buckets.len() - 1;
        let mut slot = hash & mask;
        loop {
            let entry = buckets[slot];
            if entry.is_empty() {
                break;
            }
            let span = self.spans.get(entry);
            if span.len as usize == bytes.len() {
                let start = span.offset as usize;
                let end = start + span.len as usize;
                if bytes_eq(&self.buf.as_bytes()[start..end], bytes) {
                    return entry;
                }
            }
            slot = (slot + 1) & mask;
        }
        let offset = u32::try_from(self.buf.len()).expect("ftv1 string table overflow");
        let len = u32::try_from(bytes.len()).expect("ftv1 string length overflow");
        self.buf.push_str(s);
        let id = self.spans.push(StrSpan { offset, len });
        self.insert_new(slot, id);
        id
    }

    /// Format `ty` directly into the arena (without `core::fmt` or temporary
    /// `String` allocation) and intern the resulting GraphQL type string.
    #[inline]
    pub(crate) fn intern_type_ref(&mut self, ty: &TypeRef) -> StrId {
        if let TypeRef::Named(name) = ty {
            return self.intern(name);
        }
        let start = self.buf.len();
        write_type_ref(&mut self.buf, ty);
        let written_len = self.buf.len() - start;
        let hash = fnv1a_hash(&self.buf.as_bytes()[start..]);
        let buckets = self.buckets.as_slice();
        let mask = buckets.len() - 1;
        let mut slot = hash & mask;
        loop {
            let entry = buckets[slot];
            if entry.is_empty() {
                break;
            }
            let span = self.spans.get(entry);
            if span.len as usize == written_len {
                let e_start = span.offset as usize;
                let e_end = e_start + span.len as usize;
                if bytes_eq(
                    &self.buf.as_bytes()[e_start..e_end],
                    &self.buf.as_bytes()[start..],
                ) {
                    self.buf.truncate(start);
                    return entry;
                }
            }
            slot = (slot + 1) & mask;
        }
        let offset = u32::try_from(start).expect("ftv1 string table overflow");
        let len = u32::try_from(written_len).expect("ftv1 string length overflow");
        let id = self.spans.push(StrSpan { offset, len });
        self.insert_new(slot, id);
        id
    }

    fn insert_new(&mut self, slot: usize, id: StrId) {
        let cap = {
            let buckets = self.buckets.as_mut_slice();
            buckets[slot] = id;
            buckets.len()
        };
        self.count += 1;
        if self.count * 2 >= cap {
            self.grow_buckets();
        }
    }

    #[cold]
    fn grow_buckets(&mut self) {
        let old_len = self.buckets.as_slice().len();
        let new_cap = old_len * 2;
        let mask = new_cap - 1;
        let mut new_buckets = vec![StrId::EMPTY; new_cap];
        for &entry in self.buckets.as_slice() {
            if entry.is_empty() {
                continue;
            }
            let span = self.spans.get(entry);
            let start = span.offset as usize;
            let end = start + span.len as usize;
            let hash = fnv1a_hash(&self.buf.as_bytes()[start..end]);
            let mut slot = hash & mask;
            while !new_buckets[slot].is_empty() {
                slot = (slot + 1) & mask;
            }
            new_buckets[slot] = entry;
        }
        self.buckets = BucketStorage::Heap(new_buckets);
    }
}

#[inline]
#[allow(clippy::cast_possible_truncation)]
fn fnv1a_hash(bytes: &[u8]) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h as usize
}

fn write_type_ref(buf: &mut String, ty: &TypeRef) {
    match ty {
        TypeRef::Named(name) => buf.push_str(name),
        TypeRef::List(inner) => {
            buf.push('[');
            write_type_ref(buf, inner);
            buf.push(']');
        }
        TypeRef::NonNull(inner) => {
            write_type_ref(buf, inner);
            buf.push('!');
        }
    }
}

/// `google.protobuf.Timestamp`.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Timestamp {
    pub(crate) seconds: i64,
    pub(crate) nanos: i32,
}

impl Timestamp {
    pub(crate) fn from_system_time(time: SystemTime) -> Self {
        match time.duration_since(UNIX_EPOCH) {
            Ok(dur) => Self {
                seconds: i64::try_from(dur.as_secs()).unwrap_or(i64::MAX),
                nanos: i32::try_from(dur.subsec_nanos()).unwrap_or(0),
            },
            Err(err) => {
                // `google.protobuf.Timestamp` represents negative instants with
                // negative `seconds` and non-negative `nanos` counting forward.
                let dur = err.duration();
                let secs = i64::try_from(dur.as_secs()).unwrap_or(i64::MAX);
                let sub = i32::try_from(dur.subsec_nanos()).unwrap_or(0);
                if sub == 0 {
                    Self {
                        seconds: -secs,
                        nanos: 0,
                    }
                } else {
                    Self {
                        seconds: -secs - 1,
                        nanos: 1_000_000_000 - sub,
                    }
                }
            }
        }
    }

    fn encoded_len(self) -> usize {
        let mut len = 0;
        if self.seconds != 0 {
            len += 1 + varint_len_u64(self.seconds.cast_unsigned());
        }
        if self.nanos != 0 {
            len += 1 + varint_len_u64(i64::from(self.nanos).cast_unsigned());
        }
        len
    }

    fn encode(self, w: &mut ProtoWriter<'_>) {
        if self.seconds != 0 {
            w.write_tagged_varint_u64(TAG_TS_SECONDS, self.seconds.cast_unsigned());
        }
        if self.nanos != 0 {
            w.write_tagged_varint_u64(TAG_TS_NANOS, i64::from(self.nanos).cast_unsigned());
        }
    }
}

/// `Trace.Location`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TraceLocation {
    pub(crate) line: u32,
    pub(crate) column: u32,
}

impl TraceLocation {
    fn encoded_len(self) -> usize {
        let mut len = 0;
        if self.line != 0 {
            len += 1 + varint_len_u32(self.line);
        }
        if self.column != 0 {
            len += 1 + varint_len_u32(self.column);
        }
        len
    }

    fn encode(self, w: &mut ProtoWriter<'_>) {
        if self.line != 0 {
            w.write_tagged_varint_u32(TAG_LOC_LINE, self.line);
        }
        if self.column != 0 {
            w.write_tagged_varint_u32(TAG_LOC_COLUMN, self.column);
        }
    }
}

/// `Trace.Error`.
#[derive(Debug, Clone)]
pub(crate) struct TraceError {
    pub(crate) message: String,
    pub(crate) locations: Vec<TraceLocation>,
    pub(crate) time_ns: u64,
    pub(crate) json: String,
}

/// Error entry stored in a flat arena on `TraceTree`, chained per node via
/// `next_error`.
#[derive(Debug)]
pub(crate) struct TraceErrorEntry {
    pub(crate) error: TraceError,
    pub(crate) next_error: u32,
}

impl TraceError {
    fn encoded_len(&self) -> usize {
        let mut len = 0;
        if !self.message.is_empty() {
            len += len_delimited_size(self.message.len());
        }
        for loc in &self.locations {
            len += len_delimited_size(loc.encoded_len());
        }
        if self.time_ns != 0 {
            len += 1 + varint_len_u64(self.time_ns);
        }
        if !self.json.is_empty() {
            len += len_delimited_size(self.json.len());
        }
        len
    }

    fn encode(&self, w: &mut ProtoWriter<'_>) {
        if !self.message.is_empty() {
            w.write_string(TAG_ERROR_MESSAGE, &self.message);
        }
        for loc in &self.locations {
            w.write_len_prefix(TAG_ERROR_LOCATION, loc.encoded_len());
            loc.encode(w);
        }
        if self.time_ns != 0 {
            w.write_tagged_varint_u64(TAG_ERROR_TIME_NS, self.time_ns);
        }
        if !self.json.is_empty() {
            w.write_string(TAG_ERROR_JSON, &self.json);
        }
    }
}

/// Identity of a `Trace.Node` (`oneof id` in `reports.proto`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum NodeId {
    /// The root node has neither `response_name` nor `index` set.
    Root,
    /// Field response name (alias if aliased, else field name) interned in [`StringTable`].
    ResponseName(StrId),
    /// 0-based list element index. Because `index` is inside a proto3 `oneof`,
    /// `Index(0)` MUST still be encoded on the wire.
    Index(u32),
}

/// Explicit field-span lifecycle of a [`TraceNode`] (packed into bits 28..=29
/// of `child_count_and_flags` so `TraceNode` stays one 64-byte cache line).
///
/// - [`SpanState::Bare`]: root, list-index node, lazily-created skipped parent
///   container, or error-only node (`start_time == 0`, `end_time == 0`).
/// - [`SpanState::Started`]: `TraceTree::start_field` populated schema metadata
///   and `start_time`; awaiting its matching `end_field`.
/// - [`SpanState::Ended`]: `TraceTree::end_field` completed the span. Final for
///   timing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub(crate) enum SpanState {
    Bare = 0,
    Started = 1,
    Ended = 2,
}

const SPAN_STATE_SHIFT: u32 = 28;
const SPAN_STATE_MASK: u32 = 0b11 << SPAN_STATE_SHIFT;
const FLAG_SEQUENTIAL_INDICES: u32 = 1 << 30;
const FLAG_INDEXED: u32 = 1 << 31;
const CHILD_COUNT_MASK: u32 = (1 << 28) - 1;

/// Maximum direct children per [`TraceNode`] (28-bit counter).
pub(crate) const MAX_NODE_CHILDREN: u32 = CHILD_COUNT_MASK;

/// One node stored in a flat arena for `Trace.Node` (exactly 64 bytes — one
/// cache line).
///
/// Owns no heap allocations of its own: strings live in [`StringTable`],
/// children form an intrusive singly-linked list (`first_child` / `last_child`
/// / `next_sibling`), and errors live in a separate flat arena.
#[derive(Debug)]
pub(crate) struct TraceNode {
    pub(crate) start_time: u64,
    pub(crate) end_time: u64,
    pub(crate) id: NodeId,
    pub(crate) original_field_name: StrId,
    pub(crate) return_type: StrId,
    pub(crate) parent_type: StrId,
    pub(crate) parent: u32,
    pub(crate) first_child: u32,
    pub(crate) last_child: u32,
    pub(crate) next_sibling: u32,
    /// Lower 28 bits: child count; bits 28..=29: [`SpanState`];
    /// bit 30: `sequential_indices`; bit 31: `indexed`.
    child_count_and_flags: u32,
    pub(crate) first_error: u32,
    encoded_len: u32,
}

const _: () = assert!(std::mem::size_of::<TraceNode>() == 64);

impl TraceNode {
    #[inline]
    pub(crate) const fn new(id: NodeId, parent: u32) -> Self {
        Self {
            start_time: 0,
            end_time: 0,
            id,
            original_field_name: StrId::EMPTY,
            return_type: StrId::EMPTY,
            parent_type: StrId::EMPTY,
            parent,
            first_child: NONE,
            last_child: NONE,
            next_sibling: NONE,
            child_count_and_flags: FLAG_SEQUENTIAL_INDICES,
            first_error: NONE,
            encoded_len: 0,
        }
    }

    #[inline]
    pub(crate) const fn child_count(&self) -> u32 {
        self.child_count_and_flags & CHILD_COUNT_MASK
    }

    #[inline]
    pub(crate) const fn sequential_indices(&self) -> bool {
        (self.child_count_and_flags & FLAG_SEQUENTIAL_INDICES) != 0
    }

    #[inline]
    pub(crate) const fn clear_sequential_indices(&mut self) {
        self.child_count_and_flags &= !FLAG_SEQUENTIAL_INDICES;
    }

    #[inline]
    pub(crate) const fn is_indexed(&self) -> bool {
        (self.child_count_and_flags & FLAG_INDEXED) != 0
    }

    #[inline]
    pub(crate) const fn mark_indexed(&mut self) {
        self.child_count_and_flags |= FLAG_INDEXED;
    }

    #[inline]
    pub(crate) const fn span_state(&self) -> SpanState {
        match (self.child_count_and_flags & SPAN_STATE_MASK) >> SPAN_STATE_SHIFT {
            1 => SpanState::Started,
            2 => SpanState::Ended,
            _ => SpanState::Bare,
        }
    }

    #[inline]
    pub(crate) const fn set_span_state(&mut self, state: SpanState) {
        self.child_count_and_flags =
            (self.child_count_and_flags & !SPAN_STATE_MASK) | ((state as u32) << SPAN_STATE_SHIFT);
    }

    #[inline]
    pub(crate) fn inc_child_count(&mut self) {
        let count = self.child_count();
        assert!(count < CHILD_COUNT_MASK, "ftv1 node child count overflow");
        self.child_count_and_flags = (self.child_count_and_flags & !CHILD_COUNT_MASK) | (count + 1);
    }

    #[inline]
    fn own_fields_len(&self, spans: &[StrSpan], errors: &[TraceErrorEntry]) -> usize {
        let mut len = 0;
        match self.id {
            NodeId::Root => {}
            // Proto3 `oneof`: always emit when set, even for empty string or 0!
            NodeId::ResponseName(id) => {
                len += len_delimited_size(spans[id.0 as usize].len as usize);
            }
            NodeId::Index(idx) => {
                len += 1 + varint_len_u32(idx);
                if self.first_error == NONE {
                    debug_assert!(
                        self.return_type.is_empty()
                            && self.start_time == 0
                            && self.end_time == 0
                            && self.parent_type.is_empty()
                            && self.original_field_name.is_empty()
                    );
                    return len;
                }
            }
        }
        if !self.return_type.is_empty() {
            len += len_delimited_size(spans[self.return_type.0 as usize].len as usize);
        }
        if self.start_time != 0 {
            len += 1 + varint_len_u64(self.start_time);
        }
        if self.end_time != 0 {
            len += 1 + varint_len_u64(self.end_time);
        }
        let mut err_idx = self.first_error;
        while err_idx != NONE {
            let entry = &errors[err_idx as usize];
            len += len_delimited_size(entry.error.encoded_len());
            err_idx = entry.next_error;
        }
        if !self.parent_type.is_empty() {
            len += len_delimited_size(spans[self.parent_type.0 as usize].len as usize);
        }
        if !self.original_field_name.is_empty() {
            len += len_delimited_size(spans[self.original_field_name.0 as usize].len as usize);
        }
        len
    }

    #[inline]
    fn encode_own_fields(
        &self,
        w: &mut ProtoWriter<'_>,
        spans: &[StrSpan],
        text: &[u8],
        errors: &[TraceErrorEntry],
    ) {
        let slice_of = |id: StrId| -> &[u8] {
            let span = spans[id.0 as usize];
            let start = span.offset as usize;
            &text[start..start + span.len as usize]
        };
        match self.id {
            NodeId::Root => {}
            NodeId::ResponseName(id) => {
                w.write_bytes(TAG_NODE_RESPONSE_NAME, slice_of(id));
            }
            NodeId::Index(idx) => {
                w.write_tagged_varint_u32(TAG_NODE_INDEX, idx);
                if self.first_error == NONE {
                    debug_assert!(
                        self.return_type.is_empty()
                            && self.start_time == 0
                            && self.end_time == 0
                            && self.parent_type.is_empty()
                            && self.original_field_name.is_empty()
                    );
                    return;
                }
            }
        }
        if !self.return_type.is_empty() {
            w.write_bytes(TAG_NODE_TYPE, slice_of(self.return_type));
        }
        if self.start_time != 0 {
            w.write_tagged_varint_u64(TAG_NODE_START_TIME, self.start_time);
        }
        if self.end_time != 0 {
            w.write_tagged_varint_u64(TAG_NODE_END_TIME, self.end_time);
        }
        let mut err_idx = self.first_error;
        while err_idx != NONE {
            let entry = &errors[err_idx as usize];
            w.write_len_prefix(TAG_NODE_ERROR, entry.error.encoded_len());
            entry.error.encode(w);
            err_idx = entry.next_error;
        }
        if !self.parent_type.is_empty() {
            w.write_bytes(TAG_NODE_PARENT_TYPE, slice_of(self.parent_type));
        }
        if !self.original_field_name.is_empty() {
            w.write_bytes(
                TAG_NODE_ORIGINAL_FIELD_NAME,
                slice_of(self.original_field_name),
            );
        }
    }
}

/// Encode a complete inline `Trace` protobuf message into the tail of a
/// buffer sized for base64 encoding (`buf[buf.len() - proto_len..]`),
/// returning `(buf, proto_len)`.
///
/// Both size calculation and emission are iterative so arbitrarily deep trees
/// cannot overflow the call stack. Because every child node is allocated after
/// its parent (`child_idx > parent_idx`), Pass 1 computes every node's encoded
/// length in a single reverse linear scan accumulating into each node's parent
/// with zero child-list pointer chasing or scratch allocations.
pub(crate) fn encode_trace(
    start_time: Timestamp,
    end_time: Timestamp,
    duration_ns: u64,
    nodes: &mut [TraceNode],
    strings: &StringTable,
    errors: &[TraceErrorEntry],
) -> (Vec<u8>, usize) {
    debug_assert!(!nodes.is_empty(), "trace arena always has root node 0");
    debug_assert!(
        nodes.iter().all(|n| n.encoded_len == 0),
        "encode_trace expects fresh nodes with encoded_len == 0"
    );

    let spans = strings.spans_slice();
    let text = strings.text().as_bytes();

    // Pass 1: bottom-up encoded byte length in reverse arena order (every child
    // has a strictly greater index than its parent, so by the time we reach a
    // node, `nodes[idx].encoded_len` holds the sum of all its children).
    for idx in (1..nodes.len()).rev() {
        let node = &nodes[idx];
        let len = node.encoded_len as usize + node.own_fields_len(spans, errors);
        let parent = node.parent as usize;
        debug_assert!(parent < idx, "parent arena index must precede child");
        let len_u32 = u32::try_from(len).expect("ftv1 trace exceeds 4 GiB");
        nodes[idx].encoded_len = len_u32;
        let contrib = u32::try_from(len_delimited_size(len)).expect("ftv1 trace exceeds 4 GiB");
        nodes[parent].encoded_len = nodes[parent]
            .encoded_len
            .checked_add(contrib)
            .expect("ftv1 trace exceeds 4 GiB");
    }
    let root_len = nodes[0].encoded_len as usize + nodes[0].own_fields_len(spans, errors);
    let _ = u32::try_from(root_len).expect("ftv1 trace exceeds 4 GiB");
    nodes[0].encoded_len = 0;

    let start_len = start_time.encoded_len();
    let end_len = end_time.encoded_len();

    let mut total_len =
        len_delimited_size(end_len) + len_delimited_size(start_len) + len_delimited_size(root_len);
    if duration_ns != 0 {
        total_len += 1 + varint_len_u64(duration_ns);
    }

    // Pass 2: single-allocation pre-order emission into the tail of a buffer
    // sized for the final base64 string so `base64::encode_in_place` encodes
    // forward in one contiguous pass with no second buffer.
    let out_len = super::base64::encoded_len(total_len);
    let mut buf = vec![0u8; out_len];
    {
        let mut w = ProtoWriter::new(&mut buf[out_len - total_len..]);
        w.write_len_prefix(TAG_TRACE_END_TIME, end_len);
        end_time.encode(&mut w);
        w.write_len_prefix(TAG_TRACE_START_TIME, start_len);
        start_time.encode(&mut w);
        if duration_ns != 0 {
            w.write_tagged_varint_u64(TAG_TRACE_DURATION_NS, duration_ns);
        }
        w.write_len_prefix(TAG_TRACE_ROOT, root_len);

        nodes[0].encode_own_fields(&mut w, spans, text, errors);
        let mut inline_stack = [0u32; 64];
        let mut inline_len = 0usize;
        let mut overflow_stack: Vec<u32> = Vec::new();

        let mut next = nodes[0].first_child;
        while next != NONE {
            let node = &mut nodes[next as usize];
            let sibling = node.next_sibling;
            let first_child = node.first_child;
            let child_len = std::mem::take(&mut node.encoded_len) as usize;

            w.write_len_prefix(TAG_NODE_CHILD, child_len);
            node.encode_own_fields(&mut w, spans, text, errors);

            if first_child != NONE {
                if sibling != NONE {
                    if inline_len < inline_stack.len() {
                        inline_stack[inline_len] = sibling;
                        inline_len += 1;
                    } else {
                        overflow_stack.push(sibling);
                    }
                }
                next = first_child;
            } else if sibling != NONE {
                next = sibling;
            } else if let Some(popped) = overflow_stack.pop() {
                next = popped;
            } else if inline_len > 0 {
                inline_len -= 1;
                next = inline_stack[inline_len];
            } else {
                next = NONE;
            }
        }
        debug_assert_eq!(w.rest, [0u8; 0]);
        debug_assert!(
            nodes.iter().all(|n| n.encoded_len == 0),
            "Pass 2 must reset every node's encoded_len back to 0"
        );
    }

    (buf, total_len)
}

struct ProtoWriter<'a> {
    rest: &'a mut [u8],
}

impl<'a> ProtoWriter<'a> {
    #[inline]
    fn new(buf: &'a mut [u8]) -> Self {
        Self { rest: buf }
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    fn write_tagged_varint_u32(&mut self, field_tag: u8, v: u32) {
        if v < (1 << 7) {
            let (head, tail) = std::mem::take(&mut self.rest).split_at_mut(2);
            head[0] = field_tag;
            head[1] = v as u8;
            self.rest = tail;
        } else if v < (1 << 14) {
            let (head, tail) = std::mem::take(&mut self.rest).split_at_mut(3);
            head[0] = field_tag;
            head[1] = (v as u8) | 0x80;
            head[2] = (v >> 7) as u8;
            self.rest = tail;
        } else {
            self.write_tagged_varint_u64_slow(field_tag, u64::from(v));
        }
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    fn write_tagged_varint_u64(&mut self, field_tag: u8, v: u64) {
        if v < (1 << 7) {
            let (head, tail) = std::mem::take(&mut self.rest).split_at_mut(2);
            head[0] = field_tag;
            head[1] = v as u8;
            self.rest = tail;
        } else if v < (1 << 14) {
            let (head, tail) = std::mem::take(&mut self.rest).split_at_mut(3);
            head[0] = field_tag;
            head[1] = (v as u8) | 0x80;
            head[2] = (v >> 7) as u8;
            self.rest = tail;
        } else if v < (1 << 21) {
            let (head, tail) = std::mem::take(&mut self.rest).split_at_mut(4);
            head[0] = field_tag;
            head[1] = (v as u8) | 0x80;
            head[2] = ((v >> 7) as u8) | 0x80;
            head[3] = (v >> 14) as u8;
            self.rest = tail;
        } else if v < (1 << 28) {
            let (head, tail) = std::mem::take(&mut self.rest).split_at_mut(5);
            head[0] = field_tag;
            head[1] = (v as u8) | 0x80;
            head[2] = ((v >> 7) as u8) | 0x80;
            head[3] = ((v >> 14) as u8) | 0x80;
            head[4] = (v >> 21) as u8;
            self.rest = tail;
        } else {
            self.write_tagged_varint_u64_slow(field_tag, v);
        }
    }

    #[cold]
    #[inline(never)]
    #[allow(clippy::cast_possible_truncation)]
    fn write_tagged_varint_u64_slow(&mut self, field_tag: u8, mut v: u64) {
        let mut tmp = [0u8; 11];
        tmp[0] = field_tag;
        let mut n = 1usize;
        while v >= 0x80 {
            tmp[n] = ((v & 0x7F) as u8) | 0x80;
            n += 1;
            v >>= 7;
        }
        tmp[n] = v as u8;
        n += 1;
        let (head, tail) = std::mem::take(&mut self.rest).split_at_mut(n);
        head.copy_from_slice(&tmp[..n]);
        self.rest = tail;
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    fn write_len_prefix(&mut self, field_tag: u8, len: usize) {
        if len < 0x80 {
            let (head, tail) = std::mem::take(&mut self.rest).split_at_mut(2);
            head[0] = field_tag;
            head[1] = len as u8;
            self.rest = tail;
        } else {
            self.write_tagged_varint_u64(field_tag, len as u64);
        }
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    fn write_bytes(&mut self, field_tag: u8, bytes: &[u8]) {
        let len = bytes.len();
        if len < 0x80 {
            let (head, tail) = std::mem::take(&mut self.rest).split_at_mut(2 + len);
            head[0] = field_tag;
            head[1] = len as u8;
            copy_short_bytes(&mut head[2..], bytes);
            self.rest = tail;
            return;
        }
        self.write_bytes_long(field_tag, bytes);
    }

    #[cold]
    #[inline(never)]
    fn write_bytes_long(&mut self, field_tag: u8, bytes: &[u8]) {
        self.write_len_prefix(field_tag, bytes.len());
        let (head, tail) = std::mem::take(&mut self.rest).split_at_mut(bytes.len());
        head.copy_from_slice(bytes);
        self.rest = tail;
    }

    #[inline]
    fn write_string(&mut self, field_tag: u8, s: &str) {
        self.write_bytes(field_tag, s.as_bytes());
    }
}

#[allow(clippy::inline_always)]
#[inline(always)]
fn copy_short_bytes(dst: &mut [u8], src: &[u8]) {
    let len = src.len();
    debug_assert_eq!(dst.len(), len);
    if len >= 8 {
        if len <= 16
            && let (Some(&lo), Some(&hi)) = (src.first_chunk::<8>(), src.last_chunk::<8>())
        {
            if let Some(d_lo) = dst.first_chunk_mut::<8>() {
                *d_lo = lo;
            }
            if let Some(d_hi) = dst.last_chunk_mut::<8>() {
                *d_hi = hi;
            }
            return;
        }
        dst.copy_from_slice(src);
        return;
    }
    if len >= 4
        && let (Some(&lo), Some(&hi)) = (src.first_chunk::<4>(), src.last_chunk::<4>())
    {
        if let Some(d_lo) = dst.first_chunk_mut::<4>() {
            *d_lo = lo;
        }
        if let Some(d_hi) = dst.last_chunk_mut::<4>() {
            *d_hi = hi;
        }
        return;
    }
    if len >= 2
        && let (Some(&lo), Some(&hi)) = (src.first_chunk::<2>(), src.last_chunk::<2>())
    {
        if let Some(d_lo) = dst.first_chunk_mut::<2>() {
            *d_lo = lo;
        }
        if let Some(d_hi) = dst.last_chunk_mut::<2>() {
            *d_hi = hi;
        }
        return;
    }
    if len == 1 {
        dst[0] = src[0];
    }
}

#[inline]
const fn varint_len_u32(v: u32) -> usize {
    let max_bit = (v | 1).ilog2() as usize;
    (max_bit * 9 + 73) >> 6
}

#[inline]
const fn varint_len_u64(v: u64) -> usize {
    let max_bit = (v | 1).ilog2() as usize;
    (max_bit * 9 + 73) >> 6
}

#[inline]
const fn len_delimited_size(payload_len: usize) -> usize {
    1 + varint_len_u64(payload_len as u64) + payload_len
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference_varint_len_u64(mut v: u64) -> usize {
        let mut n = 1;
        while v >= 0x80 {
            v >>= 7;
            n += 1;
        }
        n
    }

    #[test]
    fn varint_len_matches_reference_at_every_bit_boundary() {
        assert_eq!(varint_len_u32(0), 1);
        assert_eq!(varint_len_u64(0), 1);
        for shift in 0..32 {
            let v = 1u32 << shift;
            for x in [v.saturating_sub(1), v, v.saturating_add(1)] {
                assert_eq!(
                    varint_len_u32(x),
                    reference_varint_len_u64(u64::from(x)),
                    "u32 mismatch at {x}"
                );
            }
        }
        assert_eq!(varint_len_u32(u32::MAX), 5);
        for shift in 0..64 {
            let v = 1u64 << shift;
            for x in [v.saturating_sub(1), v, v.saturating_add(1)] {
                assert_eq!(
                    varint_len_u64(x),
                    reference_varint_len_u64(x),
                    "u64 mismatch at {x}"
                );
            }
        }
        assert_eq!(varint_len_u64(u64::MAX), 10);
    }

    #[test]
    fn bytes_eq_matches_slice_eq_across_lengths() {
        for len in 0u8..=24 {
            let a: Vec<u8> = (0..len).map(|i| b'a' + (i % 26)).collect();
            let mut b = a.clone();
            assert!(bytes_eq(&a, &b));
            for pos in 0..usize::from(len) {
                b[pos] ^= 1;
                assert!(!bytes_eq(&a, &b), "missed diff at len={len}, pos={pos}");
                b[pos] ^= 1;
            }
        }
    }

    #[test]
    fn string_table_spills_from_inline_to_heap() {
        let mut table = StringTable::new();
        let mut ids = Vec::new();
        for i in 0..80 {
            let s = format!("field_{i}");
            let id = table.intern(&s);
            assert_eq!(table.get(id), s);
            ids.push((id, s));
        }
        for (id, s) in &ids {
            assert_eq!(table.intern(s), *id);
            assert_eq!(table.get(*id), s);
        }
    }

    #[test]
    fn encode_trace_is_reentrant_on_same_nodes() {
        let mut strings = StringTable::new();
        let a_id = strings.intern("a");
        let b_id = strings.intern("b");
        let ty_id = strings.intern("Int");
        let mut root = TraceNode::new(NodeId::Root, NONE);
        root.first_child = 1;
        root.last_child = 1;
        let mut child1 = TraceNode::new(NodeId::ResponseName(a_id), 0);
        child1.return_type = ty_id;
        child1.start_time = 10;
        child1.end_time = 20;
        child1.first_child = 2;
        child1.last_child = 2;
        let mut child2 = TraceNode::new(NodeId::ResponseName(b_id), 1);
        child2.return_type = ty_id;
        child2.start_time = 12;
        child2.end_time = 18;
        let mut nodes = vec![root, child1, child2];
        let ts = Timestamp {
            seconds: 100,
            nanos: 5,
        };
        let (buf1, len1) = encode_trace(ts, ts, 20, &mut nodes, &strings, &[]);
        let (buf2, len2) = encode_trace(ts, ts, 20, &mut nodes, &strings, &[]);
        assert_eq!(len1, len2);
        assert_eq!(&buf1[buf1.len() - len1..], &buf2[buf2.len() - len2..]);
    }
}
