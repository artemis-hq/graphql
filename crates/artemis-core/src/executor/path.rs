//! Execution paths, instrumentation field states, value inputs, and [`ExecCtx`].

use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use artemis_parser as ast;

use super::compile::CollectedField;
use crate::error::{ErrorSink, GraphQLError, PathSegment, SourceLocation};
use crate::headers::ResponseHeaderSink;
use crate::incremental::ListStreamResolver;
use crate::instrumentation::{
    ExecutionId, FieldInstrumentationContext, FieldWrapper, Instrumentation, InstrumentationPhases,
    RequestStates,
};
use crate::local_context::LocalContextTree;
use crate::map::OrderedMap;
use crate::resolver::{
    BorrowedPathSeg, BoxFuture, FieldEntry, FieldEntryKind, FieldResolver, OwnedFieldNodes,
    RequestData, ResolvedLookup, ResolverRegistry, SavedPath, resolve_stream_lookup,
};
use crate::timeout::Cancellation;
use crate::types::{FieldDef, ObjectType, Schema};
use crate::value::Value;

/// Zero-allocation instrumentation state container for the common 0–1
/// stateful field-hook cases (and any number of hooks that all return `None`).
pub(crate) enum InstStates {
    /// No field callbacks ran.
    None,
    /// One or more field callbacks ran and all returned `None`.
    AllNone,
    /// One or more field callbacks ran and exactly one (at the stored slot
    /// index) returned `Some(state)`.
    One(u32, Box<dyn Any + Send>),
    /// Two or more field callbacks returned `Some(state)`.
    Many(Box<[Option<Box<dyn Any + Send>>]>),
}

const _: () = assert!(std::mem::size_of::<InstStates>() == 24);

impl InstStates {
    #[inline]
    pub(crate) fn start<'a>(
        instrumentations: &[Arc<dyn Instrumentation>],
        field_cb_mask: u64,
        request_states: &'a RequestStates,
        ctx: &mut FieldInstrumentationContext<'a>,
    ) -> Self {
        let len = instrumentations.len();
        if len == 0 {
            return Self::None;
        }
        if len <= 64 {
            if field_cb_mask == 0 {
                return Self::None;
            }
            if field_cb_mask.is_power_of_two() {
                let idx = field_cb_mask.trailing_zeros() as usize;
                ctx.request_state = request_states.get(idx);
                return match instrumentations[idx].on_field_start(ctx) {
                    #[expect(clippy::cast_possible_truncation)]
                    Some(state) => Self::One(idx as u32, state),
                    None => Self::AllNone,
                };
            }
            let mut bits = field_cb_mask;
            let mut out = Self::AllNone;
            while bits != 0 {
                let i = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                ctx.request_state = request_states.get(i);
                if let Some(state) = instrumentations[i].on_field_start(ctx) {
                    out.push_state(i, len, state);
                }
            }
            return out;
        }

        let mut out = Self::None;
        for (i, inst) in instrumentations.iter().enumerate() {
            if request_states.is_active(i)
                && inst.phases().contains(InstrumentationPhases::FIELD)
                && inst.has_field_callbacks()
            {
                if matches!(out, Self::None) {
                    out = Self::AllNone;
                }
                ctx.request_state = request_states.get(i);
                if let Some(state) = inst.on_field_start(ctx) {
                    out.push_state(i, len, state);
                }
            }
        }
        out
    }

    #[inline]
    pub(crate) fn push_state(&mut self, idx: usize, total: usize, state: Box<dyn Any + Send>) {
        match self {
            Self::AllNone | Self::None => {
                if let Ok(slot) = u32::try_from(idx) {
                    *self = Self::One(slot, state);
                } else {
                    let mut v: Box<[Option<Box<dyn Any + Send>>]> =
                        (0..total).map(|_| None).collect();
                    v[idx] = Some(state);
                    *self = Self::Many(v);
                }
            }
            Self::One(_, _) => {
                let Self::One(prev_idx, prev_state) = std::mem::replace(self, Self::AllNone) else {
                    unreachable!();
                };
                let mut v: Box<[Option<Box<dyn Any + Send>>]> = (0..total).map(|_| None).collect();
                v[prev_idx as usize] = Some(prev_state);
                v[idx] = Some(state);
                *self = Self::Many(v);
            }
            Self::Many(v) => {
                v[idx] = Some(state);
            }
        }
    }

    #[inline]
    pub(crate) fn end<'a>(
        self,
        instrumentations: &[Arc<dyn Instrumentation>],
        field_cb_mask: u64,
        request_states: &'a RequestStates,
        ctx: &mut FieldInstrumentationContext<'a>,
        result: Result<&Value, &GraphQLError>,
    ) {
        if matches!(self, Self::None) {
            return;
        }
        let len = instrumentations.len();
        if len <= 64 {
            if field_cb_mask.is_power_of_two() {
                let idx = field_cb_mask.trailing_zeros() as usize;
                let state = match self {
                    Self::AllNone => None,
                    Self::One(_, s) => Some(s),
                    Self::Many(mut v) => v.get_mut(idx).and_then(Option::take),
                    Self::None => return,
                };
                ctx.request_state = request_states.get(idx);
                instrumentations[idx].on_field_end(ctx, state, result);
                return;
            }
            let mut bits = field_cb_mask;
            match self {
                Self::None => {}
                Self::AllNone => {
                    while bits != 0 {
                        let i = bits.ilog2() as usize;
                        bits &= !(1u64 << i);
                        ctx.request_state = request_states.get(i);
                        instrumentations[i].on_field_end(ctx, None, result);
                    }
                }
                Self::One(slot, state) => {
                    let mut state = Some(state);
                    while bits != 0 {
                        let i = bits.ilog2() as usize;
                        bits &= !(1u64 << i);
                        ctx.request_state = request_states.get(i);
                        let s = if i == slot as usize {
                            state.take()
                        } else {
                            None
                        };
                        instrumentations[i].on_field_end(ctx, s, result);
                    }
                }
                Self::Many(mut states) => {
                    while bits != 0 {
                        let i = bits.ilog2() as usize;
                        bits &= !(1u64 << i);
                        ctx.request_state = request_states.get(i);
                        let s = states.get_mut(i).and_then(Option::take);
                        instrumentations[i].on_field_end(ctx, s, result);
                    }
                }
            }
            return;
        }

        let (mut single, mut many) = match self {
            Self::One(slot, state) => (Some((slot as usize, state)), None),
            Self::Many(v) => (None, Some(v)),
            Self::None | Self::AllNone => (None, None),
        };
        for i in (0..len).rev() {
            if request_states.is_active(i)
                && instrumentations[i]
                    .phases()
                    .contains(InstrumentationPhases::FIELD)
                && instrumentations[i].has_field_callbacks()
            {
                ctx.request_state = request_states.get(i);
                let s = if let Some(ref mut v) = many {
                    v.get_mut(i).and_then(Option::take)
                } else if single.as_ref().is_some_and(|(slot, _)| *slot == i) {
                    single.take().map(|(_, s)| s)
                } else {
                    None
                };
                instrumentations[i].on_field_end(ctx, s, result);
            }
        }
    }

    #[inline]
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn end_range<'a>(
        self,
        instrumentations: &[Arc<dyn Instrumentation>],
        field_cb_mask: u64,
        request_states: &'a RequestStates,
        start_index: usize,
        end_index: usize,
        ctx: &mut FieldInstrumentationContext<'a>,
        result: Result<&Value, &GraphQLError>,
    ) {
        if matches!(self, Self::None) || start_index >= end_index {
            return;
        }
        let len = instrumentations.len();
        if len <= 64 {
            let lo_mask = if start_index >= 64 {
                0
            } else {
                !0u64 << start_index
            };
            let hi_mask = if end_index >= 64 {
                !0u64
            } else {
                (1u64 << end_index) - 1
            };
            let range_mask = field_cb_mask & lo_mask & hi_mask;
            if range_mask != 0 {
                self.end(instrumentations, range_mask, request_states, ctx, result);
            }
            return;
        }

        let (mut single, mut many) = match self {
            Self::One(slot, state) => (Some((slot as usize, state)), None),
            Self::Many(v) => (None, Some(v)),
            Self::None | Self::AllNone => (None, None),
        };
        for i in (start_index..end_index.min(len)).rev() {
            if request_states.is_active(i)
                && instrumentations[i]
                    .phases()
                    .contains(InstrumentationPhases::FIELD)
                && instrumentations[i].has_field_callbacks()
            {
                ctx.request_state = request_states.get(i);
                let s = if let Some(ref mut v) = many {
                    v.get_mut(i).and_then(Option::take)
                } else if single.as_ref().is_some_and(|(slot, _)| *slot == i) {
                    single.take().map(|(_, s)| s)
                } else {
                    None
                };
                instrumentations[i].on_field_end(ctx, s, result);
            }
        }
    }
}

/// Internal sentinel indicating a non-null error bubbled up from a child.
pub(crate) struct NullBubble;

/// Explicit outcome of executing a single response field.
pub(crate) enum FieldOutcome {
    /// Field resolved and completed to a response value.
    Value(Value),
    /// Unknown field selected on an unvalidated query; omit from response map.
    Omit,
    /// Non-null field failed or received null; bubble null up to parent.
    NullBubble,
}

/// Result of an execution step that completes synchronously whenever possible
/// and only boxes an async future when a resolver or child actually suspends.
pub(crate) enum StepResult<'a, T> {
    Ready(T),
    Pending(BoxFuture<'a, T>),
}

/// Borrowed or owned runtime value passed into `CompleteValue`, avoiding
/// intermediate cloning of subtrees and leaf strings on default property reads.
pub(crate) enum ValueInput<'v> {
    Borrowed(&'v Value),
    Owned(Value),
}

impl ValueInput<'_> {
    #[inline]
    pub(super) const fn is_null(&self) -> bool {
        match self {
            Self::Borrowed(v) => v.is_null(),
            Self::Owned(v) => v.is_null(),
        }
    }

    #[inline]
    pub(super) const fn as_ref(&self) -> &Value {
        match self {
            Self::Borrowed(v) => v,
            Self::Owned(v) => v,
        }
    }
}

/// Compact representation of merged AST field nodes (avoids allocating a `Vec`
/// in the 99.9% case where a response name appears once).
pub(super) enum FieldNodes<'a> {
    One(&'a ast::Field),
    Many(Vec<&'a ast::Field>),
}

impl<'a> FieldNodes<'a> {
    #[inline]
    pub(super) fn first(&self) -> &'a ast::Field {
        match self {
            Self::One(f) => f,
            Self::Many(v) => v[0],
        }
    }

    #[inline]
    pub(super) fn as_slice(&self) -> &[&'a ast::Field] {
        match self {
            Self::One(f) => std::slice::from_ref(f),
            Self::Many(v) => v.as_slice(),
        }
    }

    #[inline]
    pub(super) fn push(&mut self, field: &'a ast::Field) {
        match self {
            Self::One(first) => {
                *self = Self::Many(vec![*first, field]);
            }
            Self::Many(v) => v.push(field),
        }
    }

    #[inline]
    pub(super) fn clone_ref(&self) -> Self {
        match self {
            Self::One(f) => Self::One(f),
            Self::Many(v) => Self::Many(v.clone()),
        }
    }

    #[inline]
    pub(super) fn to_owned_nodes(&self) -> OwnedFieldNodes<'a> {
        match self {
            Self::One(f) => OwnedFieldNodes::One(f),
            Self::Many(v) => OwnedFieldNodes::Many(Box::new(v.clone())),
        }
    }

    #[inline]
    pub(super) fn from_owned_nodes(nodes: OwnedFieldNodes<'a>) -> Self {
        match nodes {
            OwnedFieldNodes::One(f) => Self::One(f),
            OwnedFieldNodes::Many(v) => Self::Many(*v),
        }
    }
}

/// Stack-allocated lazy response path chain (zero heap allocations on the
/// synchronous fast path until materialized for an error, custom resolver, or
/// instrumentation callback).
#[derive(Clone, Copy)]
pub(super) enum PathNode<'p, 'a> {
    Root,
    Saved(&'p [BorrowedPathSeg<'a>]),
    Field(&'p PathNode<'p, 'a>, &'a str),
    Index(&'p PathNode<'p, 'a>, usize),
}

impl<'a> PathNode<'_, 'a> {
    #[inline]
    pub(super) fn field_depth(self) -> usize {
        let mut depth = 0usize;
        let mut cur = self;
        loop {
            match cur {
                Self::Root => return depth,
                Self::Saved(slice) => {
                    for seg in slice {
                        if matches!(seg, BorrowedPathSeg::Field(_)) {
                            depth += 1;
                        }
                    }
                    return depth;
                }
                Self::Field(parent, _) => {
                    depth += 1;
                    cur = *parent;
                }
                Self::Index(parent, _) => {
                    cur = *parent;
                }
            }
        }
    }

    pub(super) fn to_saved_cap<const N: usize>(self) -> SavedPath<'a, N> {
        let mut extra = 0usize;
        let mut cur = self;
        let prefix: &[BorrowedPathSeg<'a>] = loop {
            match cur {
                Self::Root => break &[],
                Self::Saved(slice) => break slice,
                Self::Field(parent, _) | Self::Index(parent, _) => {
                    extra += 1;
                    cur = *parent;
                }
            }
        };
        let total = prefix.len() + extra;
        if total <= N {
            let mut segs = [BorrowedPathSeg::Index(0); N];
            segs[..prefix.len()].copy_from_slice(prefix);
            let mut write = total;
            cur = self;
            loop {
                match cur {
                    Self::Root | Self::Saved(_) => break,
                    Self::Field(parent, name) => {
                        write -= 1;
                        segs[write] = BorrowedPathSeg::Field(name);
                        cur = *parent;
                    }
                    Self::Index(parent, idx) => {
                        write -= 1;
                        segs[write] = BorrowedPathSeg::Index(idx);
                        cur = *parent;
                    }
                }
            }
            #[expect(clippy::cast_possible_truncation)]
            return SavedPath::Inline {
                len: total as u8,
                segs,
            };
        }

        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(prefix);
        let start = out.len();
        cur = self;
        loop {
            match cur {
                Self::Root | Self::Saved(_) => break,
                Self::Field(parent, name) => {
                    out.push(BorrowedPathSeg::Field(name));
                    cur = *parent;
                }
                Self::Index(parent, idx) => {
                    out.push(BorrowedPathSeg::Index(idx));
                    cur = *parent;
                }
            }
        }
        out[start..].reverse();
        SavedPath::Heap(out)
    }

    pub(super) fn to_saved(self) -> SavedPath<'a> {
        self.to_saved_cap()
    }

    pub(super) fn to_vec(self) -> Vec<PathSegment> {
        let mut extra = 0usize;
        let mut cur = self;
        let prefix: &[BorrowedPathSeg<'a>] = loop {
            match cur {
                Self::Root => break &[],
                Self::Saved(slice) => break slice,
                Self::Field(parent, _) | Self::Index(parent, _) => {
                    extra += 1;
                    cur = *parent;
                }
            }
        };
        let mut out = Vec::with_capacity(prefix.len() + extra);
        for &seg in prefix {
            match seg {
                BorrowedPathSeg::Field(name) => out.push(PathSegment::Field(name.to_owned())),
                BorrowedPathSeg::Index(idx) => out.push(PathSegment::Index(idx)),
            }
        }
        let start = out.len();
        cur = self;
        loop {
            match cur {
                Self::Root | Self::Saved(_) => break,
                Self::Field(parent, name) => {
                    out.push(PathSegment::Field(name.to_owned()));
                    cur = *parent;
                }
                Self::Index(parent, idx) => {
                    out.push(PathSegment::Index(idx));
                    cur = *parent;
                }
            }
        }
        out[start..].reverse();
        out
    }
}

/// Reusable active path buffer with `String` pooling so traversing sibling
/// fields and list items never re-allocates `PathSegment::Field` strings.
pub(super) struct ActivePathBuf<'a> {
    pub(super) segments: Vec<PathSegment>,
    pub(super) borrowed: Vec<BorrowedPathSeg<'a>>,
    pub(super) spare_strings: Vec<String>,
}

impl<'a> ActivePathBuf<'a> {
    pub(super) fn with_capacity(cap: usize) -> Self {
        Self {
            segments: Vec::with_capacity(cap),
            borrowed: Vec::with_capacity(cap),
            spare_strings: Vec::with_capacity(cap),
        }
    }

    pub(super) fn from_saved(saved: &SavedPath<'a>) -> Self {
        let slice = saved.as_slice();
        let cap = slice.len().max(8);
        let mut buf = Self::with_capacity(cap);
        for &seg in slice {
            match seg {
                BorrowedPathSeg::Field(name) => buf.push_field(name),
                BorrowedPathSeg::Index(idx) => buf.push_index(idx),
            }
        }
        buf
    }

    pub(super) fn from_path_node(node: PathNode<'_, 'a>) -> Self {
        let saved = node.to_saved();
        Self::from_saved(&saved)
    }

    /// Update this buffer in place to match `parent` followed by `field`,
    /// reusing existing `String` allocations when the field-name segments match
    /// (e.g. sibling list items differing only in their index segment).
    pub(super) fn set_from_parent_and_field(
        &mut self,
        parent: &[BorrowedPathSeg<'a>],
        field: &'a str,
    ) {
        let segs = || {
            parent
                .iter()
                .copied()
                .chain(std::iter::once(BorrowedPathSeg::Field(field)))
        };
        if self.borrowed.len() == parent.len() + 1 {
            let mut all_fields_match = true;
            for (cur, want) in self.borrowed.iter().zip(segs()) {
                match (cur, want) {
                    (BorrowedPathSeg::Field(a), BorrowedPathSeg::Field(b)) if *a == b => {}
                    (BorrowedPathSeg::Index(_), BorrowedPathSeg::Index(_)) => {}
                    _ => {
                        all_fields_match = false;
                        break;
                    }
                }
            }
            if all_fields_match {
                for (i, want) in segs().enumerate() {
                    if let BorrowedPathSeg::Index(idx) = want {
                        self.segments[i] = PathSegment::Index(idx);
                        self.borrowed[i] = BorrowedPathSeg::Index(idx);
                    }
                }
                return;
            }
        }
        while let Some(seg) = self.segments.pop() {
            if let PathSegment::Field(mut s) = seg {
                s.clear();
                self.spare_strings.push(s);
            }
        }
        self.borrowed.clear();
        for seg in segs() {
            match seg {
                BorrowedPathSeg::Field(name) => self.push_field(name),
                BorrowedPathSeg::Index(idx) => self.push_index(idx),
            }
        }
    }

    #[inline]
    pub(super) fn as_slice(&self) -> &[PathSegment] {
        &self.segments
    }

    #[inline]
    pub(super) fn as_borrowed_slice(&self) -> &[BorrowedPathSeg<'a>] {
        &self.borrowed
    }

    #[inline(never)]
    pub(super) fn push_field(&mut self, name: &'a str) {
        let mut s = self
            .spare_strings
            .pop()
            .unwrap_or_else(|| String::with_capacity(name.len().max(16)));
        s.clear();
        s.push_str(name);
        self.segments.push(PathSegment::Field(s));
        self.borrowed.push(BorrowedPathSeg::Field(name));
    }

    #[inline(never)]
    pub(super) fn pop_field(&mut self) {
        self.borrowed.pop();
        if let Some(PathSegment::Field(s)) = self.segments.pop() {
            self.spare_strings.push(s);
        }
    }

    #[inline(never)]
    pub(super) fn push_index(&mut self, idx: usize) {
        self.segments.push(PathSegment::Index(idx));
        self.borrowed.push(BorrowedPathSeg::Index(idx));
    }

    #[inline(never)]
    pub(super) fn pop_index(&mut self) {
        self.borrowed.pop();
        self.segments.pop();
    }

    #[inline]
    pub(super) fn to_saved_cap<const N: usize>(&self) -> SavedPath<'a, N> {
        SavedPath::from_borrowed_slice(&self.borrowed)
    }
}

/// Execution path handle: zero-allocation [`PathNode`] when no instrumentation
/// or repeated custom resolver is active, or a single string-pooled
/// [`ActivePathBuf`] when paths are inspected on every field.
pub(super) enum ExecPath<'p, 'b, 'a> {
    Lazy(PathNode<'p, 'a>),
    Active(&'b mut ActivePathBuf<'a>),
}

impl<'a> ExecPath<'_, '_, 'a> {
    #[inline]
    pub(super) fn reborrow(&mut self) -> ExecPath<'_, '_, 'a> {
        match self {
            Self::Lazy(node) => ExecPath::Lazy(*node),
            Self::Active(buf) => ExecPath::Active(buf),
        }
    }

    #[inline]
    pub(super) fn to_vec(&self) -> Vec<PathSegment> {
        match self {
            Self::Lazy(node) => node.to_vec(),
            Self::Active(buf) => buf.segments.clone(),
        }
    }

    #[inline]
    pub(super) fn to_saved_cap<const N: usize>(&self) -> SavedPath<'a, N> {
        match self {
            Self::Lazy(node) => node.to_saved_cap(),
            Self::Active(buf) => buf.to_saved_cap(),
        }
    }

    /// Snapshot all segments *preceding* the trailing field segment (whose
    /// name is already carried on `OwnedResolveContext::field_nodes`).
    #[inline]
    pub(super) fn to_saved_parent_cap<const N: usize>(
        &self,
        expected_field: &str,
    ) -> SavedPath<'a, N> {
        match self {
            Self::Lazy(PathNode::Field(parent, name)) => {
                debug_assert_eq!(*name, expected_field);
                parent.to_saved_cap()
            }
            Self::Lazy(PathNode::Saved(slice)) => {
                debug_assert!(matches!(
                    slice.last(),
                    Some(BorrowedPathSeg::Field(name)) if *name == expected_field
                ));
                SavedPath::from_borrowed_slice(&slice[..slice.len().saturating_sub(1)])
            }
            Self::Lazy(node) => {
                debug_assert!(
                    false,
                    "to_saved_parent_cap expects a field path ending in `{expected_field}`"
                );
                node.to_saved_cap()
            }
            Self::Active(buf) => {
                debug_assert!(matches!(
                    buf.borrowed.last(),
                    Some(BorrowedPathSeg::Field(name)) if *name == expected_field
                ));
                SavedPath::from_borrowed_slice(
                    &buf.borrowed[..buf.borrowed.len().saturating_sub(1)],
                )
            }
        }
    }

    #[inline]
    pub(super) fn to_saved(&self) -> SavedPath<'a> {
        self.to_saved_cap()
    }

    #[inline]
    pub(super) fn as_cow(&self) -> Cow<'_, [PathSegment]> {
        match self {
            Self::Lazy(node) => Cow::Owned(node.to_vec()),
            Self::Active(buf) => Cow::Borrowed(buf.as_slice()),
        }
    }

    #[inline]
    pub(super) fn field_depth(&self) -> usize {
        match self {
            Self::Lazy(node) => node.field_depth(),
            Self::Active(buf) => crate::instrumentation::field_depth_of_path(&buf.segments),
        }
    }

    #[inline]
    pub(super) fn with_field<R>(
        &mut self,
        response_name: &'a str,
        f: impl FnOnce(&mut ExecPath<'_, '_, 'a>) -> R,
    ) -> R {
        match self {
            Self::Lazy(node) => {
                let mut child = ExecPath::Lazy(PathNode::Field(node, response_name));
                f(&mut child)
            }
            Self::Active(buf) => {
                buf.push_field(response_name);
                let res = {
                    let mut child = ExecPath::Active(buf);
                    f(&mut child)
                };
                buf.pop_field();
                res
            }
        }
    }

    #[inline]
    pub(super) fn with_index<R>(
        &mut self,
        idx: usize,
        f: impl FnOnce(&mut ExecPath<'_, '_, 'a>) -> R,
    ) -> R {
        match self {
            Self::Lazy(node) => {
                let mut child = ExecPath::Lazy(PathNode::Index(node, idx));
                f(&mut child)
            }
            Self::Active(buf) => {
                buf.push_index(idx);
                let res = {
                    let mut child = ExecPath::Active(buf);
                    f(&mut child)
                };
                buf.pop_index();
                res
            }
        }
    }
}

/// Per-type field entry map reference.
pub(super) type TypeFieldResolvers<'a> = &'a OrderedMap<String, FieldEntry>;

/// Pair of `(request_override, schema_default)` resolver maps for a single GraphQL type.
#[derive(Clone, Copy)]
pub(crate) struct TypeResolvers<'a> {
    pub(super) request: Option<TypeFieldResolvers<'a>>,
    pub(super) schema: Option<TypeFieldResolvers<'a>>,
}

/// Resolved field / list-stream pair selected by
/// [`TypeResolvers::resolve_for_stream`].
#[derive(Clone, Copy)]
pub(crate) struct StreamFieldResolvers<'a> {
    pub(crate) field: Option<&'a Arc<dyn FieldResolver>>,
    pub(crate) list_stream: Option<&'a Arc<dyn ListStreamResolver>>,
}

impl<'a> TypeResolvers<'a> {
    #[cfg(test)]
    pub(crate) fn from_parts(
        request: Option<TypeFieldResolvers<'a>>,
        schema: Option<TypeFieldResolvers<'a>>,
    ) -> Self {
        Self { request, schema }
    }

    #[inline]
    pub(crate) fn get_entry(self, field_name: &str) -> Option<&'a FieldEntry> {
        self.request
            .and_then(|m| m.get(field_name))
            .or_else(|| self.schema.and_then(|m| m.get(field_name)))
    }

    #[inline]
    pub(crate) fn get(self, field_name: &str) -> Option<&'a Arc<dyn FieldResolver>> {
        self.get_entry(field_name).map(FieldEntry::field_resolver)
    }

    /// Resolve both the field resolver and (when `stream_active` is `true`) the
    /// list-stream resolver for `field_name` through the single
    /// [`resolve_stream_lookup`] precedence table (`spec/ResolverRegistry.tla`).
    #[inline]
    pub(crate) fn resolve_for_stream(
        self,
        field_name: &str,
        stream_active: bool,
    ) -> StreamFieldResolvers<'a> {
        let req_entry = self.request.and_then(|m| m.get(field_name));
        let schema_entry = if req_entry.is_some() {
            None
        } else {
            self.schema.and_then(|m| m.get(field_name))
        };
        let req_kind = req_entry.map_or(FieldEntryKind::Empty, FieldEntry::kind);
        let schema_kind = schema_entry.map_or(FieldEntryKind::Empty, FieldEntry::kind);
        let (field, list_stream) = match resolve_stream_lookup(req_kind, schema_kind, stream_active)
        {
            ResolvedLookup::Default => (None, None),
            ResolvedLookup::RequestField => (req_entry.map(FieldEntry::field_resolver), None),
            ResolvedLookup::RequestListStream => (
                req_entry.map(FieldEntry::field_resolver),
                req_entry.and_then(FieldEntry::list_stream),
            ),
            ResolvedLookup::SchemaField => (schema_entry.map(FieldEntry::field_resolver), None),
            ResolvedLookup::SchemaListStream => (
                schema_entry.map(FieldEntry::field_resolver),
                schema_entry.and_then(FieldEntry::list_stream),
            ),
        };
        StreamFieldResolvers { field, list_stream }
    }
}

/// Shared empty per-request state table for uninstrumented/fast paths.
pub(crate) static EMPTY_REQUEST_STATES: RequestStates = RequestStates::EMPTY;

/// Parsed AST document: owned directly on the uninstrumented fast path (zero
/// extra `Arc` allocation) or shared via `Arc` when instrumentation is active
/// so parse/validation caches can clone the handle in O(1).
pub(crate) enum ParsedDoc {
    Owned(ast::Document),
    Shared(Arc<ast::Document>),
}

impl std::ops::Deref for ParsedDoc {
    type Target = ast::Document;

    #[inline]
    fn deref(&self) -> &ast::Document {
        match self {
            Self::Owned(doc) => doc,
            Self::Shared(doc) => doc,
        }
    }
}

impl ParsedDoc {
    #[inline]
    pub(crate) fn as_arc(&self) -> Option<&Arc<ast::Document>> {
        match self {
            Self::Owned(_) => None,
            Self::Shared(arc) => Some(arc),
        }
    }
}

/// Per-item [`LocalContextTree`] routed from a subscription event to its
/// primary default-resolved root field (`field_depth == 1` and
/// `field_name == self.field_name`).
///
/// Only constructed when `RootEventMode::EventIsValue` is active and the
/// canonicalized event tree carries non-empty per-list-item updates
/// (`spec/SubscriptionEventLocal.tla`).
#[derive(Clone, Copy)]
pub(crate) struct RootFieldLocal<'a> {
    pub(super) field_name: &'a str,
    pub(super) tree: &'a LocalContextTree,
}

impl<'a> RootFieldLocal<'a> {
    #[inline]
    pub(crate) const fn new(field_name: &'a str, tree: &'a LocalContextTree) -> Self {
        Self { field_name, tree }
    }

    /// Resolve the optional root-field [`LocalContextTree`] for a
    /// default-resolved field with schema name `field_name`. Short-circuits on
    /// `None` without computing `field_depth`, and enforces both `depth == 1`
    /// and root-field identity so sibling depth-1 fields never inherit it.
    #[inline]
    pub(crate) fn for_default_field(
        opt: Option<Self>,
        field_name: &str,
        field_depth: impl FnOnce() -> usize,
    ) -> Option<Box<LocalContextTree>> {
        let root = opt?;
        if root.field_name == field_name && field_depth() == 1 {
            Some(Box::new(root.tree.clone()))
        } else {
            None
        }
    }
}

/// Shared immutable execution state for a single operation execution.
pub(crate) struct ExecCtx<'a> {
    pub(crate) schema: &'a Schema,
    pub(crate) source: Option<&'a str>,
    pub(crate) operation: &'a ast::OperationDefinition,
    pub(crate) fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    pub(crate) variables: &'a OrderedMap<String, Value>,
    pub(crate) data: &'a RequestData,
    pub(crate) root_field_local: Option<RootFieldLocal<'a>>,
    pub(crate) extensions: &'a OrderedMap<String, Value>,
    pub(crate) request_resolvers: Option<&'a ResolverRegistry>,
    pub(crate) instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(crate) request_states: &'a RequestStates,
    pub(crate) field_mask: u64,
    pub(crate) field_cb_mask: u64,
    pub(crate) has_field_hooks: bool,
    pub(crate) has_field_callbacks: bool,
    pub(crate) has_field_wrappers: bool,
    pub(crate) execution_id: ExecutionId,
    pub(crate) errors: ErrorSink<'a>,
    pub(crate) response_headers: ResponseHeaderSink,
    pub(crate) cancellation: Option<&'a Cancellation>,
}

impl ExecCtx<'_> {
    #[inline]
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancellation.is_some_and(Cancellation::is_cancelled)
    }
}

/// Return `true` if any active instrumentation implements `on_field_start` /
/// `on_field_end` callbacks (not solely a filtered [`crate::FieldWrapper`]).
#[inline]
pub(crate) fn has_any_field_callbacks(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    field_cb_mask: u64,
) -> bool {
    if instrumentations.len() <= 64 {
        return field_cb_mask != 0;
    }
    instrumentations.iter().enumerate().any(|(i, inst)| {
        states.is_active(i)
            && inst.phases().contains(InstrumentationPhases::FIELD)
            && inst.has_field_callbacks()
    })
}

/// Return `true` if any active instrumentation provides a [`crate::FieldWrapper`].
#[inline]
pub(crate) fn has_any_field_wrapper(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    field_mask: u64,
) -> bool {
    if instrumentations.len() <= 64 {
        let mut bits = field_mask;
        while bits != 0 {
            let i = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            if instrumentations[i].field_wrapper().is_some() {
                return true;
            }
        }
        return false;
    }
    instrumentations.iter().enumerate().any(|(i, inst)| {
        states.is_active(i)
            && inst.phases().contains(InstrumentationPhases::FIELD)
            && inst.field_wrapper().is_some()
    })
}

/// Return `true` if any active [`crate::FieldWrapper`] opts into wrapping at
/// least one field in `collected` at `child_depth` for `parent_value`.
///
/// Each wrapper's [`FieldWrapper::wraps_parent`] is evaluated only when its
/// [`FieldWrapper::wraps_field`] returned `true` for at least one field in
/// `collected`, and at most once per wrapper.
#[inline]
pub(super) fn any_collected_field_wrapped(
    ctx: &ExecCtx<'_>,
    parent_type: &ObjectType,
    collected: &[CollectedField<'_>],
    child_depth: usize,
    parent_value: &Value,
) -> bool {
    if !ctx.has_field_wrappers {
        return false;
    }
    let matches_wrapper = |w: &dyn FieldWrapper| {
        collected.iter().any(|cf| {
            cf.field_def.is_some_and(|fd| {
                w.wraps_field(parent_type, fd, cf.resolver.is_some(), child_depth)
            })
        }) && w.wraps_parent(parent_value)
    };
    if ctx.instrumentations.len() <= 64 {
        let mut bits = ctx.field_mask;
        while bits != 0 {
            let i = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            if ctx.instrumentations[i]
                .field_wrapper()
                .is_some_and(matches_wrapper)
            {
                return true;
            }
        }
        return false;
    }
    ctx.instrumentations.iter().enumerate().any(|(i, inst)| {
        ctx.request_states.is_active(i)
            && inst.phases().contains(InstrumentationPhases::FIELD)
            && inst.field_wrapper().is_some_and(matches_wrapper)
    })
}

/// Return `true` if any active [`crate::FieldWrapper`] opts into wrapping at
/// least one field in `collected` at `child_depth` for at least one non-null
/// element in `items`.
///
/// Schema-level `wraps_field` predicates are evaluated once across `collected`;
/// if no wrapper matches any field, `items` is never scanned. Otherwise
/// [`FieldWrapper::wraps_parent`] is evaluated per non-null item only for the
/// wrappers that matched at least one field, short-circuiting on the first hit.
#[inline]
pub(super) fn any_collected_field_wrapped_for_list(
    ctx: &ExecCtx<'_>,
    parent_type: &ObjectType,
    collected: &[CollectedField<'_>],
    child_depth: usize,
    items: &[Value],
) -> bool {
    if !ctx.has_field_wrappers || items.is_empty() {
        return false;
    }
    let wrapper_matches_any_field = |w: &dyn FieldWrapper| {
        collected.iter().any(|cf| {
            cf.field_def.is_some_and(|fd| {
                w.wraps_field(parent_type, fd, cf.resolver.is_some(), child_depth)
            })
        })
    };
    if ctx.instrumentations.len() <= 64 {
        let mut matching_mask = 0u64;
        let mut bits = ctx.field_mask;
        while bits != 0 {
            let i = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            if ctx.instrumentations[i]
                .field_wrapper()
                .is_some_and(wrapper_matches_any_field)
            {
                matching_mask |= 1u64 << i;
            }
        }
        if matching_mask == 0 {
            return false;
        }
        return items.iter().any(|item| {
            if item.is_null() {
                return false;
            }
            let mut b = matching_mask;
            while b != 0 {
                let i = b.trailing_zeros() as usize;
                b &= b - 1;
                if ctx.instrumentations[i]
                    .field_wrapper()
                    .is_some_and(|w| w.wraps_parent(item))
                {
                    return true;
                }
            }
            false
        });
    }
    let matching_indices: Vec<usize> = ctx
        .instrumentations
        .iter()
        .enumerate()
        .filter_map(|(i, inst)| {
            (ctx.request_states.is_active(i)
                && inst.phases().contains(InstrumentationPhases::FIELD)
                && inst.field_wrapper().is_some_and(wrapper_matches_any_field))
            .then_some(i)
        })
        .collect();
    if matching_indices.is_empty() {
        return false;
    }
    items.iter().any(|item| {
        !item.is_null()
            && matching_indices.iter().any(|&i| {
                ctx.instrumentations[i]
                    .field_wrapper()
                    .is_some_and(|w| w.wraps_parent(item))
            })
    })
}

/// Return `true` if any active instrumentation's [`crate::FieldWrapper`] opts
/// into wrapping this specific field for `parent_value`.
#[expect(clippy::too_many_arguments)]
#[inline]
pub(crate) fn any_wrapper_wraps_field(
    instrumentations: &[Arc<dyn Instrumentation>],
    states: &RequestStates,
    field_mask: u64,
    parent_type: &ObjectType,
    field_def: &FieldDef,
    has_custom_resolver: bool,
    depth: usize,
    parent_value: &Value,
) -> bool {
    if instrumentations.len() <= 64 {
        let mut bits = field_mask;
        while bits != 0 {
            let i = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            if instrumentations[i].field_wrapper().is_some_and(|w| {
                w.wraps_field(parent_type, field_def, has_custom_resolver, depth)
                    && w.wraps_parent(parent_value)
            }) {
                return true;
            }
        }
        return false;
    }
    instrumentations.iter().enumerate().any(|(i, inst)| {
        states.is_active(i)
            && inst.phases().contains(InstrumentationPhases::FIELD)
            && inst.field_wrapper().is_some_and(|w| {
                w.wraps_field(parent_type, field_def, has_custom_resolver, depth)
                    && w.wraps_parent(parent_value)
            })
    })
}

impl<'a> ExecCtx<'a> {
    pub(crate) fn push_error(&self, err: GraphQLError) {
        self.errors.push(err);
    }

    pub(crate) fn location(&self, span: ast::Span) -> Option<SourceLocation> {
        self.source.map(|s| SourceLocation::from_span(s, span))
    }

    #[inline]
    pub(crate) fn get_type_resolvers(&self, type_name: &str) -> TypeResolvers<'a> {
        TypeResolvers {
            request: self
                .request_resolvers
                .and_then(|r| r.get_type_fields(type_name)),
            schema: self.schema.resolvers().get_type_fields(type_name),
        }
    }

    #[inline]
    pub(crate) fn resolve_abstract_type<'v>(
        &self,
        abstract_type: &str,
        value: &'v Value,
    ) -> Option<Cow<'v, str>> {
        self.schema.resolvers().resolve_abstract_type(
            self.request_resolvers,
            abstract_type,
            value,
            self.data,
        )
    }
}
