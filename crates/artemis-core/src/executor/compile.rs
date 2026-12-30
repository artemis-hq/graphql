//! Directive evaluation, GraphQL field collection, and compiled selection sets.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use artemis_parser as ast;

use super::path::{ExecCtx, FieldNodes, TypeResolvers};
use crate::coerce::coerce_argument_values;
use crate::error::GraphQLError;
use crate::map::OrderedMap;
use crate::resolver::FieldResolver;
use crate::types::{
    EnumType, FieldDef, ObjectType, ScalarType, Schema, TypeDef, TypeRef, is_introspection_type,
};
use crate::value::Value;

/// Strategy for consuming an owned `Value::Object` parent map across a compiled
/// selection set.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum OwnedParentMode {
    /// Cannot consume the owned parent map (e.g. non-`__typename` introspection,
    /// duplicate default fields, or unknown fields).
    BorrowedOnly,
    /// Every field is a unique, argument-free, default-resolved field: consume
    /// the parent map in place or by draining.
    AllDefault,
    /// Same as `AllDefault`, plus a single uninstrumented `__typename` field.
    AllDefaultWithTypename,
    /// Mix of custom resolvers and unique, argument-free, default-resolved
    /// fields (plus optionally a single uninstrumented `__typename` field):
    /// start custom resolvers while `parent` is intact, then consume the owned
    /// parent map for default fields.
    HybridCustomAndDefault,
}

/// Pre-classified leaf serialization kind, avoiding per-value string dispatch
/// on built-in scalar names (`"Int"`, `"String"`, `"ID"`, `"Float"`, `"Boolean"`).
#[derive(Clone, Copy)]
pub(super) enum LeafKind<'a> {
    NotLeaf,
    Int,
    Float,
    String,
    Boolean,
    Id,
    CustomScalar(&'a ScalarType),
    Enum(&'a EnumType),
}

impl<'a> LeafKind<'a> {
    #[inline]
    pub(super) fn from_type_def(td: Option<&'a TypeDef>) -> Self {
        match td {
            Some(TypeDef::Scalar(scalar)) => {
                if scalar.coercer.is_some() {
                    Self::CustomScalar(scalar)
                } else {
                    match scalar.name.as_str() {
                        "Int" => Self::Int,
                        "Float" => Self::Float,
                        "String" => Self::String,
                        "Boolean" => Self::Boolean,
                        "ID" => Self::Id,
                        _ => Self::CustomScalar(scalar),
                    }
                }
            }
            Some(TypeDef::Enum(enum_ty)) => Self::Enum(enum_ty),
            _ => Self::NotLeaf,
        }
    }
}

/// Lazily initialized shared response-key slice for homogeneous object lists.
///
/// Zero heap allocations until an object actually builds a fresh response map;
/// zero-copy `SharedSlice` and in-place owned object paths never touch it.
pub(super) enum LazySharedKeys {
    /// Objects of this selection never use a shared-key map (too few or too
    /// many fields, or a field missing from the schema that is omitted).
    Ineligible,
    /// Built by the first object that needs a fresh response map.
    Lazy(OnceLock<Arc<[String]>>),
}

impl LazySharedKeys {
    #[inline]
    pub(super) fn for_fields(collected: &[CollectedField<'_>]) -> Self {
        let n = collected.len();
        let eligible = (2..=crate::map::INDEX_THRESHOLD).contains(&n)
            && collected.iter().all(|cf| cf.field_def.is_some());
        if eligible {
            Self::Lazy(OnceLock::new())
        } else {
            Self::Ineligible
        }
    }

    #[inline]
    pub(super) fn get_or_init(&self, collected: &[CollectedField<'_>]) -> Option<&Arc<[String]>> {
        match self {
            Self::Ineligible => None,
            Self::Lazy(keys) => Some(keys.get_or_init(|| {
                collected
                    .iter()
                    .map(|cf| cf.response_name.to_owned())
                    .collect()
            })),
        }
    }
}

/// Pre-compiled selection set for a concrete [`ObjectType`] child (direct
/// object field or list of objects), built once and shared across list
/// elements and suspended async resolver continuations.
pub(super) struct CompiledSelection<'a> {
    pub(super) fields: Box<[CollectedField<'a>]>,
    pub(super) mode: OwnedParentMode,
    pub(super) all_leaves: bool,
    pub(super) has_custom: bool,
    /// Lazily initialized shared response-key slice for homogeneous lists.
    pub(super) shared_keys: LazySharedKeys,
}

/// Inline-first cache of observed `OrderedMap` key positions across elements
/// of a homogeneous list, turning repeated subset or reordered key lookups
/// into O(1) first-try hits without heap allocation for `<= 16` fields.
pub(super) enum SlotHints {
    Inline([usize; 16]),
    Heap(Vec<usize>),
}

impl SlotHints {
    #[inline]
    pub(super) fn new(len: usize) -> Self {
        if len <= 16 {
            let mut arr = [0usize; 16];
            for (i, slot) in arr.iter_mut().take(len).enumerate() {
                *slot = i;
            }
            Self::Inline(arr)
        } else {
            Self::Heap((0..len).collect())
        }
    }

    #[inline]
    pub(super) fn as_mut_slice(&mut self, len: usize) -> &mut [usize] {
        match self {
            Self::Inline(arr) => &mut arr[..len],
            Self::Heap(v) => v.as_mut_slice(),
        }
    }
}

/// Pre-resolved collected field metadata for a concrete [`ObjectType`].
///
/// Built once per selection set and reused across every element of a list of
/// objects, amortizing field collection, schema field lookup, resolver lookup,
/// and return-type lookup.
pub(super) struct CollectedField<'a> {
    pub(super) response_name: &'a str,
    pub(super) field_name: &'a str,
    pub(super) nodes: FieldNodes<'a>,
    pub(super) field_def: Option<&'a FieldDef>,
    pub(super) resolver: Option<&'a Arc<dyn FieldResolver>>,
    /// Pre-resolved `TypeDef` when `field_def.ty.nullable_type()` is `TypeRef::Named`.
    pub(super) named_return_type: Option<&'a TypeDef>,
    /// Pre-classified leaf kind for `named_return_type`.
    pub(super) leaf_kind: LeafKind<'a>,
    /// Whether `field_def.ty` is non-null.
    pub(super) non_null: bool,
    /// Whether `response_name != field_name` (field has an alias).
    pub(super) is_aliased: bool,
    pub(super) is_introspection: bool,
    /// Pre-compiled child selection set when this field returns a concrete
    /// `Object` (directly or wrapped in one or more `List`s).
    pub(super) child_selection: Option<Arc<CompiledSelection<'a>>>,
    /// Pre-coerced field arguments computed once per compiled list selection
    /// (since AST arguments and `ctx.variables` are invariant across list
    /// elements), avoiding per-item `coerce_argument_values` calls.
    pub(super) pre_coerced_args: Option<Result<OrderedMap<String, Value>, Box<GraphQLError>>>,
}

/// Evaluate `@skip` and `@include` directives on a selection node (Section 6.3.2).
#[inline]
pub(crate) fn should_include_directives(
    schema: &Schema,
    variables: &OrderedMap<String, Value>,
    source: Option<&str>,
    directives: &[ast::Directive],
) -> bool {
    if directives.is_empty() {
        return true;
    }
    should_include_directives_slow(schema, variables, source, directives)
}

pub(super) fn should_include_directives_slow(
    schema: &Schema,
    variables: &OrderedMap<String, Value>,
    source: Option<&str>,
    directives: &[ast::Directive],
) -> bool {
    for dir in directives {
        let name = dir.name.as_str();
        if name == "skip" {
            if let Some(b) = fast_bool_if_arg(&dir.arguments, variables) {
                if b {
                    return false;
                }
                continue;
            }
            if let Some(skip_def) = schema.directive("skip")
                && let Ok(args) = coerce_argument_values(
                    schema,
                    &skip_def.arguments,
                    &dir.arguments,
                    variables,
                    source,
                )
                && args.get("if").and_then(Value::as_bool) == Some(true)
            {
                return false;
            }
        } else if name == "include" {
            if let Some(b) = fast_bool_if_arg(&dir.arguments, variables) {
                if !b {
                    return false;
                }
                continue;
            }
            if let Some(inc_def) = schema.directive("include")
                && let Ok(args) = coerce_argument_values(
                    schema,
                    &inc_def.arguments,
                    &dir.arguments,
                    variables,
                    source,
                )
                && args.get("if").and_then(Value::as_bool) == Some(false)
            {
                return false;
            }
        }
    }
    true
}

#[inline]
pub(super) fn fast_bool_if_arg(
    args: &[ast::Argument],
    variables: &OrderedMap<String, Value>,
) -> Option<bool> {
    if args.len() != 1 || args[0].name.as_str() != "if" {
        return None;
    }
    match &args[0].value.kind {
        ast::ValueKind::Boolean(b) => Some(*b),
        ast::ValueKind::Variable(v) => variables.get(v.as_str()).and_then(Value::as_bool),
        _ => None,
    }
}

/// Determine whether a fragment type condition applies to a concrete `object_type`.
#[inline]
pub(crate) fn does_fragment_type_apply(
    schema: &Schema,
    object_type: &ObjectType,
    fragment_type: &str,
) -> bool {
    if object_type.name == fragment_type {
        return true;
    }
    schema.is_possible_type(fragment_type, &object_type.name)
}

/// GraphQL spec Section 6.3.2 `CollectFields`: collects and groups fields across
/// one or more merged selection sets for a concrete `object_type`.
pub fn collect_fields<'a, S: std::hash::BuildHasher>(
    schema: &Schema,
    fragments: &HashMap<String, &'a ast::FragmentDefinition, S>,
    variables: &OrderedMap<String, Value>,
    object_type: &ObjectType,
    selection_sets: &[&'a ast::SelectionSet],
) -> OrderedMap<&'a str, Vec<&'a ast::Field>> {
    let est = selection_sets.first().map_or(0, |ss| ss.selections.len());
    let mut grouped: OrderedMap<&'a str, Vec<&'a ast::Field>> = OrderedMap::with_capacity(est);
    let mut visited_frags: HashSet<&'a str> = HashSet::new();
    for ss in selection_sets {
        collect_fields_inner(
            schema,
            fragments,
            variables,
            None,
            object_type,
            ss,
            &mut visited_frags,
            &mut grouped,
        );
    }
    grouped
}

#[expect(clippy::too_many_arguments)]
pub(super) fn collect_fields_inner<'a, S: std::hash::BuildHasher>(
    schema: &Schema,
    fragments: &HashMap<String, &'a ast::FragmentDefinition, S>,
    variables: &OrderedMap<String, Value>,
    source: Option<&str>,
    object_type: &ObjectType,
    selection_set: &'a ast::SelectionSet,
    visited_frags: &mut HashSet<&'a str>,
    grouped: &mut OrderedMap<&'a str, Vec<&'a ast::Field>>,
) {
    let mut stack = crate::depth::SliceStack::new();
    let mut cur: &'a [ast::Selection] = &selection_set.selections;
    loop {
        let mut i = 0;
        while i < cur.len() {
            let sel = &cur[i];
            i += 1;
            match sel {
                ast::Selection::Field(field) => {
                    if !should_include_directives(schema, variables, source, &field.directives) {
                        continue;
                    }
                    let response_name = field
                        .alias
                        .as_ref()
                        .map_or_else(|| field.name.as_str(), ast::Name::as_str);
                    if let Some(list) = grouped.get_mut(response_name) {
                        list.push(field);
                    } else {
                        grouped.push_unique(response_name, vec![field]);
                    }
                }
                ast::Selection::InlineFragment(inline) => {
                    if !should_include_directives(schema, variables, source, &inline.directives) {
                        continue;
                    }
                    if let Some(tc) = &inline.type_condition
                        && !does_fragment_type_apply(schema, object_type, tc.as_str())
                    {
                        continue;
                    }
                    if i < cur.len() {
                        stack.push(&cur[i..]);
                    }
                    cur = &inline.selection_set.selections;
                    i = 0;
                }
                ast::Selection::FragmentSpread(spread) => {
                    if !should_include_directives(schema, variables, source, &spread.directives) {
                        continue;
                    }
                    let fname = spread.name.as_str();
                    if !visited_frags.insert(fname) {
                        continue;
                    }
                    if let Some(&frag) = fragments.get(fname)
                        && does_fragment_type_apply(
                            schema,
                            object_type,
                            frag.type_condition.as_str(),
                        )
                    {
                        if i < cur.len() {
                            stack.push(&cur[i..]);
                        }
                        cur = &frag.selection_set.selections;
                        i = 0;
                    }
                }
            }
        }
        match stack.pop() {
            Some(next) => cur = next,
            None => break,
        }
    }
}

// ---------------------------------------------------------------------------
// Compiled field collection (zero per-field Vec, pre-resolved schema/resolvers)
// ---------------------------------------------------------------------------

#[inline]
pub(super) fn build_collected_field<'a>(
    ctx: &ExecCtx<'a>,
    object_type: &'a ObjectType,
    type_resolvers: TypeResolvers<'a>,
    is_intro_obj: bool,
    is_query_root: bool,
    response_name: &'a str,
    field: &'a ast::Field,
) -> CollectedField<'a> {
    let field_name = field.name.as_str();
    let field_def = ctx.schema.get_object_field_def(object_type, field_name);
    let is_introspection = is_intro_obj
        || field_name == "__typename"
        || (is_query_root && (field_name == "__schema" || field_name == "__type"));
    let resolver = if is_introspection {
        None
    } else {
        type_resolvers.get(field_name)
    };
    let named_return_type = field_def.and_then(|fd| match fd.ty.nullable_type() {
        TypeRef::Named(tname) => ctx.schema.type_def(tname),
        _ => None,
    });
    let leaf_kind = LeafKind::from_type_def(named_return_type);
    let non_null = field_def.is_some_and(|fd| fd.ty.is_non_null());
    let is_aliased = response_name != field_name;
    CollectedField {
        response_name,
        field_name,
        nodes: FieldNodes::One(field),
        field_def,
        resolver,
        named_return_type,
        leaf_kind,
        non_null,
        is_aliased,
        is_introspection,
        child_selection: None,
        pre_coerced_args: None,
    }
}

/// Pre-coerce invariant field arguments once for a compiled selection set
/// reused across multiple list elements.
pub(super) fn precoerce_compiled_args<'a>(ctx: &ExecCtx<'a>, collected: &mut [CollectedField<'a>]) {
    for cf in collected.iter_mut() {
        if cf.is_introspection {
            continue;
        }
        let Some(field_def) = cf.field_def else {
            continue;
        };
        if field_def.arguments.is_empty() {
            continue;
        }
        let field_node = cf.nodes.first();
        let coerced = coerce_argument_values(
            ctx.schema,
            &field_def.arguments,
            &field_node.arguments,
            ctx.variables,
            ctx.source,
        )
        .map(OrderedMap::into_shared);
        cf.pre_coerced_args = Some(coerced);
    }
}

/// Classify whether an owned `Value::Object` parent can be consumed directly
/// (`AllDefault`) or after starting detached custom resolvers
/// (`HybridCustomAndDefault`).
pub(super) fn classify_owned_parent_mode(
    collected: &[CollectedField<'_>],
    has_inst: bool,
) -> OwnedParentMode {
    let mut has_custom = false;
    let mut has_typename = false;
    let mut any_aliased = false;
    for (i, cf) in collected.iter().enumerate() {
        if cf.is_aliased {
            any_aliased = true;
        }
        if cf.is_introspection {
            if has_inst || cf.field_name != "__typename" || cf.field_def.is_none() || has_typename {
                return OwnedParentMode::BorrowedOnly;
            }
            has_typename = true;
            continue;
        }
        if cf.field_def.is_none() {
            return OwnedParentMode::BorrowedOnly;
        }
        if cf.resolver.is_some() {
            has_custom = true;
            continue;
        }
        if cf.field_def.is_some_and(|fd| !fd.arguments.is_empty()) {
            return OwnedParentMode::BorrowedOnly;
        }
        // `collect_compiled_fields` guarantees distinct `response_name`s, so
        // duplicate `field_name`s are only possible when at least one field is aliased.
        if any_aliased {
            for prev in &collected[..i] {
                if prev.resolver.is_none() && prev.field_name == cf.field_name {
                    return OwnedParentMode::BorrowedOnly;
                }
            }
        }
    }
    if has_custom {
        OwnedParentMode::HybridCustomAndDefault
    } else if has_typename {
        OwnedParentMode::AllDefaultWithTypename
    } else {
        OwnedParentMode::AllDefault
    }
}

/// Return `true` if every collected field is a leaf scalar/enum.
#[inline]
pub(super) fn is_all_leaves(collected: &[CollectedField<'_>]) -> bool {
    collected
        .iter()
        .all(|cf| !matches!(cf.leaf_kind, LeafKind::NotLeaf))
}

/// Return `true` if any collected field (or precompiled nested object/list
/// child) has a custom resolver, indicating list execution benefits from a
/// shared string-pooled [`ActivePathBuf`].
pub(super) fn has_any_custom_resolver(collected: &[CollectedField<'_>]) -> bool {
    collected.iter().any(|cf| {
        cf.resolver.is_some()
            || cf
                .child_selection
                .as_deref()
                .is_some_and(|child| child.has_custom)
    })
}

/// Unwrap any `NonNull` / `List` wrappers around `ty` and return the inner
/// concrete [`ObjectType`] if the innermost named type is an Object.
#[inline]
pub(super) fn unwrap_object_return_type<'a>(
    schema: &'a Schema,
    mut ty: &'a TypeRef,
) -> Option<&'a ObjectType> {
    loop {
        match ty.nullable_type() {
            TypeRef::Named(name) => return schema.type_def(name).and_then(TypeDef::as_object),
            TypeRef::List(inner) => ty = inner,
            TypeRef::NonNull(_) => unreachable!(),
        }
    }
}

/// Pre-compile nested concrete-object selection sets (both direct object
/// fields and list-of-object fields) inside a list element's collected fields
/// (bounded by `max_depth` to guarantee termination even on unvalidated cyclic
/// fragments).
pub(super) fn precompile_object_children<'a>(
    ctx: &ExecCtx<'a>,
    collected: &mut [CollectedField<'a>],
    max_depth: usize,
) {
    if max_depth == 0 {
        return;
    }
    let has_inst = ctx.has_field_hooks();
    for cf in collected.iter_mut() {
        if cf.is_introspection {
            continue;
        }
        let child_obj = match cf.named_return_type {
            Some(TypeDef::Object(obj)) => Some(obj),
            Some(_) => None,
            None => cf
                .field_def
                .and_then(|fd| unwrap_object_return_type(ctx.schema, &fd.ty)),
        };
        if let Some(child_obj) = child_obj {
            let mut children = with_sub_selection_sets(cf.nodes.as_slice(), |sub_sets| {
                collect_compiled_fields(ctx, child_obj, sub_sets)
            });
            precoerce_compiled_args(ctx, &mut children);
            precompile_object_children(ctx, &mut children, max_depth - 1);
            let mode = classify_owned_parent_mode(&children, has_inst);
            let all_leaves = is_all_leaves(&children);
            let has_custom = has_any_custom_resolver(&children);
            let shared_keys = LazySharedKeys::for_fields(&children);
            cf.child_selection = Some(Arc::new(CompiledSelection {
                fields: children.into_boxed_slice(),
                mode,
                all_leaves,
                has_custom,
                shared_keys,
            }));
        }
    }
}

/// Zero-allocation visited fragment tracker for the common 0–1 fragment spread case.
pub(super) enum VisitedFrags<'a> {
    Empty,
    One(&'a str),
    Many(HashSet<&'a str>),
}

impl<'a> VisitedFrags<'a> {
    #[inline]
    fn insert(&mut self, name: &'a str) -> bool {
        match self {
            Self::Empty => {
                *self = Self::One(name);
                true
            }
            Self::One(first) => {
                if *first == name {
                    false
                } else {
                    let mut set = HashSet::with_capacity(4);
                    set.insert(*first);
                    set.insert(name);
                    *self = Self::Many(set);
                    true
                }
            }
            Self::Many(set) => set.insert(name),
        }
    }
}

pub(super) fn collect_compiled_fields<'a>(
    ctx: &ExecCtx<'a>,
    object_type: &'a ObjectType,
    selection_sets: &[&'a ast::SelectionSet],
) -> Vec<CollectedField<'a>> {
    let est = selection_sets.first().map_or(0, |ss| {
        let mut count = 0usize;
        for sel in &ss.selections {
            match sel {
                ast::Selection::Field(_) => count += 1,
                ast::Selection::InlineFragment(inf) => {
                    count += inf.selection_set.selections.len();
                }
                ast::Selection::FragmentSpread(fs) => {
                    count += ctx
                        .fragments
                        .get(fs.name.as_str())
                        .map_or(1, |f| f.selection_set.selections.len());
                }
            }
        }
        count
    });
    let mut out: Vec<CollectedField<'a>> = Vec::with_capacity(est);
    let mut index: Option<HashMap<&'a str, usize>> = None;
    let mut visited_frags = VisitedFrags::Empty;

    let type_resolvers = ctx.get_type_resolvers(&object_type.name);
    let is_intro_obj = is_introspection_type(&object_type.name);
    let is_query_root = object_type.name == ctx.schema.query_type_name();

    for ss in selection_sets {
        collect_compiled_fields_inner(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            ss,
            &mut visited_frags,
            &mut out,
            &mut index,
        );
    }
    out
}

#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn collect_compiled_fields_inner<'a>(
    ctx: &ExecCtx<'a>,
    object_type: &'a ObjectType,
    type_resolvers: TypeResolvers<'a>,
    is_intro_obj: bool,
    is_query_root: bool,
    selection_set: &'a ast::SelectionSet,
    visited_frags: &mut VisitedFrags<'a>,
    out: &mut Vec<CollectedField<'a>>,
    index: &mut Option<HashMap<&'a str, usize>>,
) {
    const LINEAR_LIMIT: usize = 12;

    let mut stack = crate::depth::SliceStack::new();
    let mut cur: &'a [ast::Selection] = &selection_set.selections;
    loop {
        let mut i = 0;
        while i < cur.len() {
            let sel = &cur[i];
            i += 1;
            match sel {
                ast::Selection::Field(field) => {
                    if !should_include_directives(
                        ctx.schema,
                        ctx.variables,
                        ctx.source,
                        &field.directives,
                    ) {
                        continue;
                    }
                    let response_name = field
                        .alias
                        .as_ref()
                        .map_or_else(|| field.name.as_str(), ast::Name::as_str);

                    let existing_idx = if let Some(map) = index.as_ref() {
                        map.get(response_name).copied()
                    } else {
                        out.iter().position(|c| c.response_name == response_name)
                    };

                    if let Some(idx) = existing_idx {
                        out[idx].nodes.push(field);
                    } else {
                        let pos = out.len();
                        out.push(build_collected_field(
                            ctx,
                            object_type,
                            type_resolvers,
                            is_intro_obj,
                            is_query_root,
                            response_name,
                            field,
                        ));
                        if let Some(map) = index.as_mut() {
                            map.insert(response_name, pos);
                        } else if out.len() > LINEAR_LIMIT {
                            let mut map = HashMap::with_capacity(out.len() * 2);
                            for (i, c) in out.iter().enumerate() {
                                map.insert(c.response_name, i);
                            }
                            *index = Some(map);
                        }
                    }
                }
                ast::Selection::InlineFragment(inline) => {
                    if !should_include_directives(
                        ctx.schema,
                        ctx.variables,
                        ctx.source,
                        &inline.directives,
                    ) {
                        continue;
                    }
                    if let Some(tc) = &inline.type_condition
                        && !does_fragment_type_apply(ctx.schema, object_type, tc.as_str())
                    {
                        continue;
                    }
                    if i < cur.len() {
                        stack.push(&cur[i..]);
                    }
                    cur = &inline.selection_set.selections;
                    i = 0;
                }
                ast::Selection::FragmentSpread(spread) => {
                    if !should_include_directives(
                        ctx.schema,
                        ctx.variables,
                        ctx.source,
                        &spread.directives,
                    ) {
                        continue;
                    }
                    let fname = spread.name.as_str();
                    if !visited_frags.insert(fname) {
                        continue;
                    }
                    if let Some(&frag) = ctx.fragments.get(fname)
                        && does_fragment_type_apply(
                            ctx.schema,
                            object_type,
                            frag.type_condition.as_str(),
                        )
                    {
                        if i < cur.len() {
                            stack.push(&cur[i..]);
                        }
                        cur = &frag.selection_set.selections;
                        i = 0;
                    }
                }
            }
        }
        match stack.pop() {
            Some(next) => cur = next,
            None => break,
        }
    }
}

/// Extract sub-selection sets from a [`FieldNodes`] slice, avoiding `Vec`
/// allocation in the common single-field case.
#[inline]
pub(super) fn with_sub_selection_sets<'a, R>(
    field_nodes: &[&'a ast::Field],
    f: impl FnOnce(&[&'a ast::SelectionSet]) -> R,
) -> R {
    if field_nodes.len() == 1 {
        if let Some(sub) = field_nodes[0].selection_set.as_ref() {
            f(std::slice::from_ref(&sub))
        } else {
            f(&[])
        }
    } else {
        let sub_sets: Vec<&'a ast::SelectionSet> = field_nodes
            .iter()
            .filter_map(|node| node.selection_set.as_ref())
            .collect();
        f(&sub_sets)
    }
}
