//! Precompiled synchronous execution plans for GraphQL subscriptions.
//!
//! A subscription fixes its schema, document, operation, fragments, coerced
//! variables, and resolvers once at subscribe time (`CreateSourceEventStream`).
//! When the selection set beneath the root subscription field contains only
//! concrete object types, lists, and leaf scalars/enums resolved from the event
//! payload (no custom field resolvers, no child field arguments, no abstract
//! types, and no active instrumentation), we compile the entire selection tree
//! once into an index-based [`CompiledSubPlan`].
//!
//! Per-event execution then runs synchronously on the stack with zero AST
//! walking, zero schema hash lookups, zero directive evaluation, zero fragment
//! indexing, zero `BoxFuture` allocation, and in-place reuse of owned event
//! `OrderedMap` and `Vec` buffers. Because the plan holds only compact schema
//! indices and precomputed error locations, the subscription can also drop the
//! parsed AST, query text, and variables after subscribing.
//!
//! Eligibility at a glance (anything else falls back to the executor):
//!
//! | Selection feature                         | Compiled? |
//! |-------------------------------------------|-----------|
//! | Leaf scalars/enums, objects, lists        | yes       |
//! | Aliases, merged duplicates, `__typename`  | yes       |
//! | Fragments, `@skip` / `@include`           | yes (resolved at subscribe time) |
//! | `@defer` / `@stream` (validation allows them only when disableable or under a skippable selection) | yes: never active in a subscription, so ignored like any other directive (merged result, as on the executor) |
//! | Custom field resolvers (incl. list-stream resolvers), field arguments | no |
//! | Abstract types, introspection, nested lists | no      |
//! | Active instrumentation                    | no        |

use std::collections::HashMap;

use artemis_parser as ast;

use crate::coerce::{serialize_leaf_value, serialize_leaf_value_owned};
use crate::error::{GraphQLError, PathSegment, SourceLocation};
use crate::executor::{ExecutionResponse, collect_fields};
use crate::map::OrderedMap;
use crate::resolver::{FieldEntry, RequestData, ResolverRegistry};
use crate::subscription::EventScope;
use crate::types::{FieldDef, ObjectType, Schema, TypeDef, TypeRef, is_introspection_type};
use crate::value::{ObjectField, Value};

/// Maximum nesting depth compiled into a [`CompiledSubPlan`] (prevents
/// runaway recursion on unvalidated cyclic fragments).
const MAX_COMPILE_DEPTH: usize = 16;

/// Internal sentinel indicating a non-null error bubbled up to the parent.
struct NullBubble;

/// Stack-allocated response path chain (zero heap allocations unless an error
/// actually occurs).
#[derive(Clone, Copy)]
enum PlanPath<'p, 'a> {
    Root,
    Field(&'p Self, &'a str),
    Index(&'p Self, usize),
}

impl PlanPath<'_, '_> {
    #[cold]
    #[inline(never)]
    fn to_vec(self) -> Vec<PathSegment> {
        let mut depth = 0usize;
        let mut cur = self;
        while !matches!(cur, Self::Root) {
            depth += 1;
            cur = match cur {
                Self::Root => unreachable!(),
                Self::Field(p, _) | Self::Index(p, _) => *p,
            };
        }
        let mut out = Vec::with_capacity(depth);
        cur = self;
        loop {
            match cur {
                Self::Root => break,
                Self::Field(p, name) => {
                    out.push(PathSegment::Field(name.to_owned()));
                    cur = *p;
                }
                Self::Index(p, idx) => {
                    out.push(PathSegment::Index(idx));
                    cur = *p;
                }
            }
        }
        out.reverse();
        out
    }
}

/// Precompiled leaf serialization strategy, carrying the schema `type_idx` for
/// slow-path coercion, enums, custom coercers, and error messages.
#[derive(Clone, Copy)]
enum LeafPlan {
    Int(u32),
    Float(u32),
    String(u32),
    Boolean(u32),
    Id(u32),
    Other(u32),
}

impl LeafPlan {
    fn from_type_def(type_idx: u32, td: &TypeDef) -> Option<Self> {
        match td {
            TypeDef::Scalar(scalar) => {
                if scalar.coercer.is_some() {
                    return Some(Self::Other(type_idx));
                }
                Some(match scalar.name.as_str() {
                    "Int" => Self::Int(type_idx),
                    "Float" => Self::Float(type_idx),
                    "String" => Self::String(type_idx),
                    "Boolean" => Self::Boolean(type_idx),
                    "ID" => Self::Id(type_idx),
                    _ => Self::Other(type_idx),
                })
            }
            TypeDef::Enum(_) => Some(Self::Other(type_idx)),
            _ => None,
        }
    }

    /// Return `true` when `value` is already a valid, serialized runtime value
    /// for this built-in scalar and needs no coercion or movement in place.
    #[inline]
    fn is_valid_in_place(self, value: &Value) -> bool {
        match (self, value) {
            (Self::Int(_), Value::Int(i)) => i32::try_from(*i).is_ok(),
            (Self::String(_) | Self::Id(_), Value::String(_))
            | (Self::Boolean(_), Value::Boolean(_)) => true,
            (Self::Float(_), Value::Float(f)) => f.is_finite(),
            _ => false,
        }
    }

    #[inline]
    fn serialize_owned(self, schema: &Schema, value: Value) -> Result<Value, crate::FieldError> {
        let type_idx = match self {
            Self::Int(idx) => {
                if let Value::Int(i) = value
                    && i32::try_from(i).is_ok()
                {
                    return Ok(Value::Int(i));
                }
                idx
            }
            Self::String(idx) | Self::Id(idx) => {
                if matches!(&value, Value::String(_)) {
                    return Ok(value);
                }
                idx
            }
            Self::Boolean(idx) => {
                if matches!(&value, Value::Boolean(_)) {
                    return Ok(value);
                }
                idx
            }
            Self::Float(idx) => {
                if let Value::Float(f) = value
                    && f.is_finite()
                {
                    return Ok(Value::Float(f));
                }
                idx
            }
            Self::Other(idx) => idx,
        };
        serialize_leaf_value_owned(schema.type_at(type_idx), value)
    }

    #[inline]
    fn serialize_borrowed(
        self,
        schema: &Schema,
        value: &Value,
    ) -> Result<Value, crate::FieldError> {
        let type_idx = match self {
            Self::Int(idx) => {
                if let Value::Int(i) = *value
                    && i32::try_from(i).is_ok()
                {
                    return Ok(Value::Int(i));
                }
                idx
            }
            Self::String(idx) | Self::Id(idx) => {
                if let Value::String(s) = value {
                    return Ok(Value::String(s.clone()));
                }
                idx
            }
            Self::Boolean(idx) => {
                if let Value::Boolean(b) = *value {
                    return Ok(Value::Boolean(b));
                }
                idx
            }
            Self::Float(idx) => {
                if let Value::Float(f) = *value
                    && f.is_finite()
                {
                    return Ok(Value::Float(f));
                }
                idx
            }
            Self::Other(idx) => idx,
        };
        serialize_leaf_value(schema.type_at(type_idx), value)
    }
}

/// Precompiled selection set for a concrete GraphQL [`ObjectType`].
struct SubPlanObject {
    type_idx: u32,
    fields: Box<[SubPlanField]>,
    /// `true` when every non-`__typename` field selects a distinct `field_idx`
    /// (safe to consume an owned `Value::Object` in-place or by draining).
    unique_fields: bool,
    /// `true` if any field has an alias (prevents in-place key reuse).
    any_alias: bool,
    /// `true` if any field is `__typename`.
    has_typename: bool,
}

/// Compact 8-byte source location (`line == 0` encodes `None`), keeping
/// [`SubPlanField`] within a single 64-byte cache line.
#[derive(Clone, Copy)]
struct CompactLocation {
    line: u32,
    column: u32,
}

impl CompactLocation {
    const NONE: Self = Self { line: 0, column: 0 };

    #[inline]
    fn from_option(loc: Option<SourceLocation>) -> Self {
        match loc {
            Some(loc) => match (u32::try_from(loc.line), u32::try_from(loc.column)) {
                (Ok(line), Ok(column)) if line > 0 => Self { line, column },
                _ => Self::NONE,
            },
            None => Self::NONE,
        }
    }

    #[inline]
    const fn to_option(self) -> Option<SourceLocation> {
        if self.line == 0 {
            None
        } else {
            Some(SourceLocation {
                line: self.line as usize,
                column: self.column as usize,
            })
        }
    }
}

struct SubPlanField {
    /// `Some(alias)` only when aliased; `None` borrows the schema field name.
    alias: Option<Box<str>>,
    /// Index into parent `ObjectType.fields.as_slice()` (unused for `Typename`).
    field_idx: u32,
    location: CompactLocation,
    non_null: bool,
    kind: SubPlanKind,
}

impl SubPlanField {
    #[inline]
    fn field_name<'a>(&self, parent: &'a ObjectType) -> &'a str {
        if matches!(self.kind, SubPlanKind::Typename) {
            "__typename"
        } else {
            parent.fields.as_slice()[self.field_idx as usize].0.as_str()
        }
    }

    #[inline]
    fn response_name<'a>(&'a self, parent: &'a ObjectType) -> &'a str {
        match &self.alias {
            Some(alias) => alias,
            None => self.field_name(parent),
        }
    }
}

enum SubPlanKind {
    Typename,
    Leaf(LeafPlan),
    Object(SubPlanObject),
    ListOfLeaf {
        item_non_null: bool,
        leaf: LeafPlan,
    },
    ListOfObject {
        item_non_null: bool,
        object: SubPlanObject,
    },
}

/// Incremental 1-based line/column locator for AST spans visited in source
/// order, avoiding O(N * `query_len`) rescans from byte 0 during plan
/// compilation. Falls back to [`SourceLocation::from_span`] for out-of-order
/// fragments or non-ASCII slices.
pub(crate) struct SourceLocator<'a> {
    source: &'a str,
    offset: usize,
    line: usize,
    col: usize,
}

impl<'a> SourceLocator<'a> {
    #[inline]
    pub(crate) const fn new(source: &'a str) -> Self {
        Self {
            source,
            offset: 0,
            line: 1,
            col: 1,
        }
    }

    #[inline]
    pub(crate) fn locate(&mut self, span: ast::Span) -> SourceLocation {
        let target = (span.start as usize).min(self.source.len());
        if target < self.offset || !self.source.is_char_boundary(target) {
            return SourceLocation::from_span(self.source, span);
        }
        let bytes = self.source.as_bytes();
        let mut i = self.offset;
        let mut line = self.line;
        let mut col = self.col;
        while i < target {
            let b = bytes[i];
            if b >= 0x80 {
                return SourceLocation::from_span(self.source, span);
            }
            if b == b'\n' {
                line += 1;
                col = 1;
            } else if b == b'\r' {
                if i + 1 == target && bytes.get(target) == Some(&b'\n') {
                    return SourceLocation::from_span(self.source, span);
                }
                line += 1;
                col = 1;
                if i + 1 < target && bytes[i + 1] == b'\n' {
                    i += 1;
                }
            } else {
                col += 1;
            }
            i += 1;
        }
        self.offset = target;
        self.line = line;
        self.col = col;
        SourceLocation { line, column: col }
    }
}

/// Complete precompiled execution plan for a resolver-free, uninstrumented
/// subscription selection set.
pub(crate) struct CompiledSubPlan {
    type_idx: u32,
    field_idx: u32,
    alias: Option<Box<str>>,
    location: CompactLocation,
    non_null: bool,
    kind: SubPlanKind,
}

impl CompiledSubPlan {
    /// Attempt to compile the subscription's root field selection set into a
    /// [`CompiledSubPlan`]. Returns `None` if any part requires the general
    /// executor (custom resolvers, child arguments, abstract types, nested
    /// lists, unvalidated unknown fields, or cyclic fragments exceeding
    /// [`MAX_COMPILE_DEPTH`]).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_compile<'d>(
        schema: &Schema,
        request_resolvers: Option<&ResolverRegistry>,
        locator: Option<&mut SourceLocator<'_>>,
        fragments: &HashMap<String, &'d ast::FragmentDefinition>,
        variables: &OrderedMap<String, Value>,
        root_type: &ObjectType,
        response_name: &str,
        field_def: &FieldDef,
        field_nodes: &[&'d ast::Field],
        root_location: Option<SourceLocation>,
    ) -> Option<Self> {
        let (root_type_idx, _) = schema.get_type_indexed(&root_type.name)?;
        let (root_field_idx_usize, _) = root_type.fields.get_full(&field_def.name)?;
        let root_field_idx = u32::try_from(root_field_idx_usize).ok()?;
        let root_alias = if response_name == field_def.name {
            None
        } else {
            Some(response_name.into())
        };
        let root_non_null = field_def.ty.is_non_null();
        let root_kind = compile_type_ref(
            schema,
            request_resolvers,
            locator,
            fragments,
            variables,
            &field_def.ty,
            field_nodes,
            MAX_COMPILE_DEPTH,
        )?;
        Some(Self {
            type_idx: root_type_idx,
            field_idx: root_field_idx,
            alias: root_alias,
            location: CompactLocation::from_option(root_location),
            non_null: root_non_null,
            kind: root_kind,
        })
    }

    #[inline]
    pub(crate) fn root_response_name<'a>(&'a self, schema: &'a Schema) -> &'a str {
        match &self.alias {
            Some(alias) => alias,
            None => schema.object_at(self.type_idx).fields.as_slice()[self.field_idx as usize]
                .0
                .as_str(),
        }
    }

    #[inline]
    pub(crate) const fn root_location(&self) -> Option<SourceLocation> {
        self.location.to_option()
    }

    /// Execute one source event synchronously against this precompiled plan.
    pub(crate) fn execute(
        &self,
        schema: &Schema,
        event: Value,
        event_scope: Option<&(std::sync::Arc<dyn EventScope>, RequestData)>,
    ) -> ExecutionResponse {
        // Keep any user-provided EventScope's EventContext alive for the
        // duration of this event's execution, then drop it on return.
        let _scoped = event_scope.map(|(scope, data)| scope.event_context(data));

        let root_obj = schema.object_at(self.type_idx);
        let root_field_name = root_obj.fields.as_slice()[self.field_idx as usize]
            .0
            .as_str();
        let root_response_name = self.alias.as_deref().unwrap_or(root_field_name);
        let root_path = PlanPath::Field(&PlanPath::Root, root_response_name);
        let mut errors = Vec::new();

        let completed = complete_value_owned(
            schema,
            &self.kind,
            self.non_null,
            &root_obj.name,
            root_field_name,
            self.location.to_option(),
            &root_path,
            event,
            &mut errors,
        );

        let data = match completed {
            Ok(val) => {
                let mut root = OrderedMap::with_capacity(1);
                root.push_unique(root_response_name.to_owned(), val);
                Some(Value::Object(root))
            }
            Err(NullBubble) => Some(Value::Null),
        };

        ExecutionResponse {
            data,
            errors,
            extensions: OrderedMap::new(),
            incremental: None,
            headers: crate::ResponseHeaders::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Compile-time helpers (run once at subscribe time)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn compile_type_ref<'d>(
    schema: &Schema,
    request_resolvers: Option<&ResolverRegistry>,
    locator: Option<&mut SourceLocator<'_>>,
    fragments: &HashMap<String, &'d ast::FragmentDefinition>,
    variables: &OrderedMap<String, Value>,
    ty: &TypeRef,
    field_nodes: &[&'d ast::Field],
    depth: usize,
) -> Option<SubPlanKind> {
    if depth == 0 {
        return None;
    }
    match ty.nullable_type() {
        TypeRef::NonNull(inner) => compile_type_ref(
            schema,
            request_resolvers,
            locator,
            fragments,
            variables,
            inner,
            field_nodes,
            depth,
        ),
        TypeRef::Named(type_name) => {
            let (type_idx, td) = schema.get_type_indexed(type_name)?;
            match td {
                TypeDef::Scalar(_) | TypeDef::Enum(_) => {
                    Some(SubPlanKind::Leaf(LeafPlan::from_type_def(type_idx, td)?))
                }
                TypeDef::Object(obj) => Some(SubPlanKind::Object(compile_object(
                    schema,
                    request_resolvers,
                    locator,
                    fragments,
                    variables,
                    type_idx,
                    obj,
                    field_nodes,
                    depth - 1,
                )?)),
                TypeDef::Interface(_) | TypeDef::Union(_) | TypeDef::InputObject(_) => None,
            }
        }
        TypeRef::List(inner) => {
            let item_non_null = inner.is_non_null();
            let TypeRef::Named(item_type_name) = inner.nullable_type() else {
                // Nested lists (`[[T]]`) fall back to the general executor.
                return None;
            };
            let (item_type_idx, item_td) = schema.get_type_indexed(item_type_name)?;
            match item_td {
                TypeDef::Scalar(_) | TypeDef::Enum(_) => Some(SubPlanKind::ListOfLeaf {
                    item_non_null,
                    leaf: LeafPlan::from_type_def(item_type_idx, item_td)?,
                }),
                TypeDef::Object(item_obj) => Some(SubPlanKind::ListOfObject {
                    item_non_null,
                    object: compile_object(
                        schema,
                        request_resolvers,
                        locator,
                        fragments,
                        variables,
                        item_type_idx,
                        item_obj,
                        field_nodes,
                        depth - 1,
                    )?,
                }),
                TypeDef::Interface(_) | TypeDef::Union(_) | TypeDef::InputObject(_) => None,
            }
        }
    }
}

/// Compile one field (represented by `nodes`) into a [`SubPlanField`].
#[allow(clippy::too_many_arguments)]
fn compile_field_entry<'d>(
    schema: &Schema,
    request_resolvers: Option<&ResolverRegistry>,
    locator: Option<&mut SourceLocator<'_>>,
    fragments: &HashMap<String, &'d ast::FragmentDefinition>,
    variables: &OrderedMap<String, Value>,
    obj: &ObjectType,
    req_type_resolvers: Option<&OrderedMap<String, FieldEntry>>,
    schema_type_resolvers: Option<&OrderedMap<String, FieldEntry>>,
    response_name: &str,
    nodes: &[&'d ast::Field],
    existing: &[SubPlanField],
    unique_fields: &mut bool,
    any_alias: &mut bool,
    has_typename: &mut bool,
    depth: usize,
) -> Option<SubPlanField> {
    let first = nodes[0];
    let field_name = first.name.as_str();
    let location = locator.as_ref().map(|_| first.span);
    let mut locator = locator;
    let location = CompactLocation::from_option(match (locator.as_deref_mut(), location) {
        (Some(loc), Some(span)) => Some(loc.locate(span)),
        _ => None,
    });

    if field_name == "__typename" {
        *has_typename = true;
        let alias = if response_name == "__typename" {
            None
        } else {
            *any_alias = true;
            Some(response_name.into())
        };
        return Some(SubPlanField {
            alias,
            field_idx: 0,
            location,
            non_null: true,
            kind: SubPlanKind::Typename,
        });
    }

    if req_type_resolvers.is_some_and(|m| m.contains_key(field_name))
        || schema_type_resolvers.is_some_and(|m| m.contains_key(field_name))
    {
        return None;
    }

    let (field_idx_usize, field_def) = obj.fields.get_full(field_name)?;
    if !field_def.arguments.is_empty() {
        return None;
    }
    let field_idx = u32::try_from(field_idx_usize).ok()?;

    if *unique_fields
        && existing.iter().any(|prev: &SubPlanField| {
            !matches!(prev.kind, SubPlanKind::Typename) && prev.field_idx == field_idx
        })
    {
        *unique_fields = false;
    }

    let alias = if response_name == field_name {
        None
    } else {
        *any_alias = true;
        Some(response_name.into())
    };
    let non_null = field_def.ty.is_non_null();
    let kind = compile_type_ref(
        schema,
        request_resolvers,
        locator,
        fragments,
        variables,
        &field_def.ty,
        nodes,
        depth,
    )?;

    Some(SubPlanField {
        alias,
        field_idx,
        location,
        non_null,
        kind,
    })
}

/// Fast-path check: `true` when `ss` contains only plain `Field` selections
/// without directives and with distinct response names (no `collect_fields`
/// map/Vec allocations needed).
fn is_simple_selection_set(ss: &ast::SelectionSet) -> bool {
    let sels = &ss.selections;
    if sels.len() > 16 {
        return false;
    }
    for (i, sel) in sels.iter().enumerate() {
        let ast::Selection::Field(f) = sel else {
            return false;
        };
        if !f.directives.is_empty() {
            return false;
        }
        let rname = f.alias.as_ref().map_or(f.name.as_str(), ast::Name::as_str);
        for prev in &sels[..i] {
            if let ast::Selection::Field(pf) = prev {
                let prname = pf
                    .alias
                    .as_ref()
                    .map_or(pf.name.as_str(), ast::Name::as_str);
                if prname == rname {
                    return false;
                }
            }
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn compile_object<'d>(
    schema: &Schema,
    request_resolvers: Option<&ResolverRegistry>,
    mut locator: Option<&mut SourceLocator<'_>>,
    fragments: &HashMap<String, &'d ast::FragmentDefinition>,
    variables: &OrderedMap<String, Value>,
    type_idx: u32,
    obj: &ObjectType,
    parent_field_nodes: &[&'d ast::Field],
    depth: usize,
) -> Option<SubPlanObject> {
    if is_introspection_type(&obj.name) {
        return None;
    }

    let req_type_resolvers = request_resolvers.and_then(|r| r.get_type_fields(&obj.name));
    let schema_type_resolvers = schema.resolvers().get_type_fields(&obj.name);

    // Zero-temporary-allocation fast path for the common single-selection-set
    // case (plain fields without fragments, directives, or duplicate keys).
    if parent_field_nodes.len() == 1
        && let Some(ss) = parent_field_nodes[0].selection_set.as_ref()
        && is_simple_selection_set(ss)
    {
        let mut fields = Vec::with_capacity(ss.selections.len());
        let mut unique_fields = true;
        let mut any_alias = false;
        let mut has_typename = false;
        for sel in &ss.selections {
            let ast::Selection::Field(field) = sel else {
                unreachable!("is_simple_selection_set checked every selection is Field");
            };
            let response_name = field
                .alias
                .as_ref()
                .map_or(field.name.as_str(), ast::Name::as_str);
            let entry = compile_field_entry(
                schema,
                request_resolvers,
                locator.as_deref_mut(),
                fragments,
                variables,
                obj,
                req_type_resolvers,
                schema_type_resolvers,
                response_name,
                std::slice::from_ref(&field),
                &fields,
                &mut unique_fields,
                &mut any_alias,
                &mut has_typename,
                depth,
            )?;
            fields.push(entry);
        }
        return Some(SubPlanObject {
            type_idx,
            fields: fields.into_boxed_slice(),
            unique_fields,
            any_alias,
            has_typename,
        });
    }

    let sub_sets: Vec<&'d ast::SelectionSet> = parent_field_nodes
        .iter()
        .filter_map(|n| n.selection_set.as_ref())
        .collect();
    let grouped = collect_fields(schema, fragments, variables, obj, &sub_sets);

    let mut fields = Vec::with_capacity(grouped.len());
    let mut unique_fields = true;
    let mut any_alias = false;
    let mut has_typename = false;

    for (response_name, nodes) in &grouped {
        let entry = compile_field_entry(
            schema,
            request_resolvers,
            locator.as_deref_mut(),
            fragments,
            variables,
            obj,
            req_type_resolvers,
            schema_type_resolvers,
            response_name,
            nodes,
            &fields,
            &mut unique_fields,
            &mut any_alias,
            &mut has_typename,
            depth,
        )?;
        fields.push(entry);
    }

    Some(SubPlanObject {
        type_idx,
        fields: fields.into_boxed_slice(),
        unique_fields,
        any_alias,
        has_typename,
    })
}

// ---------------------------------------------------------------------------
// Per-event synchronous execution helpers
// ---------------------------------------------------------------------------

#[cold]
#[inline(never)]
fn push_non_null_error(
    parent_type_name: &str,
    field_name: &str,
    location: Option<SourceLocation>,
    path: &PlanPath<'_, '_>,
    errors: &mut Vec<GraphQLError>,
) {
    let mut err = GraphQLError::new(format!(
        "Cannot return null for non-nullable field {parent_type_name}.{field_name}."
    ))
    .with_path(path.to_vec());
    if let Some(loc) = location {
        err = err.with_location(loc);
    }
    errors.push(err);
}

#[cold]
#[inline(never)]
fn push_not_iterable_error(
    parent_type_name: &str,
    field_name: &str,
    location: Option<SourceLocation>,
    path: &PlanPath<'_, '_>,
    errors: &mut Vec<GraphQLError>,
) {
    let mut err = GraphQLError::new(format!(
        "Expected Iterable, but did not find one for field \"{parent_type_name}.{field_name}\"."
    ))
    .with_path(path.to_vec());
    if let Some(loc) = location {
        err = err.with_location(loc);
    }
    errors.push(err);
}

#[allow(clippy::too_many_arguments)]
#[inline]
fn complete_value_owned(
    schema: &Schema,
    kind: &SubPlanKind,
    non_null: bool,
    parent_type_name: &str,
    field_name: &str,
    location: Option<SourceLocation>,
    path: &PlanPath<'_, '_>,
    value: Value,
    errors: &mut Vec<GraphQLError>,
) -> Result<Value, NullBubble> {
    if value.is_null() {
        if non_null {
            push_non_null_error(parent_type_name, field_name, location, path, errors);
            return Err(NullBubble);
        }
        return Ok(Value::Null);
    }
    let res = match kind {
        SubPlanKind::Leaf(leaf) => match leaf.serialize_owned(schema, value) {
            Ok(v) => Ok(v),
            Err(err) => {
                errors.push(err.into_graphql_error(location, path.to_vec()));
                Err(NullBubble)
            }
        },
        SubPlanKind::Object(obj_plan) => {
            complete_object_owned(schema, obj_plan, value, path, errors)
        }
        SubPlanKind::ListOfLeaf {
            item_non_null,
            leaf,
        } => complete_list_of_leaf_owned(
            schema,
            *leaf,
            *item_non_null,
            parent_type_name,
            field_name,
            location,
            path,
            value,
            errors,
        ),
        SubPlanKind::ListOfObject {
            item_non_null,
            object,
        } => complete_list_of_object_owned(
            schema,
            object,
            *item_non_null,
            parent_type_name,
            field_name,
            location,
            path,
            value,
            errors,
        ),
        SubPlanKind::Typename => unreachable!("__typename is handled by object completion"),
    };
    match res {
        Ok(v) => Ok(v),
        Err(NullBubble) if non_null => Err(NullBubble),
        Err(NullBubble) => Ok(Value::Null),
    }
}

#[allow(clippy::too_many_arguments)]
#[inline]
fn complete_value_borrowed(
    schema: &Schema,
    kind: &SubPlanKind,
    non_null: bool,
    parent_type_name: &str,
    field_name: &str,
    location: Option<SourceLocation>,
    path: &PlanPath<'_, '_>,
    value: &Value,
    errors: &mut Vec<GraphQLError>,
) -> Result<Value, NullBubble> {
    if value.is_null() {
        if non_null {
            push_non_null_error(parent_type_name, field_name, location, path, errors);
            return Err(NullBubble);
        }
        return Ok(Value::Null);
    }
    let res = match kind {
        SubPlanKind::Leaf(leaf) => match leaf.serialize_borrowed(schema, value) {
            Ok(v) => Ok(v),
            Err(err) => {
                errors.push(err.into_graphql_error(location, path.to_vec()));
                Err(NullBubble)
            }
        },
        SubPlanKind::Object(obj_plan) => {
            complete_object_borrowed(schema, obj_plan, value, path, errors)
        }
        SubPlanKind::ListOfLeaf {
            item_non_null,
            leaf,
        } => complete_list_of_leaf_borrowed(
            schema,
            *leaf,
            *item_non_null,
            parent_type_name,
            field_name,
            location,
            path,
            value,
            errors,
        ),
        SubPlanKind::ListOfObject {
            item_non_null,
            object,
        } => complete_list_of_object_borrowed(
            schema,
            object,
            *item_non_null,
            parent_type_name,
            field_name,
            location,
            path,
            value,
            errors,
        ),
        SubPlanKind::Typename => unreachable!("__typename is handled by object completion"),
    };
    match res {
        Ok(v) => Ok(v),
        Err(NullBubble) if non_null => Err(NullBubble),
        Err(NullBubble) => Ok(Value::Null),
    }
}

enum TypedAccess<'a> {
    Unique(&'a mut dyn crate::value::TypedObject),
    Shared(&'a dyn crate::value::TypedObject),
}

#[allow(clippy::too_many_lines)]
fn complete_object_owned(
    schema: &Schema,
    obj_plan: &SubPlanObject,
    value: Value,
    path: &PlanPath<'_, '_>,
    errors: &mut Vec<GraphQLError>,
) -> Result<Value, NullBubble> {
    let mut parent_map = match value {
        Value::Object(map) => map,
        Value::Typed(mut arc) => {
            if !obj_plan.unique_fields {
                return complete_object_borrowed(
                    schema,
                    obj_plan,
                    &Value::Typed(arc),
                    path,
                    errors,
                );
            }
            let obj = schema.object_at(obj_plan.type_idx);
            let fields = &obj_plan.fields;
            let mut entries = Vec::with_capacity(fields.len());
            let mut bubbled = false;
            let mut access = match std::sync::Arc::get_mut(&mut arc) {
                Some(typed) => TypedAccess::Unique(typed),
                None => TypedAccess::Shared(arc.as_ref()),
            };
            for f in fields {
                let response_name = f.response_name(obj);
                if matches!(f.kind, SubPlanKind::Typename) {
                    entries.push((response_name.to_owned(), Value::String(obj.name.clone())));
                    continue;
                }
                let field_name = f.field_name(obj);
                let raw_val = match &mut access {
                    TypedAccess::Unique(typed) => {
                        typed.take_field(field_name).unwrap_or(Value::Null)
                    }
                    TypedAccess::Shared(typed) => typed
                        .field(field_name)
                        .map_or(Value::Null, ObjectField::into_value),
                };
                let field_path = PlanPath::Field(path, response_name);
                match complete_value_owned(
                    schema,
                    &f.kind,
                    f.non_null,
                    &obj.name,
                    field_name,
                    f.location.to_option(),
                    &field_path,
                    raw_val,
                    errors,
                ) {
                    Ok(v) => entries.push((response_name.to_owned(), v)),
                    Err(NullBubble) => bubbled = true,
                }
            }
            return if bubbled {
                Err(NullBubble)
            } else {
                Ok(Value::Object(OrderedMap::from_unique_entries(entries)))
            };
        }
        other => return complete_object_borrowed(schema, obj_plan, &other, path, errors),
    };
    if !obj_plan.unique_fields {
        return complete_object_borrowed(
            schema,
            obj_plan,
            &Value::Object(parent_map),
            path,
            errors,
        );
    }

    let obj = schema.object_at(obj_plan.type_idx);
    let obj_fields = obj.fields.as_slice();
    let fields = &obj_plan.fields;

    let in_place = !obj_plan.any_alias
        && parent_map.try_as_slice().is_some_and(|parent_slice| {
            parent_slice.len() >= fields.len()
                && if obj_plan.has_typename {
                    parent_slice[..fields.len()]
                        .iter()
                        .zip(fields.iter())
                        .all(|((k, _), f)| k == f.field_name(obj))
                } else {
                    parent_slice[..fields.len()]
                        .iter()
                        .zip(fields.iter())
                        .all(|((k, _), f)| k == &obj_fields[f.field_idx as usize].0)
                }
        });

    let mut bubbled = false;

    if in_place {
        parent_map.truncate(fields.len());
        let slice = parent_map.as_mut_slice();
        for (idx, f) in fields.iter().enumerate() {
            let slot = &mut slice[idx].1;
            match &f.kind {
                SubPlanKind::Leaf(leaf) => {
                    // Valid built-in leaves need zero movement or coercion.
                    if leaf.is_valid_in_place(slot) {
                        continue;
                    }
                    let field_name = obj_fields[f.field_idx as usize].0.as_str();
                    let raw_val = std::mem::replace(slot, Value::Null);
                    let field_path = PlanPath::Field(path, field_name);
                    match complete_value_owned(
                        schema,
                        &f.kind,
                        f.non_null,
                        &obj.name,
                        field_name,
                        f.location.to_option(),
                        &field_path,
                        raw_val,
                        errors,
                    ) {
                        Ok(v) => *slot = v,
                        Err(NullBubble) => bubbled = true,
                    }
                }
                SubPlanKind::Typename => {
                    let keep = matches!(slot, Value::String(s) if *s == obj.name);
                    if !keep {
                        *slot = Value::String(obj.name.clone());
                    }
                }
                _ => {
                    let field_name = obj_fields[f.field_idx as usize].0.as_str();
                    let raw_val = std::mem::replace(slot, Value::Null);
                    let field_path = PlanPath::Field(path, field_name);
                    match complete_value_owned(
                        schema,
                        &f.kind,
                        f.non_null,
                        &obj.name,
                        field_name,
                        f.location.to_option(),
                        &field_path,
                        raw_val,
                        errors,
                    ) {
                        Ok(v) => *slot = v,
                        Err(NullBubble) => bubbled = true,
                    }
                }
            }
        }
        return if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(parent_map))
        };
    }

    let mut entries = Vec::with_capacity(fields.len());
    for (idx, f) in fields.iter().enumerate() {
        let response_name = f.response_name(obj);
        if matches!(f.kind, SubPlanKind::Typename) {
            let entry = match parent_map.take_entry_draining("__typename", idx, Value::Null) {
                Some((k, Value::String(s))) if s == obj.name => (
                    if f.alias.is_none() {
                        k
                    } else {
                        response_name.to_owned()
                    },
                    Value::String(s),
                ),
                Some((k, _)) if f.alias.is_none() => (k, Value::String(obj.name.clone())),
                _ => (response_name.to_owned(), Value::String(obj.name.clone())),
            };
            entries.push(entry);
            continue;
        }
        let field_name = f.field_name(obj);
        let (owned_key, raw_val) =
            match parent_map.take_entry_draining(field_name, idx, Value::Null) {
                Some((k, v)) if f.alias.is_none() => (k, v),
                Some((_, v)) => (response_name.to_owned(), v),
                None => (response_name.to_owned(), Value::Null),
            };
        let field_path = PlanPath::Field(path, response_name);
        match complete_value_owned(
            schema,
            &f.kind,
            f.non_null,
            &obj.name,
            field_name,
            f.location.to_option(),
            &field_path,
            raw_val,
            errors,
        ) {
            Ok(v) => entries.push((owned_key, v)),
            Err(NullBubble) => bubbled = true,
        }
    }

    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::Object(OrderedMap::from_unique_entries(entries)))
    }
}

fn complete_object_borrowed(
    schema: &Schema,
    obj_plan: &SubPlanObject,
    value: &Value,
    path: &PlanPath<'_, '_>,
    errors: &mut Vec<GraphQLError>,
) -> Result<Value, NullBubble> {
    let obj = schema.object_at(obj_plan.type_idx);
    let parent_map = value.as_object();
    let mut result_map = OrderedMap::with_capacity(obj_plan.fields.len());
    let mut bubbled = false;

    for f in &obj_plan.fields {
        let response_name = f.response_name(obj);
        if matches!(f.kind, SubPlanKind::Typename) {
            result_map.push_unique(response_name.to_owned(), Value::String(obj.name.clone()));
            continue;
        }
        let field_name = f.field_name(obj);
        let field_path = PlanPath::Field(path, response_name);
        let completed = if let Value::Typed(typed) = value {
            let raw_val = typed
                .field(field_name)
                .map_or(Value::Null, ObjectField::into_value);
            complete_value_owned(
                schema,
                &f.kind,
                f.non_null,
                &obj.name,
                field_name,
                f.location.to_option(),
                &field_path,
                raw_val,
                errors,
            )
        } else {
            let raw_val = parent_map
                .and_then(|m| m.get(field_name))
                .unwrap_or(&Value::Null);
            complete_value_borrowed(
                schema,
                &f.kind,
                f.non_null,
                &obj.name,
                field_name,
                f.location.to_option(),
                &field_path,
                raw_val,
                errors,
            )
        };
        match completed {
            Ok(v) => result_map.push_unique(response_name.to_owned(), v),
            Err(NullBubble) => bubbled = true,
        }
    }

    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::Object(result_map))
    }
}

#[allow(clippy::too_many_arguments)]
fn complete_list_of_object_owned(
    schema: &Schema,
    obj_plan: &SubPlanObject,
    item_non_null: bool,
    parent_type_name: &str,
    field_name: &str,
    location: Option<SourceLocation>,
    path: &PlanPath<'_, '_>,
    value: Value,
    errors: &mut Vec<GraphQLError>,
) -> Result<Value, NullBubble> {
    let Value::List(mut items) = value else {
        push_not_iterable_error(parent_type_name, field_name, location, path, errors);
        return Err(NullBubble);
    };
    if items.is_empty() {
        return Ok(Value::List(items));
    }

    let mut bubbled = false;
    for (idx, slot) in items.iter_mut().enumerate() {
        let item = std::mem::replace(slot, Value::Null);
        let item_path = PlanPath::Index(path, idx);
        if item.is_null() {
            if item_non_null {
                push_non_null_error(parent_type_name, field_name, location, &item_path, errors);
                bubbled = true;
            }
            continue;
        }
        match complete_object_owned(schema, obj_plan, item, &item_path, errors) {
            Ok(v) => *slot = v,
            Err(NullBubble) => {
                if item_non_null {
                    bubbled = true;
                }
            }
        }
    }

    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::List(items))
    }
}

#[allow(clippy::too_many_arguments)]
fn complete_list_of_object_borrowed(
    schema: &Schema,
    obj_plan: &SubPlanObject,
    item_non_null: bool,
    parent_type_name: &str,
    field_name: &str,
    location: Option<SourceLocation>,
    path: &PlanPath<'_, '_>,
    value: &Value,
    errors: &mut Vec<GraphQLError>,
) -> Result<Value, NullBubble> {
    let Value::List(items) = value else {
        push_not_iterable_error(parent_type_name, field_name, location, path, errors);
        return Err(NullBubble);
    };
    if items.is_empty() {
        return Ok(Value::List(Vec::new()));
    }

    let mut out = Vec::with_capacity(items.len());
    let mut bubbled = false;
    for (idx, item) in items.iter().enumerate() {
        let item_path = PlanPath::Index(path, idx);
        if item.is_null() {
            if item_non_null {
                push_non_null_error(parent_type_name, field_name, location, &item_path, errors);
                bubbled = true;
            }
            out.push(Value::Null);
            continue;
        }
        if let Ok(v) = complete_object_borrowed(schema, obj_plan, item, &item_path, errors) {
            out.push(v);
        } else {
            if item_non_null {
                bubbled = true;
            }
            out.push(Value::Null);
        }
    }

    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::List(out))
    }
}

#[allow(clippy::too_many_arguments)]
fn complete_list_of_leaf_owned(
    schema: &Schema,
    leaf: LeafPlan,
    item_non_null: bool,
    parent_type_name: &str,
    field_name: &str,
    location: Option<SourceLocation>,
    path: &PlanPath<'_, '_>,
    value: Value,
    errors: &mut Vec<GraphQLError>,
) -> Result<Value, NullBubble> {
    let Value::List(mut items) = value else {
        push_not_iterable_error(parent_type_name, field_name, location, path, errors);
        return Err(NullBubble);
    };
    if items.is_empty() {
        return Ok(Value::List(items));
    }

    let mut bubbled = false;
    for (idx, slot) in items.iter_mut().enumerate() {
        if leaf.is_valid_in_place(slot) {
            continue;
        }
        let item = std::mem::replace(slot, Value::Null);
        let item_path = PlanPath::Index(path, idx);
        if item.is_null() {
            if item_non_null {
                push_non_null_error(parent_type_name, field_name, location, &item_path, errors);
                bubbled = true;
            }
            continue;
        }
        match leaf.serialize_owned(schema, item) {
            Ok(v) => *slot = v,
            Err(err) => {
                errors.push(err.into_graphql_error(location, item_path.to_vec()));
                if item_non_null {
                    bubbled = true;
                }
            }
        }
    }

    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::List(items))
    }
}

#[allow(clippy::too_many_arguments)]
fn complete_list_of_leaf_borrowed(
    schema: &Schema,
    leaf: LeafPlan,
    item_non_null: bool,
    parent_type_name: &str,
    field_name: &str,
    location: Option<SourceLocation>,
    path: &PlanPath<'_, '_>,
    value: &Value,
    errors: &mut Vec<GraphQLError>,
) -> Result<Value, NullBubble> {
    let Value::List(items) = value else {
        push_not_iterable_error(parent_type_name, field_name, location, path, errors);
        return Err(NullBubble);
    };
    if items.is_empty() {
        return Ok(Value::List(Vec::new()));
    }

    let mut out = Vec::with_capacity(items.len());
    let mut bubbled = false;
    for (idx, item) in items.iter().enumerate() {
        let item_path = PlanPath::Index(path, idx);
        if item.is_null() {
            if item_non_null {
                push_non_null_error(parent_type_name, field_name, location, &item_path, errors);
                bubbled = true;
            }
            out.push(Value::Null);
            continue;
        }
        match leaf.serialize_borrowed(schema, item) {
            Ok(v) => out.push(v),
            Err(err) => {
                errors.push(err.into_graphql_error(location, item_path.to_vec()));
                if item_non_null {
                    bubbled = true;
                }
                out.push(Value::Null);
            }
        }
    }

    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::List(out))
    }
}
