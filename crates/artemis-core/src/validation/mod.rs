//! GraphQL executable document validation implementing all Section 5 rules of
//! the GraphQL specification.

mod rules_fields;
mod rules_incremental;
mod rules_structure;
mod rules_values;
mod rules_variables;

use std::collections::{HashMap, HashSet};
use std::hash::BuildHasher;

use artemis_parser as ast;

use crate::error::{FieldError, GraphQLError, codes};
use crate::map::OrderedMap;
use crate::types::{Schema, TypeDef};
use crate::validation::rules_variables::VarUsage;
use crate::value::Value;

/// Validate an executable GraphQL [`ast::Document`] against a [`Schema`].
///
/// Returns an empty `Vec` if the document is valid, or all validation diagnostics
/// collected across all specification rules.
pub fn validate(schema: &Schema, document: &ast::Document) -> Vec<GraphQLError> {
    validate_with_source(schema, document, None)
}

/// Validate an executable GraphQL [`ast::Document`] against a [`Schema`],
/// attaching 1-based line/column [`crate::SourceLocation`]s computed from `source`.
pub fn validate_with_source(
    schema: &Schema,
    document: &ast::Document,
    source: Option<&str>,
) -> Vec<GraphQLError> {
    validate_with_source_flags(schema, document, source).0
}

/// Validate `document` and also report whether the fused walk saw any
/// `@defer` or `@stream` directive anywhere in the document.
pub(crate) fn validate_with_source_flags(
    schema: &Schema,
    document: &ast::Document,
    source: Option<&str>,
) -> (Vec<GraphQLError>, bool) {
    let mut ctx = ValidationContext::new(schema, document, source);

    // Operation-level structural rules (unique names, lone anonymous, subscriptions).
    rules_structure::check_operations(&mut ctx);

    // Fused single-pass AST traversal for fragments + operations:
    // KnownTypeNames, FragmentsOnCompositeTypes, KnownFragmentNames,
    // PossibleFragmentSpreads, FieldsOnCorrectType, ScalarLeafs, Directives,
    // Arguments, ValuesOfCorrectType, UniqueInputFieldNames, Variable usages,
    // plus recording fragment spread edges for cycle & unused checks.
    walk_document_fused(&mut ctx);

    // Graph-only fragment cycle & unused fragment checks (no AST re-walk).
    if !ctx.fragments.is_empty() {
        rules_structure::check_fragment_cycles_and_unused(&mut ctx);
    }

    // 5.3.2 OverlappingFieldsCanBeMerged (fast-paths simple selection sets).
    rules_fields::overlapping_fields_can_be_merged(&mut ctx);

    // Incremental delivery (`@defer` / `@stream`) rules: only when the schema
    // declares the directives and the document uses one of them.
    if ctx.saw_incremental && schema.supports_incremental_delivery() {
        rules_incremental::check_incremental_directives(&mut ctx);
    }

    (ctx.errors, ctx.saw_incremental)
}

/// Inline-first visited pointer set for fragment traversal without heap
/// allocation for up to 24 reachable fragments.
enum VisitedPtrs {
    Inline { buf: [usize; 24], len: usize },
    Heap(HashSet<usize>),
}

impl VisitedPtrs {
    const fn new() -> Self {
        Self::Inline {
            buf: [0; 24],
            len: 0,
        }
    }

    /// Insert `ptr`; returns `true` if newly inserted, `false` if already seen.
    fn insert(&mut self, ptr: usize) -> bool {
        match self {
            Self::Inline { buf, len } => {
                if buf[..*len].contains(&ptr) {
                    return false;
                }
                if *len < buf.len() {
                    buf[*len] = ptr;
                    *len += 1;
                    true
                } else {
                    let mut set = HashSet::with_capacity(buf.len() * 2);
                    for &p in buf.iter() {
                        set.insert(p);
                    }
                    set.insert(ptr);
                    *self = Self::Heap(set);
                    true
                }
            }
            Self::Heap(set) => set.insert(ptr),
        }
    }
}

/// Check that `operation` (including aliases, inline fragments, nested field
/// selections, and transitively reachable named fragments) does not select
/// `__schema` or `__type`. `__typename` is always allowed.
///
/// The check matches field names rather than parent types, deliberately:
/// these meta-fields only exist on the query root type, and user types
/// cannot declare `__`-prefixed fields (the schema builder rejects them), so
/// in a validated document every match is introspection on the query root
/// (directly or through a field returning it). Without validation, a
/// type-based check could be bypassed: `{ node { ... on Node { __schema } } }`
/// executes introspection when `node` resolves to the query root object. It
/// is static, so `@skip` / `@include` do not exempt a selection.
///
/// Strictly iterative and cycle-safe (tracks visited fragment pointers) so
/// cyclic unvalidated documents cannot cause infinite recursion or stack
/// overflow.
#[inline(never)]
pub(crate) fn check_introspection_disabled<'d, S: BuildHasher>(
    operation: &'d ast::OperationDefinition,
    fragments: &HashMap<String, &'d ast::FragmentDefinition, S>,
    source: Option<&str>,
) -> Vec<GraphQLError> {
    let mut errors = Vec::new();
    let loc_source = source.filter(|s| !s.is_empty());
    let mut stack = crate::depth::InlineStack::<&'d [ast::Selection], 32>::new(&[]);
    if !operation.selection_set.selections.is_empty() {
        stack.push(&operation.selection_set.selections);
    }
    let mut visited = VisitedPtrs::new();

    while let Some(mut slice) = stack.pop() {
        while let Some((sel, rest)) = slice.split_first() {
            match sel {
                ast::Selection::Field(field) => {
                    let name = field.name.as_str();
                    if name == "__schema" || name == "__type" {
                        errors.push(
                            GraphQLError::new(format!(
                                "GraphQL introspection is disabled: field \"{name}\" is not allowed."
                            ))
                            .with_span(loc_source, field.span)
                            .with_extension("code", Value::from(codes::INTROSPECTION_DISABLED)),
                        );
                    } else if let Some(sub) = &field.selection_set
                        && !sub.selections.is_empty()
                    {
                        if !rest.is_empty() {
                            stack.push(rest);
                        }
                        slice = &sub.selections;
                        continue;
                    }
                }
                ast::Selection::InlineFragment(inline) => {
                    if !inline.selection_set.selections.is_empty() {
                        if !rest.is_empty() {
                            stack.push(rest);
                        }
                        slice = &inline.selection_set.selections;
                        continue;
                    }
                }
                ast::Selection::FragmentSpread(spread) => {
                    if let Some(&frag) = fragments.get(spread.name.as_str())
                        && visited.insert(std::ptr::from_ref(frag).addr())
                        && !frag.selection_set.selections.is_empty()
                    {
                        if !rest.is_empty() {
                            stack.push(rest);
                        }
                        slice = &frag.selection_set.selections;
                        continue;
                    }
                }
            }
            slice = rest;
        }
    }

    errors
}

/// Zero-allocation operation list for the common 0–1 operation documents.
pub(crate) enum OpsList<'a> {
    Empty,
    One(&'a ast::OperationDefinition),
    Many(Vec<&'a ast::OperationDefinition>),
}

impl<'a> OpsList<'a> {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(v) => v.len(),
        }
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &[&'a ast::OperationDefinition] {
        match self {
            Self::Empty => &[],
            Self::One(op) => std::slice::from_ref(op),
            Self::Many(v) => v.as_slice(),
        }
    }

    #[inline]
    fn push(&mut self, op: &'a ast::OperationDefinition) {
        match self {
            Self::Empty => *self = Self::One(op),
            Self::One(first) => *self = Self::Many(vec![*first, op]),
            Self::Many(v) => v.push(op),
        }
    }
}

/// Zero-allocation spread list for the common 0–1 fragment-spread cases.
pub(crate) enum FragSpreads<'a> {
    Empty,
    One((usize, &'a ast::FragmentSpread)),
    Many(Vec<(usize, &'a ast::FragmentSpread)>),
}

impl<'a> FragSpreads<'a> {
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &[(usize, &'a ast::FragmentSpread)] {
        match self {
            Self::Empty => &[],
            Self::One(item) => std::slice::from_ref(item),
            Self::Many(v) => v.as_slice(),
        }
    }

    #[inline]
    fn push(&mut self, item: (usize, &'a ast::FragmentSpread)) {
        match self {
            Self::Empty => *self = Self::One(item),
            Self::One(first) => *self = Self::Many(vec![*first, item]),
            Self::Many(v) => v.push(item),
        }
    }
}

/// Zero-allocation dense bitset for `<= 64` fragments, spilling to `Vec<bool>`
/// only for larger documents.
pub(crate) enum FragBitset {
    Small(u64),
    Large(Vec<bool>),
}

impl FragBitset {
    #[inline]
    pub(crate) fn new(len: usize) -> Self {
        if len <= 64 {
            Self::Small(0)
        } else {
            Self::Large(vec![false; len])
        }
    }

    #[inline]
    pub(crate) fn get(&self, idx: usize) -> bool {
        match self {
            Self::Small(bits) => idx < 64 && ((*bits >> idx) & 1) != 0,
            Self::Large(flags) => flags.get(idx).copied().unwrap_or(false),
        }
    }

    #[inline]
    pub(crate) fn set(&mut self, idx: usize) -> bool {
        match self {
            Self::Small(bits) => {
                let mask = 1u64 << idx;
                let was = (*bits & mask) != 0;
                *bits |= mask;
                was
            }
            Self::Large(flags) => std::mem::replace(&mut flags[idx], true),
        }
    }
}

/// Indexed fragment metadata populated once and reused across validation rules.
pub(crate) struct FragmentEntry<'a> {
    pub(crate) def: &'a ast::FragmentDefinition,
    pub(crate) type_def: Option<&'a TypeDef>,
    pub(crate) composite_type: Option<&'a TypeDef>,
    pub(crate) spreads: FragSpreads<'a>,
    pub(crate) var_usages: Vec<VarUsage<'a>>,
}

/// Shared validation context passed to every validation rule module.
pub(crate) struct ValidationContext<'a> {
    pub(crate) schema: &'a Schema,
    pub(crate) document: &'a ast::Document,
    pub(crate) source: Option<&'a str>,
    pub(crate) fragments: OrderedMap<&'a str, FragmentEntry<'a>>,
    pub(crate) operations: OpsList<'a>,
    pub(crate) used_fragments: FragBitset,
    pub(crate) any_frag_var_usages: bool,
    /// `true` once the fused walk saw a `@defer` or `@stream` directive on a
    /// selection.
    pub(crate) saw_incremental: bool,
    pub(crate) errors: Vec<GraphQLError>,
}

impl<'a> ValidationContext<'a> {
    fn new(schema: &'a Schema, document: &'a ast::Document, source: Option<&'a str>) -> Self {
        let frag_hint = if document.definitions.len() > 1 {
            document
                .definitions
                .iter()
                .filter(|d| matches!(d, ast::Definition::Fragment(_)))
                .count()
        } else {
            0
        };
        let mut fragments: OrderedMap<&'a str, FragmentEntry<'a>> = if frag_hint > 0 {
            OrderedMap::with_capacity(frag_hint)
        } else {
            OrderedMap::new()
        };
        let mut operations = OpsList::Empty;
        let mut errors = Vec::new();

        for def in &document.definitions {
            match def {
                ast::Definition::Operation(op) => operations.push(op),
                ast::Definition::Fragment(frag) => {
                    let fname = frag.name.as_str();
                    if fragments.contains_key(fname) {
                        // 5.5.1.1 UniqueFragmentNames
                        errors.push(
                            GraphQLError::new(format!(
                                "There can be only one fragment named \"{fname}\"."
                            ))
                            .with_span(source, frag.name.span),
                        );
                    } else {
                        let type_def = schema.type_def(frag.type_condition.as_str());
                        let composite_type = type_def.filter(|t| t.is_composite_type());
                        fragments.push_unique(
                            fname,
                            FragmentEntry {
                                def: frag,
                                type_def,
                                composite_type,
                                spreads: FragSpreads::Empty,
                                var_usages: Vec::new(),
                            },
                        );
                    }
                }
                non_exec => {
                    // 5.1.1 ExecutableDefinitions
                    errors.push(
                        GraphQLError::new("The document contains a non-executable definition.")
                            .with_span(source, non_exec.span()),
                    );
                }
            }
        }

        let used_fragments = FragBitset::new(fragments.len());
        Self {
            schema,
            document,
            source,
            fragments,
            operations,
            used_fragments,
            any_frag_var_usages: false,
            saw_incremental: false,
            errors,
        }
    }

    pub(crate) fn report(&mut self, message: impl Into<String>, span: ast::Span) {
        self.errors
            .push(GraphQLError::new(message).with_span(self.source, span));
    }
}

/// Internal validation diagnostic carrying optional boxed extensions from
/// custom scalar literal validation (`FieldError.extensions`).
struct ValidationError {
    message: String,
    span: ast::Span,
    extensions: Option<Box<OrderedMap<String, Value>>>,
}

/// Ordered collector for fused validation diagnostics.
///
/// Allocates nothing on valid documents and adds zero extra heap allocations
/// for standard diagnostics without extensions.
#[derive(Default)]
pub(crate) struct ValidationErrors(Vec<ValidationError>);

impl ValidationErrors {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self(Vec::new())
    }

    #[inline]
    pub(crate) fn push(&mut self, message: String, span: ast::Span) {
        self.0.push(ValidationError {
            message,
            span,
            extensions: None,
        });
    }

    #[cold]
    pub(crate) fn push_field_error(&mut self, err: FieldError, span: ast::Span) {
        let extensions = if err.extensions.is_empty() {
            None
        } else {
            Some(Box::new(err.extensions))
        };
        self.0.push(ValidationError {
            message: err.message,
            span,
            extensions,
        });
    }

    fn report_into(self, ctx: &mut ValidationContext<'_>) {
        for err in self.0 {
            let mut gql_err = GraphQLError::new(err.message).with_span(ctx.source, err.span);
            if let Some(extensions) = err.extensions {
                gql_err.extensions = *extensions;
            }
            ctx.errors.push(gql_err);
        }
    }
}

/// Single-pass traversal of all fragment and operation selection sets.
#[allow(clippy::too_many_lines)]
fn walk_document_fused(ctx: &mut ValidationContext<'_>) {
    let mut errors = ValidationErrors::new();
    let mut saw_incremental = false;
    let has_fragments = !ctx.fragments.is_empty();

    // 1. Walk all fragment definitions first so `spreads` and `var_usages` are
    //    available when validating operations.
    if has_fragments {
        struct FragWalkResult<'a> {
            idx: usize,
            spreads: FragSpreads<'a>,
            usages: Vec<VarUsage<'a>>,
        }
        let frag_count = ctx.fragments.len();
        let mut frag_results: Vec<FragWalkResult<'_>> = Vec::with_capacity(frag_count);

        for def in &ctx.document.definitions {
            let ast::Definition::Fragment(frag) = def else {
                continue;
            };
            let fname = frag.name.as_str();
            let tc_str = frag.type_condition.as_str();
            let (canonical_idx, type_def, composite_type) = if let Some((idx, entry)) =
                ctx.fragments.get_full(fname)
                && std::ptr::eq(entry.def, frag)
            {
                (Some(idx), entry.type_def, entry.composite_type)
            } else {
                let td = ctx.schema.type_def(tc_str);
                (None, td, td.filter(|t| t.is_composite_type()))
            };

            match type_def {
                None => {
                    errors.push(
                        format!("Unknown type \"{tc_str}\"."),
                        frag.type_condition.span,
                    );
                }
                Some(ty) if !ty.is_composite_type() => {
                    errors.push(
                        format!(
                            "Fragment \"{fname}\" cannot condition on non composite type \"{tc_str}\"."
                        ),
                        frag.type_condition.span,
                    );
                }
                Some(_) => {}
            }

            let mut spreads = FragSpreads::Empty;
            let mut usages = Vec::new();
            rules_values::check_directives_and_vars(
                ctx.schema,
                &frag.directives,
                ast::DirectiveLocationKind::FragmentDefinition,
                &mut usages,
                &mut errors,
            );
            walk_selection_set_fused(
                ctx.schema,
                &ctx.fragments,
                composite_type,
                composite_type,
                &frag.selection_set,
                &mut spreads,
                &mut usages,
                &mut errors,
                &mut saw_incremental,
            );
            if let Some(idx) = canonical_idx
                && (!spreads.is_empty() || !usages.is_empty())
            {
                frag_results.push(FragWalkResult {
                    idx,
                    spreads,
                    usages,
                });
            }
        }

        for res in frag_results {
            if !res.usages.is_empty() {
                ctx.any_frag_var_usages = true;
            }
            let entry = &mut ctx.fragments.as_mut_slice_owned()[res.idx].1;
            entry.spreads = res.spreads;
            entry.var_usages = res.usages;
        }
    }

    // 2. Walk all operation definitions.
    let ops = ctx.operations.as_slice();
    for &op in ops {
        let op_loc = match op.operation_type {
            ast::OperationType::Query => ast::DirectiveLocationKind::Query,
            ast::OperationType::Mutation => ast::DirectiveLocationKind::Mutation,
            ast::OperationType::Subscription => ast::DirectiveLocationKind::Subscription,
        };

        let mut op_usages: Vec<VarUsage<'_>> = Vec::new();
        let mut op_spreads = FragSpreads::Empty;

        rules_values::check_directives_and_vars(
            ctx.schema,
            &op.directives,
            op_loc,
            &mut op_usages,
            &mut errors,
        );

        // Validate variable definitions (5.5.1.2, 5.6.1, 5.6.3, 5.7.*, 5.8.1, 5.8.2).
        if !op.variable_definitions.is_empty() {
            rules_variables::check_operation_var_defs(ctx.schema, op, &mut errors);
        }

        let root_type = ctx.schema.root_type_def(op.operation_type);
        if root_type.is_none() {
            errors.push(
                format!(
                    "Schema is not configured for {} operations.",
                    op.operation_type.as_str()
                ),
                op.span,
            );
        }

        walk_selection_set_fused(
            ctx.schema,
            &ctx.fragments,
            root_type,
            root_type,
            &op.selection_set,
            &mut op_spreads,
            &mut op_usages,
            &mut errors,
            &mut saw_incremental,
        );

        // Mark transitively referenced fragments as used (for 5.5.1.4 NoUnusedFragments)
        // and gather any fragment variable usages if needed.
        if has_fragments && !op_spreads.is_empty() {
            let mut visited = FragBitset::new(ctx.fragments.len());
            let mut stack = crate::depth::InlineStack::<usize, 32>::new(0);
            for &(idx, _) in op_spreads.as_slice() {
                if !visited.set(idx) {
                    ctx.used_fragments.set(idx);
                    stack.push(idx);
                }
            }
            let frags_slice = ctx.fragments.as_slice();
            while let Some(fidx) = stack.pop() {
                let entry = &frags_slice[fidx].1;
                if ctx.any_frag_var_usages && !entry.var_usages.is_empty() {
                    op_usages.extend_from_slice(&entry.var_usages);
                }
                for &(next_idx, _) in entry.spreads.as_slice() {
                    if !visited.set(next_idx) {
                        ctx.used_fragments.set(next_idx);
                        stack.push(next_idx);
                    }
                }
            }
        }

        // Validate variable usages (5.8.3, 5.8.4, 5.8.5).
        if !op.variable_definitions.is_empty() || !op_usages.is_empty() {
            rules_variables::check_operation_var_usages(ctx.schema, op, &op_usages, &mut errors);
        }
    }

    ctx.saw_incremental = saw_incremental;
    errors.report_into(ctx);
}

/// `true` if `directives` contains `@defer` or `@stream`.
#[inline]
fn has_incremental_directive(directives: &[ast::Directive]) -> bool {
    directives
        .iter()
        .any(|d| matches!(d.name.as_str(), "defer" | "stream"))
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn walk_selection_set_fused<'a>(
    schema: &'a Schema,
    fragments: &OrderedMap<&'a str, FragmentEntry<'a>>,
    field_parent: Option<&'a TypeDef>,
    spread_parent: Option<&'a TypeDef>,
    ss: &'a ast::SelectionSet,
    spreads: &mut FragSpreads<'a>,
    var_usages: &mut Vec<VarUsage<'a>>,
    errors: &mut ValidationErrors,
    saw_incremental: &mut bool,
) {
    for sel in &ss.selections {
        match sel {
            ast::Selection::Field(field) => {
                if !field.directives.is_empty() {
                    rules_values::check_directives_and_vars(
                        schema,
                        &field.directives,
                        ast::DirectiveLocationKind::Field,
                        var_usages,
                        errors,
                    );
                    *saw_incremental |= has_incremental_directive(&field.directives);
                }

                let fname = field.name.as_str();
                let mut child_parent: Option<&'a TypeDef> = None;
                let fdef = if let Some(parent_def) = field_parent {
                    let fdef = schema.get_type_field_def(parent_def, fname);
                    if let Some(fd) = fdef {
                        let named = fd.ty.type_name();
                        if let Some(target_ty) = schema.type_def(named) {
                            if target_ty.is_leaf_type() {
                                if let Some(sub) = &field.selection_set {
                                    errors.push(
                                        format!(
                                            "Field \"{fname}\" must not have a selection since type \"{}\" has no subfields.",
                                            fd.ty
                                        ),
                                        sub.span,
                                    );
                                }
                            } else {
                                if field.selection_set.is_none() {
                                    errors.push(
                                        format!(
                                            "Field \"{fname}\" of type \"{}\" must have a selection of subfields.",
                                            fd.ty
                                        ),
                                        field.span,
                                    );
                                }
                                child_parent = Some(target_ty);
                            }
                        }
                    } else {
                        errors.push(
                            format!(
                                "Cannot query field \"{fname}\" on type \"{}\".",
                                parent_def.name()
                            ),
                            field.span,
                        );
                    }
                    fdef
                } else {
                    None
                };

                if !field.arguments.is_empty() || fdef.is_some_and(|fd| !fd.arguments.is_empty()) {
                    rules_values::check_field_arguments_and_vars(
                        schema,
                        field_parent.map(TypeDef::name),
                        fname,
                        fdef,
                        &field.arguments,
                        field.span,
                        var_usages,
                        errors,
                    );
                }

                if let Some(sub) = &field.selection_set {
                    walk_selection_set_fused(
                        schema,
                        fragments,
                        child_parent,
                        child_parent,
                        sub,
                        spreads,
                        var_usages,
                        errors,
                        saw_incremental,
                    );
                }
            }
            ast::Selection::InlineFragment(inline) => {
                if !inline.directives.is_empty() {
                    rules_values::check_directives_and_vars(
                        schema,
                        &inline.directives,
                        ast::DirectiveLocationKind::InlineFragment,
                        var_usages,
                        errors,
                    );
                    *saw_incremental |= has_incremental_directive(&inline.directives);
                }
                let (next_field_parent, next_spread_parent) = match &inline.type_condition {
                    Some(tc) => {
                        let tc_name = tc.as_str();
                        match schema.type_def(tc_name) {
                            None => {
                                errors.push(format!("Unknown type \"{tc_name}\"."), tc.span);
                                (None, spread_parent)
                            }
                            Some(ty) if !ty.is_composite_type() => {
                                errors.push(
                                    format!(
                                        "Fragment cannot condition on non composite type \"{tc_name}\"."
                                    ),
                                    tc.span,
                                );
                                (None, spread_parent)
                            }
                            Some(ty) => {
                                if let Some(p) = spread_parent
                                    && !schema.do_type_defs_overlap(p, ty)
                                {
                                    errors.push(
                                        format!(
                                            "Fragment cannot be spread here as objects of type \"{}\" can never be of type \"{tc_name}\".",
                                            p.name()
                                        ),
                                        inline.span,
                                    );
                                }
                                (Some(ty), Some(ty))
                            }
                        }
                    }
                    None => (field_parent, spread_parent),
                };
                walk_selection_set_fused(
                    schema,
                    fragments,
                    next_field_parent,
                    next_spread_parent,
                    &inline.selection_set,
                    spreads,
                    var_usages,
                    errors,
                    saw_incremental,
                );
            }
            ast::Selection::FragmentSpread(spread) => {
                if !spread.directives.is_empty() {
                    rules_values::check_directives_and_vars(
                        schema,
                        &spread.directives,
                        ast::DirectiveLocationKind::FragmentSpread,
                        var_usages,
                        errors,
                    );
                    *saw_incremental |= has_incremental_directive(&spread.directives);
                }
                let sname = spread.name.as_str();
                if let Some((frag_idx, entry)) = fragments.get_full(sname) {
                    spreads.push((frag_idx, spread));
                    if let (Some(p), Some(frag_ty)) = (spread_parent, entry.composite_type)
                        && !schema.do_type_defs_overlap(p, frag_ty)
                    {
                        errors.push(
                            format!(
                                "Fragment \"{sname}\" cannot be spread here as objects of type \"{}\" can never be of type \"{}\".",
                                p.name(),
                                frag_ty.name()
                            ),
                            spread.span,
                        );
                    }
                } else {
                    errors.push(format!("Unknown fragment \"{sname}\"."), spread.name.span);
                }
            }
        }
    }
}
