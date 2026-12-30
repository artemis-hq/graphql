//! Zero-allocation borrowed introspection execution fast path.

use std::collections::HashMap;
use std::sync::Arc;

use artemis_parser as ast;

use super::compile::{CollectedField, collect_compiled_fields, with_sub_selection_sets};
use super::complete::push_non_null_error;
use super::path::{ExecCtx, ExecPath, FieldOutcome, NullBubble, PathNode};
use crate::coerce::coerce_argument_values;
use crate::introspection::{
    IntroFieldOp, IntroObjKind, IntroSchemaObjs, IntrospectionTarget, format_input_default_value,
};
use crate::map::OrderedMap;
use crate::types::{FieldDef, TypeDef, TypeRef};
use crate::value::Value;

// ---------------------------------------------------------------------------
// Zero-allocation borrowed introspection execution fast path
// ---------------------------------------------------------------------------

pub(super) fn execute_root_type_introspection<'a>(
    ctx: &'a ExecCtx<'a>,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
) -> FieldOutcome {
    let field_node = cf.nodes.first();
    // Fast path for `__type(name: "TypeName")` without allocating an arguments map.
    let fast_name =
        if field_node.arguments.len() == 1 && field_node.arguments[0].name.as_str() == "name" {
            match &field_node.arguments[0].value.kind {
                ast::ValueKind::String(s) => Some(s.value.as_str()),
                _ => None,
            }
        } else {
            None
        };

    let target_def = if let Some(name) = fast_name {
        ctx.schema.introspectable_type_def(name)
    } else {
        let args = match coerce_argument_values(
            ctx.schema,
            &field_def.arguments,
            &field_node.arguments,
            ctx.variables,
            ctx.source,
        ) {
            Ok(args) => args,
            Err(mut err) => {
                err.path = path.to_vec();
                if err.locations.is_empty()
                    && let Some(loc) = ctx.location(field_node.span)
                {
                    err.locations.push(loc);
                }
                ctx.push_error(*err);
                return FieldOutcome::Value(Value::Null);
            }
        };
        args.get("name")
            .and_then(Value::as_str)
            .and_then(|n| ctx.schema.introspectable_type_def(n))
    };

    let Some(td) = target_def else {
        return FieldOutcome::Value(Value::Null);
    };
    let Some(objs) = IntroSchemaObjs::from_schema(ctx.schema) else {
        return FieldOutcome::Value(Value::Null);
    };

    let mut plan = IntrospectionPlan::new(objs);
    let root_set = with_sub_selection_sets(cf.nodes.as_slice(), |sub_sets| {
        plan.compile(ctx, IntroObjKind::Type, sub_sets)
    });
    let path_node = match path {
        ExecPath::Lazy(node) => *node,
        ExecPath::Active(buf) => PathNode::Saved(buf.as_borrowed_slice()),
    };
    let mut cache = TypeRefCache::default();
    let res = execute_introspection_plan_node(
        ctx,
        &plan,
        &mut cache,
        root_set,
        IntrospectionTarget::NamedType(td),
        path_node,
    );
    match res {
        Ok(val) => FieldOutcome::Value(val),
        // `__type` is nullable, so a NullBubble inside `__Type` resolves `__type` to `null`.
        Err(NullBubble) => FieldOutcome::Value(Value::Null),
    }
}

/// Pre-evaluated `includeDeprecated` argument for an introspection field.
#[derive(Clone, Copy)]
pub(super) enum IncludeDeprecatedPlan<'a> {
    Static(bool),
    Dynamic(&'a FieldDef, &'a ast::Field),
}

/// Pre-compiled introspection field plan node (built once per unique
/// `(SelectionSet, IntroObjKind)` pair in the query).
pub(super) struct CompiledIntroField<'a> {
    response_name: &'a str,
    field_name: &'a str,
    op: IntroFieldOp,
    is_non_null: bool,
    span: ast::Span,
    include_deprecated: IncludeDeprecatedPlan<'a>,
    child_plan: Option<usize>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum TypeCacheKey<'a> {
    Named(usize, usize),
    Ref(usize, &'a TypeRef),
}

/// Per-execution memo table of pure `__Type` / `TypeRef` objects (stored as
/// `SharedSlice` so repeated occurrences of `String!`, `ID!`, `Int!`, etc.
/// across fields, arguments, and input fields share one allocation via
/// `Arc::clone`).
#[derive(Default)]
pub(super) struct TypeRefCache<'a> {
    map: HashMap<TypeCacheKey<'a>, Value>,
}

/// Flat arena of pre-compiled introspection selection sets for one `__schema` or
/// `__type` execution. Eliminates per-object field-cache lookups, `Rc` refcount
/// traffic, `schema.type_def("__Type")` lookups, `CompactStr::as_str()` UTF-8
/// checks, string-matched field dispatch, and temporary target list `Vec`s.
pub(super) struct IntrospectionPlan<'a> {
    objs: IntroSchemaObjs<'a>,
    sets: Vec<Vec<CompiledIntroField<'a>>>,
    shared_keys: Vec<Option<Arc<[String]>>>,
    cacheable_type: Vec<bool>,
    /// Canonical `set_idx` for `NamedType` cache lookups: two cacheable
    /// `__Type` sets with identical `(response_name, op)` lists produce
    /// identical `NamedType` objects because `ofType` is always `null` on a
    /// named type (regardless of `child_plan`).
    named_type_canon: Vec<usize>,
    index: OrderedMap<(usize, u8), usize>,
}

impl<'a> IntrospectionPlan<'a> {
    pub(super) fn new(objs: IntroSchemaObjs<'a>) -> Self {
        Self {
            objs,
            sets: Vec::with_capacity(12),
            shared_keys: Vec::with_capacity(12),
            cacheable_type: Vec::with_capacity(12),
            named_type_canon: Vec::with_capacity(12),
            index: OrderedMap::with_capacity(12),
        }
    }

    pub(super) fn compile(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        obj_kind: IntroObjKind,
        selection_sets: &[&'a ast::SelectionSet],
    ) -> usize {
        if selection_sets.len() == 1 {
            let key = (
                std::ptr::from_ref(selection_sets[0]) as usize,
                obj_kind as u8,
            );
            if let Some(&cached_idx) = self.index.get(&key) {
                return cached_idx;
            }
            let slot_idx = self.sets.len();
            self.sets.push(Vec::new());
            self.shared_keys.push(None);
            self.cacheable_type.push(false);
            self.named_type_canon.push(slot_idx);
            self.index.push_unique(key, slot_idx);
            let fields = self.compile_fields(ctx, obj_kind, selection_sets);
            let cacheable = self.is_cacheable_type_set(obj_kind, &fields);
            self.cacheable_type[slot_idx] = cacheable;
            if cacheable {
                self.named_type_canon[slot_idx] = self.find_named_type_canon(slot_idx, &fields);
            } else if (2..=crate::map::INDEX_THRESHOLD).contains(&fields.len()) {
                self.shared_keys[slot_idx] = Some(
                    fields
                        .iter()
                        .map(|cf| cf.response_name.to_owned())
                        .collect(),
                );
            }
            self.sets[slot_idx] = fields;
            slot_idx
        } else {
            let slot_idx = self.sets.len();
            self.sets.push(Vec::new());
            self.shared_keys.push(None);
            self.cacheable_type.push(false);
            self.named_type_canon.push(slot_idx);
            let fields = self.compile_fields(ctx, obj_kind, selection_sets);
            let cacheable = self.is_cacheable_type_set(obj_kind, &fields);
            self.cacheable_type[slot_idx] = cacheable;
            if cacheable {
                self.named_type_canon[slot_idx] = self.find_named_type_canon(slot_idx, &fields);
            } else if (2..=crate::map::INDEX_THRESHOLD).contains(&fields.len()) {
                self.shared_keys[slot_idx] = Some(
                    fields
                        .iter()
                        .map(|cf| cf.response_name.to_owned())
                        .collect(),
                );
            }
            self.sets[slot_idx] = fields;
            slot_idx
        }
    }

    fn find_named_type_canon(&self, slot_idx: usize, fields: &[CompiledIntroField<'a>]) -> usize {
        for (idx, existing) in self.sets.iter().enumerate() {
            if idx == slot_idx || !self.cacheable_type[idx] || existing.len() != fields.len() {
                continue;
            }
            if existing
                .iter()
                .zip(fields)
                .all(|(a, b)| a.response_name == b.response_name && a.op == b.op)
            {
                return self.named_type_canon[idx];
            }
        }
        slot_idx
    }

    fn is_cacheable_type_set(
        &self,
        obj_kind: IntroObjKind,
        fields: &[CompiledIntroField<'a>],
    ) -> bool {
        if obj_kind != IntroObjKind::Type
            || fields.is_empty()
            || fields.len() > crate::map::INDEX_THRESHOLD
        {
            return false;
        }
        fields.iter().all(|cf| {
            matches!(cf.include_deprecated, IncludeDeprecatedPlan::Static(_))
                && match cf.op {
                    IntroFieldOp::Typename(_) | IntroFieldOp::TypeKind => true,
                    IntroFieldOp::TypeName
                    | IntroFieldOp::TypeDescription
                    | IntroFieldOp::TypeSpecifiedByUrl
                    | IntroFieldOp::TypeIsOneOf => !cf.is_non_null,
                    IntroFieldOp::TypeOfType => {
                        !cf.is_non_null && cf.child_plan.is_none_or(|c| self.cacheable_type[c])
                    }
                    _ => false,
                }
        })
    }

    pub(super) fn compile_fields(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        obj_kind: IntroObjKind,
        selection_sets: &[&'a ast::SelectionSet],
    ) -> Vec<CompiledIntroField<'a>> {
        let obj_type = self.objs.get(obj_kind);
        let collected = collect_compiled_fields(ctx, obj_type, selection_sets);
        let mut out = Vec::with_capacity(collected.len());
        for cf in collected {
            let Some(field_def) = cf.field_def else {
                continue;
            };
            let field_node = cf.nodes.first();
            let op = IntroFieldOp::resolve(obj_kind, cf.field_name);
            let include_deprecated = precompile_include_deprecated(ctx, field_def, field_node);
            let child_plan = op.child_obj_kind().map(|child_kind| {
                with_sub_selection_sets(cf.nodes.as_slice(), |sub_sets| {
                    self.compile(ctx, child_kind, sub_sets)
                })
            });
            out.push(CompiledIntroField {
                response_name: cf.response_name,
                field_name: cf.field_name,
                op,
                is_non_null: field_def.ty.is_non_null(),
                span: field_node.span,
                include_deprecated,
                child_plan,
            });
        }
        out
    }
}

pub(super) fn precompile_include_deprecated<'a>(
    ctx: &ExecCtx<'a>,
    field_def: &'a FieldDef,
    field_node: &'a ast::Field,
) -> IncludeDeprecatedPlan<'a> {
    if field_def.arguments.is_empty() || field_node.arguments.is_empty() {
        return IncludeDeprecatedPlan::Static(false);
    }
    if field_node.arguments.len() == 1
        && field_node.arguments[0].name.as_str() == "includeDeprecated"
    {
        match &field_node.arguments[0].value.kind {
            ast::ValueKind::Boolean(b) => return IncludeDeprecatedPlan::Static(*b),
            ast::ValueKind::Variable(v) => match ctx.variables.get(v.as_str()) {
                None => return IncludeDeprecatedPlan::Static(false),
                Some(Value::Boolean(b)) => return IncludeDeprecatedPlan::Static(*b),
                Some(_) => {}
            },
            _ => {}
        }
    }
    IncludeDeprecatedPlan::Dynamic(field_def, field_node)
}

#[cold]
#[inline(never)]
pub(super) fn eval_dynamic_include_deprecated(
    ctx: &ExecCtx<'_>,
    field_def: &FieldDef,
    field_node: &ast::Field,
    path: PathNode<'_, '_>,
) -> Result<bool, Option<NullBubble>> {
    match coerce_argument_values(
        ctx.schema,
        &field_def.arguments,
        &field_node.arguments,
        ctx.variables,
        ctx.source,
    ) {
        Ok(args) => Ok(args
            .get("includeDeprecated")
            .and_then(Value::as_bool)
            .unwrap_or(false)),
        Err(mut err) => {
            err.path = path.to_vec();
            if err.locations.is_empty()
                && let Some(loc) = ctx.location(field_node.span)
            {
                err.locations.push(loc);
            }
            ctx.push_error(*err);
            if field_def.ty.is_non_null() {
                Err(Some(NullBubble))
            } else {
                Err(None)
            }
        }
    }
}

#[inline]
pub(super) fn finish_intro_child(
    res: Result<Value, NullBubble>,
    is_non_null: bool,
) -> Result<Value, NullBubble> {
    match res {
        Ok(v) => Ok(v),
        Err(NullBubble) => {
            if is_non_null {
                Err(NullBubble)
            } else {
                Ok(Value::Null)
            }
        }
    }
}

#[inline]
#[expect(clippy::too_many_arguments)]
pub(super) fn exec_intro_list<'a, I>(
    ctx: &'a ExecCtx<'a>,
    plan: &IntrospectionPlan<'a>,
    cache: &mut TypeRefCache<'a>,
    child_set: usize,
    is_non_null: bool,
    path: PathNode<'_, 'a>,
    cap_hint: usize,
    iter: I,
) -> Result<Value, NullBubble>
where
    I: Iterator<Item = IntrospectionTarget<'a>>,
{
    let mut list_out = Vec::with_capacity(cap_hint);
    let mut list_bubbled = false;
    for (idx, child_target) in iter.enumerate() {
        let elem_path = PathNode::Index(&path, idx);
        match execute_introspection_plan_node(ctx, plan, cache, child_set, child_target, elem_path)
        {
            Ok(v) => list_out.push(v),
            Err(NullBubble) => list_bubbled = true,
        }
    }
    if list_bubbled {
        if is_non_null {
            Err(NullBubble)
        } else {
            Ok(Value::Null)
        }
    } else {
        Ok(Value::List(list_out))
    }
}

enum IntroEntries {
    Keyed {
        keys: Arc<[String]>,
        values: Vec<Value>,
    },
    Pairs(Vec<(String, Value)>),
}

impl IntroEntries {
    #[inline]
    fn new(shared_keys: Option<&Arc<[String]>>, cap: usize) -> Self {
        match shared_keys {
            Some(keys) => Self::Keyed {
                keys: Arc::clone(keys),
                values: Vec::with_capacity(cap),
            },
            None => Self::Pairs(Vec::with_capacity(cap)),
        }
    }

    #[inline]
    fn push(&mut self, name: &str, val: Value) {
        match self {
            Self::Keyed { values, .. } => values.push(val),
            Self::Pairs(entries) => entries.push((name.to_owned(), val)),
        }
    }

    #[inline]
    fn into_map(self) -> OrderedMap<String, Value> {
        match self {
            Self::Keyed { keys, values } => OrderedMap::from_shared_keys(keys, values),
            Self::Pairs(entries) => OrderedMap::from_unique_entries(entries),
        }
    }
}

#[expect(clippy::too_many_lines)]
pub(super) fn execute_introspection_plan_node<'a>(
    ctx: &'a ExecCtx<'a>,
    plan: &IntrospectionPlan<'a>,
    cache: &mut TypeRefCache<'a>,
    set_idx: usize,
    target: IntrospectionTarget<'a>,
    path: PathNode<'_, 'a>,
) -> Result<Value, NullBubble> {
    let cache_key = if plan.cacheable_type[set_idx] {
        match target {
            IntrospectionTarget::NamedType(td) => Some(TypeCacheKey::Named(
                plan.named_type_canon[set_idx],
                std::ptr::from_ref(td) as usize,
            )),
            IntrospectionTarget::TypeRef(ty) => Some(TypeCacheKey::Ref(set_idx, ty)),
            _ => None,
        }
    } else {
        None
    };
    if let Some(key) = cache_key {
        if let Some(cached) = cache.map.get(&key) {
            return Ok(cached.clone());
        }
        return Ok(build_cached_type_object(
            ctx, plan, cache, set_idx, target, path, key,
        ));
    }

    let fields = &plan.sets[set_idx];
    let mut entries = IntroEntries::new(plan.shared_keys[set_idx].as_ref(), fields.len());
    let mut bubbled = false;

    for cf in fields {
        let field_path = PathNode::Field(&path, cf.response_name);
        let include_deprecated = match cf.include_deprecated {
            IncludeDeprecatedPlan::Static(b) => b,
            IncludeDeprecatedPlan::Dynamic(fdef, fnode) => {
                match eval_dynamic_include_deprecated(ctx, fdef, fnode, field_path) {
                    Ok(b) => b,
                    Err(Some(NullBubble)) => {
                        bubbled = true;
                        continue;
                    }
                    Err(None) => {
                        if !bubbled {
                            entries.push(cf.response_name, Value::Null);
                        }
                        continue;
                    }
                }
            }
        };

        let field_res: Result<Value, NullBubble> = match (target, cf.op) {
            (_, IntroFieldOp::Typename(tname)) => Ok(Value::String(tname.to_owned())),

            // ---- __Schema ----
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaDescription) => Ok(ctx
                .schema
                .description()
                .map_or(Value::Null, |d| Value::String(d.to_owned()))),
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaTypes) => {
                let Some(child_set) = cf.child_plan else {
                    return Err(NullBubble);
                };
                exec_intro_list(
                    ctx,
                    plan,
                    cache,
                    child_set,
                    cf.is_non_null,
                    field_path,
                    ctx.schema.introspectable_type_count(),
                    ctx.schema
                        .types()
                        .values()
                        .filter(|td| ctx.schema.is_type_visible_to_introspection(td))
                        .map(IntrospectionTarget::NamedType),
                )
            }
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaQueryType) => {
                if let (Some(td), Some(child_set)) = (
                    ctx.schema.type_def(ctx.schema.query_type_name()),
                    cf.child_plan,
                ) {
                    finish_intro_child(
                        execute_introspection_plan_node(
                            ctx,
                            plan,
                            cache,
                            child_set,
                            IntrospectionTarget::NamedType(td),
                            field_path,
                        ),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaMutationType) => {
                if let (Some(td), Some(child_set)) = (
                    ctx.schema
                        .mutation_type_name()
                        .and_then(|n| ctx.schema.type_def(n)),
                    cf.child_plan,
                ) {
                    finish_intro_child(
                        execute_introspection_plan_node(
                            ctx,
                            plan,
                            cache,
                            child_set,
                            IntrospectionTarget::NamedType(td),
                            field_path,
                        ),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaSubscriptionType) => {
                if let (Some(td), Some(child_set)) = (
                    ctx.schema
                        .subscription_type_name()
                        .and_then(|n| ctx.schema.type_def(n)),
                    cf.child_plan,
                ) {
                    finish_intro_child(
                        execute_introspection_plan_node(
                            ctx,
                            plan,
                            cache,
                            child_set,
                            IntrospectionTarget::NamedType(td),
                            field_path,
                        ),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::Schema, IntroFieldOp::SchemaDirectives) => {
                let Some(child_set) = cf.child_plan else {
                    return Err(NullBubble);
                };
                let cap = if include_deprecated {
                    ctx.schema.directives().len()
                } else {
                    ctx.schema
                        .directives()
                        .values()
                        .filter(|d| d.deprecation.is_none())
                        .count()
                };
                exec_intro_list(
                    ctx,
                    plan,
                    cache,
                    child_set,
                    cf.is_non_null,
                    field_path,
                    cap,
                    ctx.schema
                        .directives()
                        .values()
                        .filter(|d| include_deprecated || d.deprecation.is_none())
                        .map(IntrospectionTarget::Directive),
                )
            }

            // ---- __Type (wrapper TypeRef: LIST / NON_NULL) ----
            (IntrospectionTarget::TypeRef(ty), IntroFieldOp::TypeKind) => match ty {
                TypeRef::List(_) => Ok(Value::Enum("LIST".to_owned())),
                TypeRef::NonNull(_) => Ok(Value::Enum("NON_NULL".to_owned())),
                TypeRef::Named(_) => Ok(Value::Null),
            },
            (IntrospectionTarget::TypeRef(ty), IntroFieldOp::TypeOfType) => {
                if let (TypeRef::List(inner) | TypeRef::NonNull(inner), Some(child_set)) =
                    (ty, cf.child_plan)
                    && let Some(next) = IntrospectionTarget::from_type_ref(ctx.schema, inner)
                {
                    finish_intro_child(
                        execute_introspection_plan_node(
                            ctx, plan, cache, child_set, next, field_path,
                        ),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }

            // ---- __Type (NamedType) ----
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeKind) => {
                Ok(Value::Enum(ty.kind_name().to_owned()))
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeName) => {
                Ok(Value::String(ty.name().to_owned()))
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeDescription) => Ok(ty
                .description()
                .map_or(Value::Null, |d| Value::String(d.to_owned()))),
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeSpecifiedByUrl) => {
                Ok(match ty {
                    TypeDef::Scalar(s) => s
                        .specified_by_url
                        .as_ref()
                        .map_or(Value::Null, |u| Value::String(u.clone())),
                    _ => Value::Null,
                })
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeIsOneOf) => Ok(match ty {
                TypeDef::InputObject(io) => Value::Boolean(io.is_one_of),
                _ => Value::Null,
            }),
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeFields) => {
                match (ty, cf.child_plan) {
                    (TypeDef::Object(o), Some(child_set)) => {
                        let cap = if include_deprecated {
                            o.fields.len()
                        } else {
                            o.fields
                                .values()
                                .filter(|f| f.deprecation.is_none())
                                .count()
                        };
                        exec_intro_list(
                            ctx,
                            plan,
                            cache,
                            child_set,
                            cf.is_non_null,
                            field_path,
                            cap,
                            o.fields
                                .values()
                                .filter(|f| include_deprecated || f.deprecation.is_none())
                                .map(IntrospectionTarget::Field),
                        )
                    }
                    (TypeDef::Interface(i), Some(child_set)) => {
                        let cap = if include_deprecated {
                            i.fields.len()
                        } else {
                            i.fields
                                .values()
                                .filter(|f| f.deprecation.is_none())
                                .count()
                        };
                        exec_intro_list(
                            ctx,
                            plan,
                            cache,
                            child_set,
                            cf.is_non_null,
                            field_path,
                            cap,
                            i.fields
                                .values()
                                .filter(|f| include_deprecated || f.deprecation.is_none())
                                .map(IntrospectionTarget::Field),
                        )
                    }
                    _ => Ok(Value::Null),
                }
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeInterfaces) => {
                match (ty, cf.child_plan) {
                    (TypeDef::Object(o), Some(child_set)) => exec_intro_list(
                        ctx,
                        plan,
                        cache,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        o.interfaces.len(),
                        o.interfaces
                            .iter()
                            .filter_map(|n| ctx.schema.type_def(n))
                            .map(IntrospectionTarget::NamedType),
                    ),
                    (TypeDef::Interface(i), Some(child_set)) => exec_intro_list(
                        ctx,
                        plan,
                        cache,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        i.interfaces.len(),
                        i.interfaces
                            .iter()
                            .filter_map(|n| ctx.schema.type_def(n))
                            .map(IntrospectionTarget::NamedType),
                    ),
                    _ => Ok(Value::Null),
                }
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypePossibleTypes) => {
                if ty.is_abstract_type()
                    && let Some(child_set) = cf.child_plan
                {
                    let pts = ctx.schema.possible_types(ty.name());
                    exec_intro_list(
                        ctx,
                        plan,
                        cache,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        pts.len(),
                        pts.iter()
                            .filter_map(|n| ctx.schema.type_def(n))
                            .map(IntrospectionTarget::NamedType),
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeEnumValues) => {
                if let (TypeDef::Enum(e), Some(child_set)) = (ty, cf.child_plan) {
                    let cap = if include_deprecated {
                        e.values.len()
                    } else {
                        e.values
                            .values()
                            .filter(|v| v.deprecation.is_none())
                            .count()
                    };
                    exec_intro_list(
                        ctx,
                        plan,
                        cache,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        cap,
                        e.values
                            .values()
                            .filter(|v| include_deprecated || v.deprecation.is_none())
                            .map(IntrospectionTarget::EnumValue),
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeInputFields) => {
                if let (TypeDef::InputObject(io), Some(child_set)) = (ty, cf.child_plan) {
                    let cap = if include_deprecated {
                        io.fields.len()
                    } else {
                        io.fields
                            .values()
                            .filter(|f| f.deprecation.is_none())
                            .count()
                    };
                    exec_intro_list(
                        ctx,
                        plan,
                        cache,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        cap,
                        io.fields
                            .values()
                            .filter(|f| include_deprecated || f.deprecation.is_none())
                            .map(IntrospectionTarget::InputValue),
                    )
                } else {
                    Ok(Value::Null)
                }
            }

            // ---- __Field ----
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldName) => {
                Ok(Value::String(def.name.clone()))
            }
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldDescription) => Ok(def
                .description
                .as_ref()
                .map_or(Value::Null, |d| Value::String(d.clone()))),
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldArgs) => {
                let Some(child_set) = cf.child_plan else {
                    return Err(NullBubble);
                };
                if def.arguments.is_empty() {
                    Ok(Value::List(Vec::new()))
                } else {
                    let cap = if include_deprecated {
                        def.arguments.len()
                    } else {
                        def.arguments
                            .values()
                            .filter(|a| a.deprecation.is_none())
                            .count()
                    };
                    exec_intro_list(
                        ctx,
                        plan,
                        cache,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        cap,
                        def.arguments
                            .values()
                            .filter(|a| include_deprecated || a.deprecation.is_none())
                            .map(IntrospectionTarget::InputValue),
                    )
                }
            }
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldType) => {
                if let (Some(next), Some(child_set)) = (
                    IntrospectionTarget::from_type_ref(ctx.schema, &def.ty),
                    cf.child_plan,
                ) {
                    finish_intro_child(
                        execute_introspection_plan_node(
                            ctx, plan, cache, child_set, next, field_path,
                        ),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldIsDeprecated) => {
                Ok(Value::Boolean(def.deprecation.is_some()))
            }
            (IntrospectionTarget::Field(def), IntroFieldOp::FieldDeprecationReason) => Ok(def
                .deprecation
                .as_ref()
                .and_then(|d| d.reason.as_ref())
                .map_or(Value::Null, |r| Value::String(r.clone()))),

            // ---- __InputValue ----
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueName) => {
                Ok(Value::String(def.name.clone()))
            }
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueDescription) => Ok(def
                .description
                .as_ref()
                .map_or(Value::Null, |d| Value::String(d.clone()))),
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueType) => {
                if let (Some(next), Some(child_set)) = (
                    IntrospectionTarget::from_type_ref(ctx.schema, &def.ty),
                    cf.child_plan,
                ) {
                    finish_intro_child(
                        execute_introspection_plan_node(
                            ctx, plan, cache, child_set, next, field_path,
                        ),
                        cf.is_non_null,
                    )
                } else {
                    Ok(Value::Null)
                }
            }
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueDefaultValue) => {
                Ok(format_input_default_value(def))
            }
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueIsDeprecated) => {
                Ok(Value::Boolean(def.deprecation.is_some()))
            }
            (IntrospectionTarget::InputValue(def), IntroFieldOp::InputValueDeprecationReason) => {
                Ok(def
                    .deprecation
                    .as_ref()
                    .and_then(|d| d.reason.as_ref())
                    .map_or(Value::Null, |r| Value::String(r.clone())))
            }

            // ---- __EnumValue ----
            (IntrospectionTarget::EnumValue(def), IntroFieldOp::EnumValueName) => {
                Ok(Value::String(def.name.clone()))
            }
            (IntrospectionTarget::EnumValue(def), IntroFieldOp::EnumValueDescription) => Ok(def
                .description
                .as_ref()
                .map_or(Value::Null, |d| Value::String(d.clone()))),
            (IntrospectionTarget::EnumValue(def), IntroFieldOp::EnumValueIsDeprecated) => {
                Ok(Value::Boolean(def.deprecation.is_some()))
            }
            (IntrospectionTarget::EnumValue(def), IntroFieldOp::EnumValueDeprecationReason) => {
                Ok(def
                    .deprecation
                    .as_ref()
                    .and_then(|d| d.reason.as_ref())
                    .map_or(Value::Null, |r| Value::String(r.clone())))
            }

            // ---- __Directive ----
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveName) => {
                Ok(Value::String(def.name.clone()))
            }
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveDescription) => Ok(def
                .description
                .as_ref()
                .map_or(Value::Null, |d| Value::String(d.clone()))),
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveIsRepeatable) => {
                Ok(Value::Boolean(def.is_repeatable))
            }
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveLocations) => {
                Ok(Value::List(
                    def.locations
                        .iter()
                        .map(|loc| Value::Enum(loc.as_str().to_owned()))
                        .collect(),
                ))
            }
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveArgs) => {
                let Some(child_set) = cf.child_plan else {
                    return Err(NullBubble);
                };
                if def.arguments.is_empty() {
                    Ok(Value::List(Vec::new()))
                } else {
                    let cap = if include_deprecated {
                        def.arguments.len()
                    } else {
                        def.arguments
                            .values()
                            .filter(|a| a.deprecation.is_none())
                            .count()
                    };
                    exec_intro_list(
                        ctx,
                        plan,
                        cache,
                        child_set,
                        cf.is_non_null,
                        field_path,
                        cap,
                        def.arguments
                            .values()
                            .filter(|a| include_deprecated || a.deprecation.is_none())
                            .map(IntrospectionTarget::InputValue),
                    )
                }
            }
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveIsDeprecated) => {
                Ok(Value::Boolean(def.deprecation.is_some()))
            }
            (IntrospectionTarget::Directive(def), IntroFieldOp::DirectiveDeprecationReason) => {
                Ok(def
                    .deprecation
                    .as_ref()
                    .and_then(|d| d.reason.as_ref())
                    .map_or(Value::Null, |r| Value::String(r.clone())))
            }

            _ => Ok(Value::Null),
        };

        match field_res {
            Ok(val) => {
                if val.is_null() && cf.is_non_null {
                    let parent_type_name = match target {
                        IntrospectionTarget::Schema => "__Schema",
                        IntrospectionTarget::NamedType(_) | IntrospectionTarget::TypeRef(_) => {
                            "__Type"
                        }
                        IntrospectionTarget::Field(_) => "__Field",
                        IntrospectionTarget::InputValue(_) => "__InputValue",
                        IntrospectionTarget::EnumValue(_) => "__EnumValue",
                        IntrospectionTarget::Directive(_) => "__Directive",
                    };
                    push_non_null_error(
                        ctx,
                        parent_type_name,
                        cf.field_name,
                        cf.span,
                        field_path.to_vec(),
                    );
                    bubbled = true;
                } else if !bubbled {
                    entries.push(cf.response_name, val);
                }
            }
            Err(NullBubble) => bubbled = true,
        }
    }

    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::Object(entries.into_map()))
    }
}

/// Build, memoize, and return a pure `__Type` / `TypeRef` object directly as a
/// single `Arc<[(String, Value)]>` (`SharedSlice`) with no intermediate `Vec`.
fn build_cached_type_object<'a>(
    ctx: &'a ExecCtx<'a>,
    plan: &IntrospectionPlan<'a>,
    cache: &mut TypeRefCache<'a>,
    set_idx: usize,
    target: IntrospectionTarget<'a>,
    path: PathNode<'_, 'a>,
    key: TypeCacheKey<'a>,
) -> Value {
    let fields = &plan.sets[set_idx];
    let entries: Arc<[(String, Value)]> = fields
        .iter()
        .map(|cf| {
            let val = match (target, cf.op) {
                (_, IntroFieldOp::Typename(tname)) => Value::String(tname.to_owned()),
                (IntrospectionTarget::TypeRef(ty), IntroFieldOp::TypeKind) => match ty {
                    TypeRef::List(_) => Value::Enum("LIST".to_owned()),
                    TypeRef::NonNull(_) => Value::Enum("NON_NULL".to_owned()),
                    TypeRef::Named(_) => Value::Null,
                },
                (IntrospectionTarget::TypeRef(ty), IntroFieldOp::TypeOfType) => {
                    if let (TypeRef::List(inner) | TypeRef::NonNull(inner), Some(child_set)) =
                        (ty, cf.child_plan)
                        && let Some(next) = IntrospectionTarget::from_type_ref(ctx.schema, inner)
                    {
                        let field_path = PathNode::Field(&path, cf.response_name);
                        execute_introspection_plan_node(
                            ctx, plan, cache, child_set, next, field_path,
                        )
                        .unwrap_or(Value::Null)
                    } else {
                        Value::Null
                    }
                }
                (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeKind) => {
                    Value::Enum(ty.kind_name().to_owned())
                }
                (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeName) => {
                    Value::String(ty.name().to_owned())
                }
                (IntrospectionTarget::NamedType(ty), IntroFieldOp::TypeDescription) => ty
                    .description()
                    .map_or(Value::Null, |d| Value::String(d.to_owned())),
                (
                    IntrospectionTarget::NamedType(TypeDef::Scalar(s)),
                    IntroFieldOp::TypeSpecifiedByUrl,
                ) => s
                    .specified_by_url
                    .as_ref()
                    .map_or(Value::Null, |u| Value::String(u.clone())),
                (
                    IntrospectionTarget::NamedType(TypeDef::InputObject(io)),
                    IntroFieldOp::TypeIsOneOf,
                ) => Value::Boolean(io.is_one_of),
                _ => Value::Null,
            };
            (cf.response_name.to_owned(), val)
        })
        .collect();
    let len = entries.len();
    debug_assert!(len <= crate::map::INDEX_THRESHOLD);
    #[expect(clippy::cast_possible_truncation)]
    let obj = Value::Object(OrderedMap::from_shared_slice(entries, 0, len as u32));
    if cache.map.capacity() == 0 {
        cache.map.reserve(128);
    }
    cache.map.insert(key, obj.clone());
    obj
}

#[cfg(test)]
mod type_ref_cache_tests {
    use crate::{ExecutionRequest, Schema, execute};

    #[tokio::test]
    async fn introspection_type_ref_cache_handles_aliases_depths_and_dynamic_args() {
        let schema = Schema::from_sdl(
            r"
            type Query {
                a: String!
                b: String!
                c: [String!]!
                d: [[String!]!]!
            }
            ",
        )
        .unwrap();

        let query = r#"
            query($inc: Boolean) {
                __schema { types { name fields(includeDeprecated: $inc) { name type { ...TR } } } }
                qType: __type(name: "Query") {
                    kind name
                    fields {
                        name
                        t: type { k: kind n: name inner: ofType { k: kind n: name inner: ofType { k: kind n: name } } }
                    }
                }
            }
            fragment TR on __Type {
                kind name
                ofType { kind name ofType { kind name ofType { kind name ofType { kind name } } } }
            }
        "#;

        let resp = execute(&schema, ExecutionRequest::new(query)).await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        let data = resp
            .data
            .as_ref()
            .and_then(crate::Value::as_object)
            .unwrap();
        let q_fields = data
            .get("qType")
            .unwrap()
            .as_object()
            .unwrap()
            .get("fields")
            .unwrap()
            .as_list()
            .unwrap();
        assert_eq!(q_fields.len(), 4);
        // `a` and `b` both resolve to NON_NULL -> SCALAR String
        assert_eq!(
            q_fields[0].as_object().unwrap().get("t"),
            q_fields[1].as_object().unwrap().get("t")
        );
        // `d` is NON_NULL(LIST(NON_NULL(LIST(NON_NULL(String))))) — verify full depth
        let schema_types = data
            .get("__schema")
            .unwrap()
            .as_object()
            .unwrap()
            .get("types")
            .unwrap()
            .as_list()
            .unwrap();
        let query_obj = schema_types
            .iter()
            .find(|t| {
                t.as_object().and_then(|o| o.get("name")) == Some(&crate::Value::from("Query"))
            })
            .unwrap()
            .as_object()
            .unwrap();
        let d_type = query_obj
            .get("fields")
            .unwrap()
            .as_list()
            .unwrap()
            .iter()
            .find(|f| f.as_object().and_then(|o| o.get("name")) == Some(&crate::Value::from("d")))
            .unwrap()
            .as_object()
            .unwrap()
            .get("type")
            .unwrap();
        assert_eq!(
            d_type.to_json_string(),
            r#"{"kind":"NON_NULL","name":null,"ofType":{"kind":"LIST","name":null,"ofType":{"kind":"NON_NULL","name":null,"ofType":{"kind":"LIST","name":null,"ofType":{"kind":"NON_NULL","name":null}}}}}"#
        );
    }
}
