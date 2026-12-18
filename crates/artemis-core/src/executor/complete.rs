//! Value, non-null, object, abstract, and list completion steps.

use std::sync::Arc;

use artemis_parser as ast;

use super::compile::{
    CollectedField, CompiledSelection, LeafKind, OwnedParentMode, SlotHints,
    classify_owned_parent_mode, collect_compiled_fields, has_any_custom_resolver, is_all_leaves,
    precompile_object_children, with_sub_selection_sets,
};
use super::fields::{
    HybridStep, PendingListDetached, complete_detached_field_step,
    execute_all_leaf_fields_borrowed, execute_all_leaf_fields_typed, execute_all_leaf_map_in_place,
    execute_compiled_fields_borrowed, execute_compiled_fields_borrowed_parallel_raw,
    execute_compiled_fields_hybrid_borrowed_raw, execute_compiled_fields_hybrid_owned_raw,
    execute_compiled_fields_hybrid_typed_raw, execute_compiled_fields_step,
    execute_selection_set_step, is_valid_leaf_fast,
};
use super::path::{
    ActivePathBuf, ExecCtx, ExecPath, FieldNodes, FieldOutcome, InstStates, NullBubble, PathNode,
    StepResult, ValueInput, any_collected_field_wrapped,
};
use super::wrapped::{WrappedListMeta, execute_list_objects_wrapped};
use crate::coerce::{serialize_leaf_value, serialize_leaf_value_owned};
use crate::dispatch::JoinAll;
use crate::error::{GraphQLError, PathSegment};
use crate::instrumentation::FieldInstrumentationContext;
use crate::local_context::{LocalContext, LocalContextTree, ResolvedValue};
use crate::map::OrderedMap;
use crate::resolver::{BoxFuture, SavedPath};
use crate::types::{FieldDef, ObjectType, TypeDef, TypeRef};
use crate::value::Value;

#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn finish_resolved_value_step<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    inst_states: InstStates,
    resolved: Result<(ValueInput<'_>, Option<Box<LocalContextTree>>), crate::error::FieldError>,
) -> StepResult<'a, FieldOutcome> {
    let field_node = cf.nodes.first();
    match resolved {
        Err(field_err) => {
            let err_path = path.to_vec();
            let gql_err = field_err.into_graphql_error(ctx.location(field_node.span), err_path);
            if !matches!(inst_states, InstStates::None) {
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name: cf.response_name,
                    path: &gql_err.path,
                    has_custom_resolver: cf.resolver.is_some(),
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                inst_states.end(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                    Err(&gql_err),
                );
            }
            ctx.push_error(gql_err);
            StepResult::Ready(if field_def.ty.is_non_null() {
                FieldOutcome::NullBubble
            } else {
                FieldOutcome::Value(Value::Null)
            })
        }
        Ok((raw_value, local_tree)) => {
            if !matches!(inst_states, InstStates::None) {
                let p = path.as_cow();
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name: cf.response_name,
                    path: p.as_ref(),
                    has_custom_resolver: cf.resolver.is_some(),
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                inst_states.end(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                    Ok(raw_value.as_ref()),
                );
            }

            // Ultra-fast path for leaf scalars & enums (most fields in any query!).
            if !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                if is_valid_leaf_fast(cf.leaf_kind, raw_value.as_ref()) {
                    return StepResult::Ready(FieldOutcome::Value(match raw_value {
                        ValueInput::Owned(v) => v,
                        ValueInput::Borrowed(v) => v.clone(),
                    }));
                }
                if raw_value.is_null() {
                    if field_def.ty.is_non_null() {
                        push_non_null_error(
                            ctx,
                            &parent_type.name,
                            cf.field_name,
                            field_node.span,
                            path.to_vec(),
                        );
                        return StepResult::Ready(FieldOutcome::NullBubble);
                    }
                    return StepResult::Ready(FieldOutcome::Value(Value::Null));
                }
                let type_def = cf
                    .named_return_type
                    .expect("leaf_kind implies named_return_type");
                let serialized = match raw_value {
                    ValueInput::Owned(v) => serialize_leaf_value_owned(type_def, v),
                    ValueInput::Borrowed(v) => serialize_leaf_value(type_def, v),
                };
                return StepResult::Ready(match serialized {
                    Ok(v) => FieldOutcome::Value(v),
                    Err(err) => {
                        let gql_err =
                            err.into_graphql_error(ctx.location(field_node.span), path.to_vec());
                        ctx.push_error(gql_err);
                        if field_def.ty.is_non_null() {
                            FieldOutcome::NullBubble
                        } else {
                            FieldOutcome::Value(Value::Null)
                        }
                    }
                });
            }

            let precompiled_children = cf.child_selection.as_deref();
            match complete_value_step(
                ctx,
                &field_def.ty,
                &parent_type.name,
                cf.field_name,
                cf.nodes.as_slice(),
                cf.named_return_type,
                precompiled_children,
                path,
                local,
                local_tree,
                raw_value,
            ) {
                StepResult::Ready(Ok(val)) => StepResult::Ready(FieldOutcome::Value(val)),
                StepResult::Ready(Err(NullBubble)) => StepResult::Ready(FieldOutcome::NullBubble),
                StepResult::Pending(fut) => StepResult::Pending(Box::pin(async move {
                    match fut.await {
                        Ok(val) => FieldOutcome::Value(val),
                        Err(NullBubble) => FieldOutcome::NullBubble,
                    }
                })),
            }
        }
    }
}

#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) async fn finish_resolved_saved_async<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    response_name: &'a str,
    field_name: &'a str,
    field_nodes: FieldNodes<'a>,
    named_return_type: Option<&'a TypeDef>,
    precompiled_children: Option<&CompiledSelection<'a>>,
    saved_path: SavedPath<'a>,
    local: &LocalContext,
    inst_states: InstStates,
    resolved: Result<ResolvedValue, crate::error::FieldError>,
) -> FieldOutcome {
    let field_node = field_nodes.first();
    match resolved {
        Err(field_err) => {
            let err_path = saved_path.to_vec();
            let gql_err = field_err.into_graphql_error(ctx.location(field_node.span), err_path);
            if !matches!(inst_states, InstStates::None) {
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name,
                    path: &gql_err.path,
                    has_custom_resolver: true,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                inst_states.end(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                    Err(&gql_err),
                );
            }
            ctx.push_error(gql_err);
            if field_def.ty.is_non_null() {
                FieldOutcome::NullBubble
            } else {
                FieldOutcome::Value(Value::Null)
            }
        }
        Ok(ResolvedValue {
            value: raw_value,
            local_updates: local_tree,
        }) => {
            if !matches!(inst_states, InstStates::None) {
                let path_vec = saved_path.to_vec();
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name,
                    path: &path_vec,
                    has_custom_resolver: true,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                inst_states.end(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                    Ok(&raw_value),
                );
            }

            // Leaf scalar / enum fast path (avoids entering `complete_value_step` & path setup).
            if let Some(type_def @ (TypeDef::Scalar(_) | TypeDef::Enum(_))) = named_return_type {
                if raw_value.is_null() {
                    if field_def.ty.is_non_null() {
                        push_non_null_error(
                            ctx,
                            &parent_type.name,
                            field_name,
                            field_node.span,
                            saved_path.to_vec(),
                        );
                        return FieldOutcome::NullBubble;
                    }
                    return FieldOutcome::Value(Value::Null);
                }
                return match serialize_leaf_value_owned(type_def, raw_value) {
                    Ok(v) => FieldOutcome::Value(v),
                    Err(err) => {
                        let gql_err = err
                            .into_graphql_error(ctx.location(field_node.span), saved_path.to_vec());
                        ctx.push_error(gql_err);
                        if field_def.ty.is_non_null() {
                            FieldOutcome::NullBubble
                        } else {
                            FieldOutcome::Value(Value::Null)
                        }
                    }
                };
            }

            let step = if ctx.has_field_hooks {
                let mut active = ActivePathBuf::from_saved(&saved_path);
                let mut exec_path = ExecPath::Active(&mut active);
                complete_value_step(
                    ctx,
                    &field_def.ty,
                    &parent_type.name,
                    field_name,
                    field_nodes.as_slice(),
                    named_return_type,
                    precompiled_children,
                    &mut exec_path,
                    local,
                    local_tree,
                    ValueInput::Owned(raw_value),
                )
            } else {
                let mut exec_path = ExecPath::Lazy(PathNode::Saved(saved_path.as_slice()));
                complete_value_step(
                    ctx,
                    &field_def.ty,
                    &parent_type.name,
                    field_name,
                    field_nodes.as_slice(),
                    named_return_type,
                    precompiled_children,
                    &mut exec_path,
                    local,
                    local_tree,
                    ValueInput::Owned(raw_value),
                )
            };
            match step {
                StepResult::Ready(Ok(val)) => FieldOutcome::Value(val),
                StepResult::Ready(Err(NullBubble)) => FieldOutcome::NullBubble,
                StepResult::Pending(fut) => match fut.await {
                    Ok(val) => FieldOutcome::Value(val),
                    Err(NullBubble) => FieldOutcome::NullBubble,
                },
            }
        }
    }
}

#[inline]
pub(crate) fn push_non_null_error(
    ctx: &ExecCtx<'_>,
    parent_type_name: &str,
    field_name: &str,
    span: ast::Span,
    path: Vec<PathSegment>,
) {
    let mut err = GraphQLError::new(format!(
        "Cannot return null for non-nullable field {parent_type_name}.{field_name}."
    ))
    .with_path(path);
    if let Some(loc) = ctx.location(span) {
        err = err.with_location(loc);
    }
    ctx.push_error(err);
}

/// GraphQL spec Section 6.4.3 `CompleteValue`.
#[expect(clippy::too_many_arguments)]
pub(super) fn complete_value_step<'a>(
    ctx: &'a ExecCtx<'a>,
    return_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &[&'a ast::Field],
    pre_resolved_named: Option<&'a TypeDef>,
    precompiled_children: Option<&CompiledSelection<'a>>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    local_tree: Option<Box<LocalContextTree>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    if let TypeRef::NonNull(inner) = return_type {
        if result.is_null() {
            push_non_null_error(
                ctx,
                parent_type_name,
                field_name,
                field_nodes[0].span,
                path.to_vec(),
            );
            return StepResult::Ready(Err(NullBubble));
        }
        return complete_non_null_value_step(
            ctx,
            inner,
            parent_type_name,
            field_name,
            field_nodes,
            pre_resolved_named,
            precompiled_children,
            path,
            local,
            local_tree,
            result,
        );
    }

    if result.is_null() {
        return StepResult::Ready(Ok(Value::Null));
    }

    match complete_non_null_value_step(
        ctx,
        return_type,
        parent_type_name,
        field_name,
        field_nodes,
        pre_resolved_named,
        precompiled_children,
        path,
        local,
        local_tree,
        result,
    ) {
        StepResult::Ready(Ok(val)) => StepResult::Ready(Ok(val)),
        StepResult::Ready(Err(NullBubble)) => StepResult::Ready(Ok(Value::Null)),
        StepResult::Pending(fut) => StepResult::Pending(Box::pin(async move {
            match fut.await {
                Ok(val) => Ok(val),
                Err(NullBubble) => Ok(Value::Null),
            }
        })),
    }
}

/// Complete a known-non-null runtime `result` against a nullable `List` or `Named`
/// type. Returns `Err(NullBubble)` when an error occurs (already recorded in `ctx`)
/// or when a non-null child bubbles up.
#[expect(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) fn complete_non_null_value_step<'a>(
    ctx: &'a ExecCtx<'a>,
    return_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &[&'a ast::Field],
    pre_resolved_named: Option<&'a TypeDef>,
    precompiled_children: Option<&CompiledSelection<'a>>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    local_tree: Option<Box<LocalContextTree>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match return_type {
        TypeRef::NonNull(inner) => complete_non_null_value_step(
            ctx,
            inner,
            parent_type_name,
            field_name,
            field_nodes,
            pre_resolved_named,
            precompiled_children,
            path,
            local,
            local_tree,
            result,
        ),
        TypeRef::List(inner) => match local_tree {
            None => complete_list_step(
                ctx,
                ListFieldMeta {
                    inner,
                    parent_type_name,
                    field_name,
                    field_nodes,
                    precompiled_children,
                    local,
                    item_non_null: inner.is_non_null(),
                },
                path,
                None,
                result,
            ),
            Some(tree) => {
                let (next_local, item_locals) = tree.split_for_value(local);
                complete_list_step(
                    ctx,
                    ListFieldMeta {
                        inner,
                        parent_type_name,
                        field_name,
                        field_nodes,
                        precompiled_children,
                        local: &next_local,
                        item_non_null: inner.is_non_null(),
                    },
                    path,
                    item_locals,
                    result,
                )
            }
        },
        TypeRef::Named(type_name) => {
            let type_def = match pre_resolved_named {
                Some(td) => td,
                None => match ctx.schema.type_def(type_name) {
                    Some(td) => td,
                    None => return StepResult::Ready(Ok(Value::Null)),
                },
            };
            match type_def {
                TypeDef::Scalar(_) | TypeDef::Enum(_) => {
                    let serialized = match result {
                        ValueInput::Owned(v) => serialize_leaf_value_owned(type_def, v),
                        ValueInput::Borrowed(v) => serialize_leaf_value(type_def, v),
                    };
                    match serialized {
                        Ok(s) => StepResult::Ready(Ok(s)),
                        Err(err) => {
                            let gql_err = err.into_graphql_error(
                                ctx.location(field_nodes[0].span),
                                path.to_vec(),
                            );
                            ctx.push_error(gql_err);
                            StepResult::Ready(Err(NullBubble))
                        }
                    }
                }
                TypeDef::Object(obj_ty) => {
                    let owned_local = local_tree.map(|tree| tree.split_for_value(local).0);
                    let child_local = owned_local.as_ref().unwrap_or(local);
                    if let Some(compiled) = precompiled_children {
                        execute_compiled_fields_step(
                            ctx,
                            obj_ty,
                            result,
                            &compiled.fields,
                            compiled.mode,
                            compiled.all_leaves,
                            &mut [],
                            path,
                            child_local,
                            false,
                        )
                    } else {
                        with_sub_selection_sets(field_nodes, |sub_sets| {
                            execute_selection_set_step(
                                ctx,
                                obj_ty,
                                result,
                                sub_sets,
                                path,
                                child_local,
                                false,
                            )
                        })
                    }
                }
                TypeDef::Interface(_) | TypeDef::Union(_) => {
                    let concrete_obj = {
                        let val_ref = result.as_ref();
                        let Some(concrete_name) = ctx.resolve_abstract_type(type_name, val_ref)
                        else {
                            let mut err = GraphQLError::new(format!(
                                "Abstract type \"{type_name}\" must resolve to an Object type at runtime for field \"{parent_type_name}.{field_name}\"."
                            ))
                            .with_path(path.to_vec());
                            if let Some(loc) = ctx.location(field_nodes[0].span) {
                                err = err.with_location(loc);
                            }
                            ctx.push_error(err);
                            return StepResult::Ready(Err(NullBubble));
                        };

                        if !ctx.schema.is_possible_type(type_name, &concrete_name) {
                            let mut err = GraphQLError::new(format!(
                                "Runtime Object type \"{concrete_name}\" is not a possible type for \"{type_name}\"."
                            ))
                            .with_path(path.to_vec());
                            if let Some(loc) = ctx.location(field_nodes[0].span) {
                                err = err.with_location(loc);
                            }
                            ctx.push_error(err);
                            return StepResult::Ready(Err(NullBubble));
                        }

                        let Some(concrete_obj) = ctx
                            .schema
                            .type_def(&concrete_name)
                            .and_then(TypeDef::as_object)
                        else {
                            return StepResult::Ready(Ok(Value::Null));
                        };
                        concrete_obj
                    };

                    let owned_local = local_tree.map(|tree| tree.split_for_value(local).0);
                    let child_local = owned_local.as_ref().unwrap_or(local);
                    with_sub_selection_sets(field_nodes, |sub_sets| {
                        execute_selection_set_step(
                            ctx,
                            concrete_obj,
                            result,
                            sub_sets,
                            path,
                            child_local,
                            false,
                        )
                    })
                }
                TypeDef::InputObject(_) => StepResult::Ready(Ok(Value::Null)),
            }
        }
    }
}

/// Borrowed field metadata shared across list completion helpers.
#[derive(Clone, Copy)]
struct ListFieldMeta<'a, 'b> {
    inner: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &'b [&'a ast::Field],
    precompiled_children: Option<&'b CompiledSelection<'a>>,
    local: &'b LocalContext,
    item_non_null: bool,
}

/// Pre-compiled selection metadata for a concrete-object list.
#[derive(Clone, Copy)]
struct ObjectListPlan<'a, 'c> {
    item_obj: &'a ObjectType,
    collected: &'c [CollectedField<'a>],
    mode: OwnedParentMode,
    all_leaves: bool,
    has_custom: bool,
    list_has_field_work: bool,
}

/// Pending detached + boxed work accumulated while completing a list of objects.
struct DetachedListWork<'a> {
    items: Vec<Value>,
    bubbled: bool,
    item_non_null: bool,
    detached_futs: Vec<BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>>,
    detached_meta: Vec<PendingListDetached<'a>>,
    pending_slots: Vec<usize>,
    pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>>,
}

/// Complete a list value, collecting object sub-selection fields ONCE across
/// all elements when the list's item type is a concrete [`ObjectType`].
fn complete_list_step<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: ListFieldMeta<'a, '_>,
    path: &mut ExecPath<'_, '_, 'a>,
    item_locals: Option<Box<[Option<LocalContextTree>]>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let is_list = matches!(result.as_ref(), Value::List(_));
    if !is_list {
        let mut err = GraphQLError::new(format!(
            "Expected Iterable, but did not find one for field \"{}.{}\".",
            meta.parent_type_name, meta.field_name
        ))
        .with_path(path.to_vec());
        if let Some(loc) = ctx.location(meta.field_nodes[0].span) {
            err = err.with_location(loc);
        }
        ctx.push_error(err);
        return StepResult::Ready(Err(NullBubble));
    }

    let len = match result.as_ref() {
        Value::List(items) => items.len(),
        _ => unreachable!(),
    };
    if len == 0 {
        return StepResult::Ready(Ok(Value::List(Vec::new())));
    }

    // Fast path: list of concrete Object items (`[Item]` or `[Item!]`) —
    // reuse precompiled fields when available, or collect & pre-resolve ONCE
    // for all `len` elements.
    let item_nullable_type = meta.inner.nullable_type();
    if let TypeRef::Named(item_type_name) = item_nullable_type
        && let Some(item_type_def) = ctx.schema.type_def(item_type_name)
    {
        if let TypeDef::Object(item_obj) = item_type_def {
            return complete_object_list_step(ctx, meta, item_obj, path, item_locals, result);
        }

        // Fast path: list of Interface or Union items (e.g. federation `[_Entity]!`) —
        // compile and cache each concrete object type's fields once across the list,
        // reuse the owned `Vec<Value>` in place, and lazily promote `ActivePathBuf`
        // if any seen member has a custom resolver.
        if matches!(item_type_def, TypeDef::Interface(_) | TypeDef::Union(_)) {
            return complete_abstract_list_step(
                ctx,
                item_type_name,
                meta,
                path,
                item_locals,
                result,
            );
        }
    }

    complete_general_list_step(ctx, meta, len, path, item_locals, result)
}

#[expect(clippy::too_many_lines)]
fn complete_object_list_step<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: ListFieldMeta<'a, '_>,
    item_obj: &'a ObjectType,
    path: &mut ExecPath<'_, '_, 'a>,
    item_locals: Option<Box<[Option<LocalContextTree>]>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let len = match result.as_ref() {
        Value::List(items) => items.len(),
        _ => unreachable!(),
    };
    let owned_collected;
    let (collected, mode, all_leaves, has_custom): (
        &[CollectedField<'a>],
        OwnedParentMode,
        bool,
        bool,
    ) = if let Some(compiled) = meta.precompiled_children {
        (
            &compiled.fields,
            compiled.mode,
            compiled.all_leaves,
            compiled.has_custom,
        )
    } else {
        let mut c = with_sub_selection_sets(meta.field_nodes, |sub_sets| {
            collect_compiled_fields(ctx, item_obj, sub_sets)
        });
        precompile_object_children(ctx, &mut c, 8);
        let mode = classify_owned_parent_mode(&c, ctx.has_field_hooks);
        let all_leaves = is_all_leaves(&c);
        let has_custom = has_any_custom_resolver(&c);
        owned_collected = c;
        (&owned_collected, mode, all_leaves, has_custom)
    };

    let any_wrapped = any_collected_field_wrapped(ctx, item_obj, collected, path.field_depth() + 1);
    if any_wrapped && len > 1 && collected.len() > 1 {
        return execute_list_objects_wrapped(
            ctx,
            WrappedListMeta {
                item_obj,
                item_non_null: meta.item_non_null,
                parent_type_name: meta.parent_type_name,
                field_name: meta.field_name,
                field_span: meta.field_nodes[0].span,
            },
            collected,
            path,
            meta.local,
            item_locals,
            result,
        );
    }
    let list_has_field_work = ctx.has_field_callbacks || any_wrapped;

    // When multiple list elements invoke custom resolvers, promote a lazy
    // path to a single string-pooled `ActivePathBuf` once before the loop so
    // `rctx.path` borrows zero-alloc across all elements. Conversely, when
    // no custom resolver and no instrumentation exist in this subtree,
    // downgrade an outer `ActivePathBuf` to a zero-overhead lazy path so
    // sibling leaf fields never push/pop strings.
    let mut list_active_buf = if len > 1 && has_custom {
        match path {
            ExecPath::Lazy(node) => Some(ActivePathBuf::from_path_node(*node)),
            ExecPath::Active(_) => None,
        }
    } else {
        None
    };
    let mut loop_path = if let Some(buf) = list_active_buf.as_mut() {
        ExecPath::Active(buf)
    } else if !has_custom && !list_has_field_work {
        match path {
            ExecPath::Lazy(node) => ExecPath::Lazy(*node),
            ExecPath::Active(buf) => ExecPath::Lazy(PathNode::Saved(buf.as_borrowed_slice())),
        }
    } else {
        path.reborrow()
    };

    let mut slot_hints = SlotHints::new(collected.len());
    let hints = slot_hints.as_mut_slice(collected.len());
    let plan = ObjectListPlan {
        item_obj,
        collected,
        mode,
        all_leaves,
        has_custom,
        list_has_field_work,
    };

    // Dedicated tight loops for pure-leaf object lists.
    if matches!(mode, OwnedParentMode::AllDefault) && all_leaves && !list_has_field_work {
        return match result {
            ValueInput::Owned(Value::List(items)) => StepResult::Ready(
                complete_owned_all_leaf_list(ctx, meta, plan, hints, &mut loop_path, items),
            ),
            ValueInput::Borrowed(Value::List(items_slice)) => {
                StepResult::Ready(complete_borrowed_all_leaf_list(
                    ctx,
                    meta,
                    plan,
                    hints,
                    &mut loop_path,
                    items_slice,
                ))
            }
            _ => unreachable!(),
        };
    }

    // Flat list-level async detached field resolution for owned lists of
    // `HybridCustomAndDefault` objects (e.g. DataLoader / async field on
    // every item): avoids allocating one `Box::pin` continuation per item
    // and polls all detached resolver futures in a single `JoinAll`.
    if matches!(mode, OwnedParentMode::HybridCustomAndDefault)
        && !ctx.has_field_hooks
        && !list_has_field_work
        && let ValueInput::Owned(Value::List(items)) = result
    {
        return complete_owned_hybrid_object_list(
            ctx,
            meta,
            plan,
            hints,
            &mut loop_path,
            item_locals,
            items,
        );
    }

    match result {
        ValueInput::Owned(Value::List(items)) => {
            complete_owned_object_list(ctx, meta, plan, hints, &mut loop_path, item_locals, items)
        }
        ValueInput::Borrowed(Value::List(items_slice)) => complete_borrowed_object_list(
            ctx,
            meta,
            plan,
            hints,
            &mut loop_path,
            item_locals,
            items_slice,
        ),
        _ => unreachable!(),
    }
}

/// Dedicated tight loop for owned lists of pure-leaf objects
/// (zero `StepResult` / `FieldOutcome` / `InstStates` / pending-`Vec` overhead).
fn complete_owned_all_leaf_list<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: ListFieldMeta<'a, '_>,
    plan: ObjectListPlan<'a, '_>,
    hints: &mut [usize],
    loop_path: &mut ExecPath<'_, '_, 'a>,
    mut items: Vec<Value>,
) -> Result<Value, NullBubble> {
    let mut bubbled = false;
    let any_alias = plan.collected.iter().any(|cf| cf.is_aliased);
    let has_cancel = ctx.cancellation.is_some();
    for (idx, slot) in items.iter_mut().enumerate() {
        if has_cancel && idx.trailing_zeros() >= 6 && ctx.is_cancelled() {
            return Err(NullBubble);
        }
        if let Value::Typed(parent_arc) = slot {
            let res = loop_path.with_index(idx, |item_path| {
                execute_all_leaf_fields_typed(
                    ctx,
                    plan.item_obj,
                    parent_arc,
                    plan.collected,
                    item_path,
                )
            });
            if let Ok(val) = res {
                *slot = val;
            } else {
                *slot = Value::Null;
                if meta.item_non_null {
                    bubbled = true;
                }
            }
            continue;
        }
        if let Value::Object(parent_map) = slot {
            let item_bubbled = loop_path.with_index(idx, |item_path| {
                execute_all_leaf_map_in_place(
                    ctx,
                    plan.item_obj,
                    parent_map,
                    plan.collected,
                    hints,
                    item_path,
                    any_alias,
                )
            });
            if item_bubbled {
                *slot = Value::Null;
                if meta.item_non_null {
                    bubbled = true;
                }
            }
            continue;
        }
        if slot.is_null() {
            if meta.item_non_null {
                loop_path.with_index(idx, |item_path| {
                    push_non_null_error(
                        ctx,
                        meta.parent_type_name,
                        meta.field_name,
                        meta.field_nodes[0].span,
                        item_path.to_vec(),
                    );
                });
                bubbled = true;
            }
            continue;
        }
        let res = loop_path.with_index(idx, |item_path| {
            match execute_compiled_fields_borrowed(
                ctx,
                plan.item_obj,
                slot,
                plan.collected,
                item_path,
                meta.local,
                false,
            ) {
                StepResult::Ready(r) => r,
                StepResult::Pending(_) => {
                    unreachable!("AllDefault all-leaf objects never suspend")
                }
            }
        });
        if let Ok(val) = res {
            *slot = val;
        } else {
            *slot = Value::Null;
            if meta.item_non_null {
                bubbled = true;
            }
        }
    }
    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::List(items))
    }
}

#[expect(clippy::too_many_lines)]
fn complete_owned_hybrid_object_list<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: ListFieldMeta<'a, '_>,
    plan: ObjectListPlan<'a, '_>,
    hints: &mut [usize],
    loop_path: &mut ExecPath<'_, '_, 'a>,
    mut item_locals: Option<Box<[Option<LocalContextTree>]>>,
    mut items: Vec<Value>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let local = meta.local;
    let len = items.len();
    let mut bubbled = false;
    let mut detached_futs: Vec<BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>> =
        Vec::new();
    let mut detached_meta: Vec<PendingListDetached<'a>> = Vec::new();
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();

    for (idx, slot) in items.iter_mut().enumerate() {
        if ctx.is_cancelled() {
            return StepResult::Ready(Err(NullBubble));
        }
        let item = std::mem::replace(slot, Value::Null);
        let item_local_owned = item_locals
            .as_mut()
            .and_then(|arr| arr.get_mut(idx))
            .and_then(Option::take)
            .map(|tree| tree.split_for_value(local).0);
        let item_local = item_local_owned.as_ref().unwrap_or(local);
        let hybrid = loop_path.with_index(idx, |item_path| {
            if let Value::Typed(parent_arc) = item {
                return execute_compiled_fields_hybrid_typed_raw(
                    ctx,
                    plan.item_obj,
                    parent_arc,
                    plan.collected,
                    item_path,
                    item_local,
                );
            }
            if let Value::Object(parent_map) = item {
                return execute_compiled_fields_hybrid_owned_raw(
                    ctx,
                    plan.item_obj,
                    parent_map,
                    plan.collected,
                    hints,
                    item_path,
                    item_local,
                );
            }
            if item.is_null() {
                if meta.item_non_null {
                    push_non_null_error(
                        ctx,
                        meta.parent_type_name,
                        meta.field_name,
                        meta.field_nodes[0].span,
                        item_path.to_vec(),
                    );
                    return HybridStep::Ready(Err(NullBubble));
                }
                return HybridStep::Ready(Ok(Value::Null));
            }
            execute_compiled_fields_borrowed_parallel_raw(
                ctx,
                plan.item_obj,
                &item,
                plan.collected,
                item_path,
                item_local,
            )
        });
        match hybrid {
            HybridStep::Ready(Ok(val)) => *slot = val,
            HybridStep::Ready(Err(NullBubble)) => {
                if meta.item_non_null {
                    bubbled = true;
                }
            }
            HybridStep::OneDetached {
                result_map,
                bubbled: item_bubbled,
                slot_idx,
                pending,
            } => {
                if detached_futs.is_empty() && len > 1 {
                    detached_futs.reserve(len - idx);
                    detached_meta.reserve(len - idx);
                }
                let (fut, meta_entry) = PendingListDetached::from_parts(
                    idx,
                    result_map,
                    item_bubbled,
                    slot_idx,
                    pending,
                );
                detached_futs.push(fut);
                detached_meta.push(meta_entry);
            }
            HybridStep::Pending(fut) => {
                pending_slots.push(idx);
                pending_futs.push(fut);
            }
        }
    }

    if detached_futs.is_empty() {
        return finalize_list_results(
            items,
            bubbled,
            meta.item_non_null,
            pending_slots,
            pending_futs,
        );
    }

    finalize_list_detached(
        ctx,
        DetachedListWork {
            items,
            bubbled,
            item_non_null: meta.item_non_null,
            detached_futs,
            detached_meta,
            pending_slots,
            pending_futs,
        },
    )
}

fn complete_owned_object_list<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: ListFieldMeta<'a, '_>,
    plan: ObjectListPlan<'a, '_>,
    hints: &mut [usize],
    loop_path: &mut ExecPath<'_, '_, 'a>,
    mut item_locals: Option<Box<[Option<LocalContextTree>]>>,
    mut items: Vec<Value>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let local = meta.local;
    let mut bubbled = false;
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();

    // Reuse the owned `Vec<Value>` in place (zero list buffer allocation).
    for (idx, slot) in items.iter_mut().enumerate() {
        if ctx.is_cancelled() {
            return StepResult::Ready(Err(NullBubble));
        }
        let item = std::mem::replace(slot, Value::Null);
        let item_local_owned = item_locals
            .as_mut()
            .and_then(|arr| arr.get_mut(idx))
            .and_then(Option::take)
            .map(|tree| tree.split_for_value(local).0);
        let item_local = item_local_owned.as_ref().unwrap_or(local);
        let item_step = loop_path.with_index(idx, |item_path| {
            if item.is_null() {
                if meta.item_non_null {
                    push_non_null_error(
                        ctx,
                        meta.parent_type_name,
                        meta.field_name,
                        meta.field_nodes[0].span,
                        item_path.to_vec(),
                    );
                    return StepResult::Ready(Err(NullBubble));
                }
                return StepResult::Ready(Ok(Value::Null));
            }
            execute_compiled_fields_step(
                ctx,
                plan.item_obj,
                ValueInput::Owned(item),
                plan.collected,
                plan.mode,
                plan.all_leaves,
                hints,
                item_path,
                item_local,
                false,
            )
        });

        match item_step {
            StepResult::Ready(Ok(val)) => *slot = val,
            StepResult::Ready(Err(NullBubble)) => {
                if meta.item_non_null {
                    bubbled = true;
                }
            }
            StepResult::Pending(fut) => {
                pending_slots.push(idx);
                pending_futs.push(fut);
            }
        }
    }
    finalize_list_results(
        items,
        bubbled,
        meta.item_non_null,
        pending_slots,
        pending_futs,
    )
}

/// General list completion (scalars, enums, nested lists, interfaces, unions).
fn complete_general_list_step<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: ListFieldMeta<'a, '_>,
    len: usize,
    path: &mut ExecPath<'_, '_, 'a>,
    mut item_locals: Option<Box<[Option<LocalContextTree>]>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let local = meta.local;
    let pre_resolved_item = match meta.inner.nullable_type() {
        TypeRef::Named(tname) => ctx.schema.type_def(tname),
        _ => None,
    };
    let mut out = Vec::with_capacity(len);
    let mut bubbled = false;
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();

    match result {
        ValueInput::Owned(Value::List(items)) => {
            for (idx, item) in items.into_iter().enumerate() {
                if ctx.is_cancelled() {
                    return StepResult::Ready(Err(NullBubble));
                }
                let item_tree = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(idx))
                    .and_then(Option::take)
                    .map(Box::new);
                let item_step = path.with_index(idx, |item_path| {
                    complete_value_step(
                        ctx,
                        meta.inner,
                        meta.parent_type_name,
                        meta.field_name,
                        meta.field_nodes,
                        pre_resolved_item,
                        meta.precompiled_children,
                        item_path,
                        local,
                        item_tree,
                        ValueInput::Owned(item),
                    )
                });
                match item_step {
                    StepResult::Ready(Ok(val)) => out.push(val),
                    StepResult::Ready(Err(NullBubble)) => {
                        bubbled = true;
                        out.push(Value::Null);
                    }
                    StepResult::Pending(fut) => {
                        pending_slots.push(out.len());
                        out.push(Value::Null);
                        pending_futs.push(fut);
                    }
                }
            }
        }
        ValueInput::Borrowed(Value::List(items)) => {
            for (idx, item) in items.iter().enumerate() {
                if ctx.is_cancelled() {
                    return StepResult::Ready(Err(NullBubble));
                }
                let item_tree = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(idx))
                    .and_then(Option::take)
                    .map(Box::new);
                let item_step = path.with_index(idx, |item_path| {
                    complete_value_step(
                        ctx,
                        meta.inner,
                        meta.parent_type_name,
                        meta.field_name,
                        meta.field_nodes,
                        pre_resolved_item,
                        meta.precompiled_children,
                        item_path,
                        local,
                        item_tree,
                        ValueInput::Borrowed(item),
                    )
                });
                match item_step {
                    StepResult::Ready(Ok(val)) => out.push(val),
                    StepResult::Ready(Err(NullBubble)) => {
                        bubbled = true;
                        out.push(Value::Null);
                    }
                    StepResult::Pending(fut) => {
                        pending_slots.push(out.len());
                        out.push(Value::Null);
                        pending_futs.push(fut);
                    }
                }
            }
        }
        _ => unreachable!(),
    }

    finalize_list_results(out, bubbled, true, pending_slots, pending_futs)
}

/// Pre-compiled selection set for one concrete object member of an interface
/// or union list (e.g. federation `[_Entity]!`), built at most once per
/// distinct concrete type in the list.
struct CompiledAbstractMember<'a> {
    object_type: &'a ObjectType,
    collected: Vec<CollectedField<'a>>,
    mode: OwnedParentMode,
    all_leaves: bool,
    has_custom: bool,
    hints: SlotHints,
}

enum AbstractMemberResolution {
    Member(usize),
    Null,
    Error,
}

fn resolve_abstract_list_member<'a>(
    ctx: &'a ExecCtx<'a>,
    abstract_type_name: &'a str,
    meta: ListFieldMeta<'a, '_>,
    item_path: &ExecPath<'_, '_, 'a>,
    val_ref: &Value,
    cache: &mut Vec<CompiledAbstractMember<'a>>,
    last_idx: &mut usize,
) -> AbstractMemberResolution {
    let Some(concrete_name) = ctx.resolve_abstract_type(abstract_type_name, val_ref) else {
        let mut err = GraphQLError::new(format!(
            "Abstract type \"{abstract_type_name}\" must resolve to an Object type at runtime for field \"{}.{}\".",
            meta.parent_type_name, meta.field_name
        ))
        .with_path(item_path.to_vec());
        if let Some(loc) = ctx.location(meta.field_nodes[0].span) {
            err = err.with_location(loc);
        }
        ctx.push_error(err);
        return AbstractMemberResolution::Error;
    };

    if let Some(last) = cache.get(*last_idx)
        && last.object_type.name == concrete_name.as_ref()
    {
        return AbstractMemberResolution::Member(*last_idx);
    }
    if let Some(idx) = cache
        .iter()
        .position(|m| m.object_type.name == concrete_name.as_ref())
    {
        *last_idx = idx;
        return AbstractMemberResolution::Member(idx);
    }

    if !ctx
        .schema
        .is_possible_type(abstract_type_name, &concrete_name)
    {
        let mut err = GraphQLError::new(format!(
            "Runtime Object type \"{concrete_name}\" is not a possible type for \"{abstract_type_name}\"."
        ))
        .with_path(item_path.to_vec());
        if let Some(loc) = ctx.location(meta.field_nodes[0].span) {
            err = err.with_location(loc);
        }
        ctx.push_error(err);
        return AbstractMemberResolution::Error;
    }

    let Some(concrete_obj) = ctx
        .schema
        .type_def(&concrete_name)
        .and_then(TypeDef::as_object)
    else {
        return AbstractMemberResolution::Null;
    };

    let mut collected = with_sub_selection_sets(meta.field_nodes, |sub_sets| {
        collect_compiled_fields(ctx, concrete_obj, sub_sets)
    });
    precompile_object_children(ctx, &mut collected, 8);
    let mode = classify_owned_parent_mode(&collected, ctx.has_field_hooks);
    let all_leaves = is_all_leaves(&collected);
    let has_custom = has_any_custom_resolver(&collected);
    let hints = SlotHints::new(collected.len());
    let idx = cache.len();
    cache.push(CompiledAbstractMember {
        object_type: concrete_obj,
        collected,
        mode,
        all_leaves,
        has_custom,
        hints,
    });
    *last_idx = idx;
    AbstractMemberResolution::Member(idx)
}

#[inline(never)]
#[expect(clippy::too_many_lines)]
fn complete_abstract_list_step<'a>(
    ctx: &'a ExecCtx<'a>,
    abstract_type_name: &'a str,
    meta: ListFieldMeta<'a, '_>,
    path: &mut ExecPath<'_, '_, 'a>,
    mut item_locals: Option<Box<[Option<LocalContextTree>]>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let local = meta.local;
    let mut cache: Vec<CompiledAbstractMember<'a>> = Vec::new();
    let mut last_idx = 0usize;
    let mut list_active_buf: Option<ActivePathBuf<'_>> = None;
    let mut bubbled = false;
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();

    match result {
        ValueInput::Owned(Value::List(mut items)) => {
            let len = items.len();
            for (idx, slot) in items.iter_mut().enumerate() {
                let item = std::mem::replace(slot, Value::Null);
                if item.is_null() {
                    if meta.item_non_null {
                        let err_path = if let Some(buf) = list_active_buf.as_mut() {
                            ExecPath::Active(buf).with_index(idx, |p| p.to_vec())
                        } else {
                            path.with_index(idx, |p| p.to_vec())
                        };
                        push_non_null_error(
                            ctx,
                            meta.parent_type_name,
                            meta.field_name,
                            meta.field_nodes[0].span,
                            err_path,
                        );
                        bubbled = true;
                    }
                    continue;
                }

                let resolved = {
                    let mut p = if let Some(buf) = list_active_buf.as_mut() {
                        ExecPath::Active(buf)
                    } else {
                        path.reborrow()
                    };
                    p.with_index(idx, |item_path| {
                        resolve_abstract_list_member(
                            ctx,
                            abstract_type_name,
                            meta,
                            item_path,
                            &item,
                            &mut cache,
                            &mut last_idx,
                        )
                    })
                };

                let member_idx = match resolved {
                    AbstractMemberResolution::Member(m) => m,
                    AbstractMemberResolution::Null => continue,
                    AbstractMemberResolution::Error => {
                        if meta.item_non_null {
                            bubbled = true;
                        }
                        continue;
                    }
                };

                if len > 1
                    && list_active_buf.is_none()
                    && cache[member_idx].has_custom
                    && let ExecPath::Lazy(node) = *path
                {
                    list_active_buf = Some(ActivePathBuf::from_path_node(node));
                }

                let member = &mut cache[member_idx];
                let n = member.collected.len();
                let hints = member.hints.as_mut_slice(n);
                let item_local_owned = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(idx))
                    .and_then(Option::take)
                    .map(|tree| tree.split_for_value(local).0);
                let item_local = item_local_owned.as_ref().unwrap_or(local);
                let item_step = if let Some(buf) = list_active_buf.as_mut() {
                    ExecPath::Active(buf).with_index(idx, |item_path| {
                        execute_compiled_fields_step(
                            ctx,
                            member.object_type,
                            ValueInput::Owned(item),
                            &member.collected,
                            member.mode,
                            member.all_leaves,
                            hints,
                            item_path,
                            item_local,
                            false,
                        )
                    })
                } else {
                    path.with_index(idx, |item_path| {
                        execute_compiled_fields_step(
                            ctx,
                            member.object_type,
                            ValueInput::Owned(item),
                            &member.collected,
                            member.mode,
                            member.all_leaves,
                            hints,
                            item_path,
                            item_local,
                            false,
                        )
                    })
                };

                match item_step {
                    StepResult::Ready(Ok(val)) => *slot = val,
                    StepResult::Ready(Err(NullBubble)) => {
                        if meta.item_non_null {
                            bubbled = true;
                        }
                    }
                    StepResult::Pending(fut) => {
                        pending_slots.push(idx);
                        pending_futs.push(fut);
                    }
                }
            }
            finalize_list_results(
                items,
                bubbled,
                meta.item_non_null,
                pending_slots,
                pending_futs,
            )
        }
        ValueInput::Borrowed(Value::List(items_slice)) => {
            let len = items_slice.len();
            let mut out = Vec::with_capacity(len);
            for (idx, item) in items_slice.iter().enumerate() {
                if item.is_null() {
                    if meta.item_non_null {
                        let err_path = if let Some(buf) = list_active_buf.as_mut() {
                            ExecPath::Active(buf).with_index(idx, |p| p.to_vec())
                        } else {
                            path.with_index(idx, |p| p.to_vec())
                        };
                        push_non_null_error(
                            ctx,
                            meta.parent_type_name,
                            meta.field_name,
                            meta.field_nodes[0].span,
                            err_path,
                        );
                        bubbled = true;
                    }
                    out.push(Value::Null);
                    continue;
                }

                let resolved = {
                    let mut p = if let Some(buf) = list_active_buf.as_mut() {
                        ExecPath::Active(buf)
                    } else {
                        path.reborrow()
                    };
                    p.with_index(idx, |item_path| {
                        resolve_abstract_list_member(
                            ctx,
                            abstract_type_name,
                            meta,
                            item_path,
                            item,
                            &mut cache,
                            &mut last_idx,
                        )
                    })
                };

                let member_idx = match resolved {
                    AbstractMemberResolution::Member(m) => m,
                    AbstractMemberResolution::Null => {
                        out.push(Value::Null);
                        continue;
                    }
                    AbstractMemberResolution::Error => {
                        if meta.item_non_null {
                            bubbled = true;
                        }
                        out.push(Value::Null);
                        continue;
                    }
                };

                if len > 1
                    && list_active_buf.is_none()
                    && cache[member_idx].has_custom
                    && let ExecPath::Lazy(node) = *path
                {
                    list_active_buf = Some(ActivePathBuf::from_path_node(node));
                }

                let member = &mut cache[member_idx];
                let n = member.collected.len();
                let hints = member.hints.as_mut_slice(n);
                let item_local_owned = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(idx))
                    .and_then(Option::take)
                    .map(|tree| tree.split_for_value(local).0);
                let item_local = item_local_owned.as_ref().unwrap_or(local);
                let item_step = if let Some(buf) = list_active_buf.as_mut() {
                    ExecPath::Active(buf).with_index(idx, |item_path| {
                        execute_compiled_fields_step(
                            ctx,
                            member.object_type,
                            ValueInput::Borrowed(item),
                            &member.collected,
                            member.mode,
                            member.all_leaves,
                            hints,
                            item_path,
                            item_local,
                            false,
                        )
                    })
                } else {
                    path.with_index(idx, |item_path| {
                        execute_compiled_fields_step(
                            ctx,
                            member.object_type,
                            ValueInput::Borrowed(item),
                            &member.collected,
                            member.mode,
                            member.all_leaves,
                            hints,
                            item_path,
                            item_local,
                            false,
                        )
                    })
                };

                match item_step {
                    StepResult::Ready(Ok(val)) => out.push(val),
                    StepResult::Ready(Err(NullBubble)) => {
                        if meta.item_non_null {
                            bubbled = true;
                        }
                        out.push(Value::Null);
                    }
                    StepResult::Pending(fut) => {
                        pending_slots.push(out.len());
                        out.push(Value::Null);
                        pending_futs.push(fut);
                    }
                }
            }
            finalize_list_results(
                out,
                bubbled,
                meta.item_non_null,
                pending_slots,
                pending_futs,
            )
        }
        _ => unreachable!(),
    }
}

#[inline(never)]
fn complete_borrowed_all_leaf_list<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: ListFieldMeta<'a, '_>,
    plan: ObjectListPlan<'a, '_>,
    hints: &mut [usize],
    loop_path: &mut ExecPath<'_, '_, 'a>,
    items_slice: &[Value],
) -> Result<Value, NullBubble> {
    let local = meta.local;
    let mut out = Vec::with_capacity(items_slice.len());
    let mut bubbled = false;
    let any_alias = plan.collected.iter().any(|cf| cf.is_aliased);
    let has_cancel = ctx.cancellation.is_some();
    for (idx, item) in items_slice.iter().enumerate() {
        if has_cancel && idx.trailing_zeros() >= 6 && ctx.is_cancelled() {
            return Err(NullBubble);
        }
        if let Value::Object(parent_map) = item {
            let res = loop_path.with_index(idx, |item_path| {
                execute_all_leaf_fields_borrowed(
                    ctx,
                    plan.item_obj,
                    parent_map,
                    plan.collected,
                    hints,
                    item_path,
                    any_alias,
                )
            });
            if let Ok(val) = res {
                out.push(val);
            } else {
                out.push(Value::Null);
                if meta.item_non_null {
                    bubbled = true;
                }
            }
            continue;
        }
        if let Value::Typed(parent_arc) = item {
            let mut arc_clone = Arc::clone(parent_arc);
            let res = loop_path.with_index(idx, |item_path| {
                execute_all_leaf_fields_typed(
                    ctx,
                    plan.item_obj,
                    &mut arc_clone,
                    plan.collected,
                    item_path,
                )
            });
            if let Ok(val) = res {
                out.push(val);
            } else {
                out.push(Value::Null);
                if meta.item_non_null {
                    bubbled = true;
                }
            }
            continue;
        }
        if item.is_null() {
            if meta.item_non_null {
                loop_path.with_index(idx, |item_path| {
                    push_non_null_error(
                        ctx,
                        meta.parent_type_name,
                        meta.field_name,
                        meta.field_nodes[0].span,
                        item_path.to_vec(),
                    );
                });
                bubbled = true;
            }
            out.push(Value::Null);
            continue;
        }
        let res = loop_path.with_index(idx, |item_path| {
            match execute_compiled_fields_borrowed(
                ctx,
                plan.item_obj,
                item,
                plan.collected,
                item_path,
                local,
                false,
            ) {
                StepResult::Ready(r) => r,
                StepResult::Pending(_) => {
                    unreachable!("AllDefault all-leaf objects never suspend")
                }
            }
        });
        if let Ok(val) = res {
            out.push(val);
        } else {
            out.push(Value::Null);
            if meta.item_non_null {
                bubbled = true;
            }
        }
    }
    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::List(out))
    }
}

#[inline(never)]
#[expect(clippy::too_many_lines)]
fn complete_borrowed_object_list<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: ListFieldMeta<'a, '_>,
    plan: ObjectListPlan<'a, '_>,
    hints: &mut [usize],
    loop_path: &mut ExecPath<'_, '_, 'a>,
    mut item_locals: Option<Box<[Option<LocalContextTree>]>>,
    items_slice: &[Value],
) -> StepResult<'a, Result<Value, NullBubble>> {
    let local = meta.local;
    let use_flat_detached = !ctx.has_field_hooks
        && !plan.list_has_field_work
        && (matches!(plan.mode, OwnedParentMode::HybridCustomAndDefault)
            || (plan.collected.len() > 1 && plan.has_custom));
    let len = items_slice.len();
    let mut out = Vec::with_capacity(len);
    let mut bubbled = false;
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();
    let mut detached_futs: Vec<BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>> =
        Vec::new();
    let mut detached_meta: Vec<PendingListDetached<'a>> = Vec::new();

    for (idx, item) in items_slice.iter().enumerate() {
        if ctx.is_cancelled() {
            return StepResult::Ready(Err(NullBubble));
        }
        let item_local_owned = item_locals
            .as_mut()
            .and_then(|arr| arr.get_mut(idx))
            .and_then(Option::take)
            .map(|tree| tree.split_for_value(local).0);
        let item_local = item_local_owned.as_ref().unwrap_or(local);
        if use_flat_detached && !item.is_null() {
            let hybrid = loop_path.with_index(idx, |item_path| {
                if matches!(plan.mode, OwnedParentMode::HybridCustomAndDefault) {
                    if let Value::Object(parent_map) = item {
                        return execute_compiled_fields_hybrid_borrowed_raw(
                            ctx,
                            plan.item_obj,
                            item,
                            parent_map,
                            plan.collected,
                            hints,
                            item_path,
                            item_local,
                        );
                    }
                    if let Value::Typed(parent_arc) = item {
                        return execute_compiled_fields_hybrid_typed_raw(
                            ctx,
                            plan.item_obj,
                            Arc::clone(parent_arc),
                            plan.collected,
                            item_path,
                            item_local,
                        );
                    }
                }
                execute_compiled_fields_borrowed_parallel_raw(
                    ctx,
                    plan.item_obj,
                    item,
                    plan.collected,
                    item_path,
                    item_local,
                )
            });
            match hybrid {
                HybridStep::Ready(Ok(val)) => out.push(val),
                HybridStep::Ready(Err(NullBubble)) => {
                    if meta.item_non_null {
                        bubbled = true;
                    }
                    out.push(Value::Null);
                }
                HybridStep::OneDetached {
                    result_map,
                    bubbled: item_bubbled,
                    slot_idx,
                    pending,
                } => {
                    if detached_futs.is_empty() && len > 1 {
                        detached_futs.reserve(len - idx);
                        detached_meta.reserve(len - idx);
                    }
                    let (fut, meta_entry) = PendingListDetached::from_parts(
                        out.len(),
                        result_map,
                        item_bubbled,
                        slot_idx,
                        pending,
                    );
                    out.push(Value::Null);
                    detached_futs.push(fut);
                    detached_meta.push(meta_entry);
                }
                HybridStep::Pending(fut) => {
                    pending_slots.push(out.len());
                    out.push(Value::Null);
                    pending_futs.push(fut);
                }
            }
            continue;
        }
        let item_step = loop_path.with_index(idx, |item_path| {
            if item.is_null() {
                if meta.item_non_null {
                    push_non_null_error(
                        ctx,
                        meta.parent_type_name,
                        meta.field_name,
                        meta.field_nodes[0].span,
                        item_path.to_vec(),
                    );
                    return StepResult::Ready(Err(NullBubble));
                }
                return StepResult::Ready(Ok(Value::Null));
            }
            execute_compiled_fields_step(
                ctx,
                plan.item_obj,
                ValueInput::Borrowed(item),
                plan.collected,
                plan.mode,
                plan.all_leaves,
                hints,
                item_path,
                item_local,
                false,
            )
        });

        match item_step {
            StepResult::Ready(Ok(val)) => out.push(val),
            StepResult::Ready(Err(NullBubble)) => {
                if meta.item_non_null {
                    bubbled = true;
                }
                out.push(Value::Null);
            }
            StepResult::Pending(fut) => {
                pending_slots.push(out.len());
                out.push(Value::Null);
                pending_futs.push(fut);
            }
        }
    }
    if !detached_futs.is_empty() {
        return finalize_list_detached(
            ctx,
            DetachedListWork {
                items: out,
                bubbled,
                item_non_null: meta.item_non_null,
                detached_futs,
                detached_meta,
                pending_slots,
                pending_futs,
            },
        );
    }
    finalize_list_results(
        out,
        bubbled,
        meta.item_non_null,
        pending_slots,
        pending_futs,
    )
}

/// Cold fallback for lists that mix 1-detached items with multi-pending items:
/// merges both into a single list-index-ordered [`JoinAll`] so error order
/// matches [`finalize_list_results`] regardless of parent representation.
#[cold]
#[inline(never)]
fn finalize_list_mixed_detached<'a>(
    ctx: &'a ExecCtx<'a>,
    work: DetachedListWork<'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let DetachedListWork {
        items,
        bubbled,
        item_non_null,
        detached_futs,
        detached_meta,
        pending_slots,
        pending_futs,
    } = work;
    let total = detached_futs.len() + pending_futs.len();
    let mut merged_slots = Vec::with_capacity(total);
    let mut merged_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::with_capacity(total);

    let mut det_iter = detached_meta.into_iter().zip(detached_futs).peekable();
    let mut pen_iter = pending_slots.into_iter().zip(pending_futs).peekable();

    while det_iter.peek().is_some() || pen_iter.peek().is_some() {
        let take_det = match (det_iter.peek(), pen_iter.peek()) {
            (Some((meta, _)), Some((slot, _))) => meta.list_idx < *slot,
            (Some(_), None) => true,
            (None, _) => false,
        };
        if take_det {
            let (mut meta, fut) = det_iter.next().expect("peeked Some");
            merged_slots.push(meta.list_idx);
            merged_futs.push(Box::pin(async move {
                let res = fut.await;
                let mut path_buf: Option<ActivePathBuf<'a>> = None;
                let step = complete_detached_field_step(ctx, &meta, res, &mut path_buf);
                drop(path_buf);
                let outcome = match step {
                    StepResult::Ready(r) => r,
                    StepResult::Pending(child_fut) => child_fut.await,
                };
                match outcome {
                    Ok(val) => {
                        if meta.bubbled {
                            Err(NullBubble)
                        } else {
                            meta.result_map.set_value_at(meta.slot_idx, val);
                            Ok(Value::Object(meta.result_map))
                        }
                    }
                    Err(NullBubble) => Err(NullBubble),
                }
            }));
        } else {
            let (slot, fut) = pen_iter.next().expect("peeked Some");
            merged_slots.push(slot);
            merged_futs.push(fut);
        }
    }

    finalize_list_results(items, bubbled, item_non_null, merged_slots, merged_futs)
}

#[inline(never)]
fn finalize_list_detached<'a>(
    ctx: &'a ExecCtx<'a>,
    work: DetachedListWork<'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    if !work.pending_futs.is_empty() {
        return finalize_list_mixed_detached(ctx, work);
    }
    let DetachedListWork {
        mut items,
        mut bubbled,
        item_non_null,
        mut detached_futs,
        mut detached_meta,
        ..
    } = work;
    StepResult::Pending(Box::pin(async move {
        let resolved = if detached_futs.len() == 1 {
            vec![detached_futs.pop().expect("len == 1").await]
        } else {
            JoinAll::new(detached_futs).await
        };

        let total_detached = detached_meta.len();
        let mut child_meta: Vec<(usize, OrderedMap<String, Value>, bool, usize)> = Vec::new();
        let mut child_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>> = Vec::new();
        let mut shared_path_buf: Option<ActivePathBuf<'a>> = None;

        for (i, (mut meta, res)) in detached_meta.drain(..).zip(resolved).enumerate() {
            match complete_detached_field_step(ctx, &meta, res, &mut shared_path_buf) {
                StepResult::Ready(Ok(val)) => {
                    if meta.bubbled {
                        if item_non_null {
                            bubbled = true;
                        }
                    } else {
                        meta.result_map.set_value_at(meta.slot_idx, val);
                        items[meta.list_idx] = Value::Object(meta.result_map);
                    }
                }
                StepResult::Ready(Err(NullBubble)) => {
                    if item_non_null {
                        bubbled = true;
                    }
                }
                StepResult::Pending(fut) => {
                    if child_futs.is_empty() && total_detached - i > 1 {
                        child_meta.reserve(total_detached - i);
                        child_futs.reserve(total_detached - i);
                    }
                    child_meta.push((meta.list_idx, meta.result_map, meta.bubbled, meta.slot_idx));
                    child_futs.push(fut);
                }
            }
        }
        drop(shared_path_buf);

        if !child_futs.is_empty() {
            let child_outcomes = JoinAll::new(child_futs).await;
            for ((list_idx, mut result_map, item_bubbled, slot_idx), outcome) in
                child_meta.into_iter().zip(child_outcomes)
            {
                match outcome {
                    Ok(val) => {
                        if item_bubbled {
                            if item_non_null {
                                bubbled = true;
                            }
                        } else {
                            result_map.set_value_at(slot_idx, val);
                            items[list_idx] = Value::Object(result_map);
                        }
                    }
                    Err(NullBubble) => {
                        if item_non_null {
                            bubbled = true;
                        }
                    }
                }
            }
        }

        if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::List(items))
        }
    }))
}

#[inline]
pub(super) fn finalize_list_results(
    mut out: Vec<Value>,
    mut bubbled: bool,
    bubble_on_err: bool,
    pending_slots: Vec<usize>,
    mut pending_futs: Vec<BoxFuture<'_, Result<Value, NullBubble>>>,
) -> StepResult<'_, Result<Value, NullBubble>> {
    if pending_futs.is_empty() {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::List(out))
        });
    }

    if pending_futs.len() == 1 {
        let slot = pending_slots[0];
        let fut = pending_futs.pop().expect("len == 1");
        return StepResult::Pending(Box::pin(async move {
            match fut.await {
                Ok(val) => {
                    if bubbled {
                        Err(NullBubble)
                    } else {
                        out[slot] = val;
                        Ok(Value::List(out))
                    }
                }
                Err(NullBubble) => {
                    if bubble_on_err || bubbled {
                        Err(NullBubble)
                    } else {
                        Ok(Value::List(out))
                    }
                }
            }
        }));
    }

    StepResult::Pending(Box::pin(async move {
        let completed = JoinAll::new(pending_futs).await;
        for (slot, res) in pending_slots.into_iter().zip(completed) {
            match res {
                Ok(val) => out[slot] = val,
                Err(NullBubble) => {
                    if bubble_on_err {
                        bubbled = true;
                    }
                }
            }
        }
        if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::List(out))
        }
    }))
}
