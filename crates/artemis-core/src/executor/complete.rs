//! Value, non-null, object, abstract, and list completion steps.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use artemis_parser as ast;

use super::compile::{
    CollectedField, CompiledSelection, LazySharedKeys, LeafKind, OwnedParentMode, SlotHints,
    classify_owned_parent_mode, collect_compiled_fields, has_any_custom_resolver, is_all_leaves,
    precoerce_compiled_args, precompile_object_children, with_sub_selection_sets,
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
    StepResult, ValueInput, any_collected_field_wrapped_for_list,
};
use super::wrapped::{ObjectResult, ResultSlot, WrappedListMeta, execute_list_objects_wrapped};
use crate::coerce::{serialize_leaf_value, serialize_leaf_value_owned};
use crate::dispatch::JoinAll;
use crate::error::{GraphQLError, PathSegment};
use crate::instrumentation::FieldInstrumentationContext;
use crate::local_context::{LocalContext, LocalContextTree, ResolvedValue};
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
            if ctx.is_cancelled() {
                return FieldOutcome::NullBubble;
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

            if ctx.is_cancelled() {
                return FieldOutcome::NullBubble;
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
                            Some(&compiled.shared_keys),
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
    shared_keys: Option<&'c LazySharedKeys>,
    mode: OwnedParentMode,
    all_leaves: bool,
    has_custom: bool,
    list_has_field_work: bool,
}

/// Classification of pending work accumulated across a list or stream batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DetachedWorkShape {
    /// No pending futures at all (all items completed synchronously).
    SyncOnly,
    /// Only boxed `Pending` item futures (1 or many), zero detached items.
    PendingOnly,
    /// Exactly 1 detached item and zero boxed `Pending` items.
    OneDetached,
    /// Multiple detached items and zero boxed `Pending` items.
    ManyPureDetached,
    /// Both detached item(s) and boxed `Pending` item(s).
    Mixed,
}

/// Dispatch strategy mandated by [`detached_dispatch_strategy`] for a given
/// [`DetachedWorkShape`]. Shared by `complete.rs` and `stream_items.rs` so
/// list and streamed-item execution never diverge on error ordering or wave
/// coalescing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DetachedDispatchStrategy {
    /// Return immediately without boxing or polling.
    Immediate,
    /// Await boxed pending future(s) directly (1 or `JoinAll`).
    AwaitPending,
    /// Two-stage flat detached execution (Stage 1 `fut`/`JoinAll(detached)` ->
    /// cancellation guard -> Stage 2 `complete_detached_field_step` -> Stage 2
    /// `child_fut`/`JoinAll(child_futs)`).
    TwoStageDetached,
    /// Merge detached items (each running Stage 1 -> cancel check -> Stage 2)
    /// and boxed pending items in list-index order into one `JoinAll`.
    MergedIndexOrder,
}

/// Pure dispatch table from [`DetachedWorkShape`] to [`DetachedDispatchStrategy`].
///
/// Mirrored row-for-row by `DispatchStrategy(shape)` in
/// `crates/artemis-core/spec/DetachedListWork.tla`.
#[inline]
pub(super) const fn detached_dispatch_strategy(
    shape: DetachedWorkShape,
) -> DetachedDispatchStrategy {
    match shape {
        DetachedWorkShape::SyncOnly => DetachedDispatchStrategy::Immediate,
        DetachedWorkShape::PendingOnly => DetachedDispatchStrategy::AwaitPending,
        DetachedWorkShape::OneDetached | DetachedWorkShape::ManyPureDetached => {
            DetachedDispatchStrategy::TwoStageDetached
        }
        DetachedWorkShape::Mixed => DetachedDispatchStrategy::MergedIndexOrder,
    }
}

/// Explicit lifecycle phase for two-stage detached item completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DetachedStagePhase {
    /// Awaiting Stage 1 detached resolver future(s).
    AwaitingStage1,
    /// Stage 1 finished without cancellation; running Stage 2
    /// (`complete_detached_field_step`) across resolved detached item(s).
    CompletingStage2,
    /// Stage 2 produced async child future(s) (`child_futs`) to await.
    AwaitingStage2Children,
    /// Completed normally (with optional non-null bubble / `first_failed`).
    Completed,
    /// Aborted cooperatively because `ctx.is_cancelled()` latched before Stage 2
    /// or before awaiting Stage 2 child futures.
    Cancelled,
}

/// Events driving [`detached_stage_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DetachedStageEvent {
    /// Stage 1 detached future(s) resolved while `ctx.is_cancelled() == false`.
    Stage1Resolved,
    /// Cooperative cancellation (`ctx.is_cancelled() == true`) was observed at a
    /// stage boundary or before an item's Stage 2 step.
    CancelledObserved,
    /// Every Stage 2 `complete_detached_field_step` finished synchronously
    /// (zero `child_futs`) while `ctx.is_cancelled() == false`.
    Stage2AllSync,
    /// Stage 2 spawned pending `child_futs` while `ctx.is_cancelled() == false`.
    Stage2HasChildren,
    /// Stage 2 `child_futs` resolved while `ctx.is_cancelled() == false`.
    Stage2ChildrenResolved,
}

/// Exact next action mandated by [`detached_stage_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DetachedStageAction {
    /// Proceed to Stage 2 (`complete_detached_field_step`).
    RunStage2Step,
    /// Proceed to Stage 2 child await (`child_fut.await` or `JoinAll(child_futs)`).
    AwaitChildren,
    /// Finalize list / stream batch results.
    FinalizeOk,
    /// Abort immediately without executing further Stage 2 work or child futures.
    AbortCancelled,
    /// Invalid `(DetachedStagePhase, DetachedStageEvent)` transition.
    Invalid,
}

/// Pure transition table for two-stage detached list / stream-item execution.
///
/// Mirrored row-for-row across all 25 `(DetachedStagePhase, DetachedStageEvent)`
/// pairs by `StageTransition(phase, ev)` in
/// `crates/artemis-core/spec/DetachedListWork.tla`.
#[inline]
#[expect(clippy::match_same_arms)]
pub(super) const fn detached_stage_transition(
    phase: DetachedStagePhase,
    event: DetachedStageEvent,
) -> (DetachedStagePhase, DetachedStageAction) {
    match (phase, event) {
        (DetachedStagePhase::AwaitingStage1, DetachedStageEvent::Stage1Resolved) => (
            DetachedStagePhase::CompletingStage2,
            DetachedStageAction::RunStage2Step,
        ),
        (DetachedStagePhase::AwaitingStage1, DetachedStageEvent::CancelledObserved) => (
            DetachedStagePhase::Cancelled,
            DetachedStageAction::AbortCancelled,
        ),
        (DetachedStagePhase::AwaitingStage1, _) => (
            DetachedStagePhase::AwaitingStage1,
            DetachedStageAction::Invalid,
        ),

        (DetachedStagePhase::CompletingStage2, DetachedStageEvent::CancelledObserved) => (
            DetachedStagePhase::Cancelled,
            DetachedStageAction::AbortCancelled,
        ),
        (DetachedStagePhase::CompletingStage2, DetachedStageEvent::Stage2AllSync) => (
            DetachedStagePhase::Completed,
            DetachedStageAction::FinalizeOk,
        ),
        (DetachedStagePhase::CompletingStage2, DetachedStageEvent::Stage2HasChildren) => (
            DetachedStagePhase::AwaitingStage2Children,
            DetachedStageAction::AwaitChildren,
        ),
        (DetachedStagePhase::CompletingStage2, _) => (
            DetachedStagePhase::CompletingStage2,
            DetachedStageAction::Invalid,
        ),

        (DetachedStagePhase::AwaitingStage2Children, DetachedStageEvent::CancelledObserved) => (
            DetachedStagePhase::Cancelled,
            DetachedStageAction::AbortCancelled,
        ),
        (
            DetachedStagePhase::AwaitingStage2Children,
            DetachedStageEvent::Stage2ChildrenResolved,
        ) => (
            DetachedStagePhase::Completed,
            DetachedStageAction::FinalizeOk,
        ),
        (DetachedStagePhase::AwaitingStage2Children, _) => (
            DetachedStagePhase::AwaitingStage2Children,
            DetachedStageAction::Invalid,
        ),

        (DetachedStagePhase::Completed, _) => {
            (DetachedStagePhase::Completed, DetachedStageAction::Invalid)
        }
        (DetachedStagePhase::Cancelled, _) => {
            (DetachedStagePhase::Cancelled, DetachedStageAction::Invalid)
        }
    }
}

/// Terminal outcome of [`run_pure_detached_items`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DetachedBatchOutcome {
    Completed,
    Cancelled,
}

/// Hot per-item poll slot (24 bytes: 16-byte fat pointer + discriminant) kept
/// separate from [`PendingListDetached`] so Poll 1 scans a compact array without
/// pulling cold metadata into cache.
pub(super) enum DetachedFutSlot<'a> {
    /// Awaiting Stage 1 (`BoxFuture<Result<ResolvedValue, FieldError>>`).
    Stage1(BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>),
    /// Stage 1 resolved and Stage 2 (`complete_detached_field_step`) yielded
    /// an async child completion future.
    Stage2(BoxFuture<'a, Result<Value, NullBubble>>),
    /// Item finished (synchronously in Stage 2 or after Stage 2 child resolved).
    Done,
}

/// Dynamic future type for an async list item completion.
pub(super) type ItemOutcomeFut<'a> =
    dyn std::future::Future<Output = Result<Value, NullBubble>> + Send + 'a;

/// Pending detached + boxed work accumulated while completing a list of objects.
struct DetachedListWork<'a> {
    items: Vec<Value>,
    bubbled: bool,
    item_non_null: bool,
    detached_futs: Vec<DetachedFutSlot<'a>>,
    detached_meta: Vec<PendingListDetached<'a>>,
    pending_slots: Vec<usize>,
    pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>>,
}

impl DetachedListWork<'_> {
    #[inline]
    fn shape(&self) -> DetachedWorkShape {
        match (self.detached_futs.len(), self.pending_futs.is_empty()) {
            (0, true) => DetachedWorkShape::SyncOnly,
            (0, false) => DetachedWorkShape::PendingOnly,
            (1, true) => DetachedWorkShape::OneDetached,
            (_, true) => DetachedWorkShape::ManyPureDetached,
            (_, false) => DetachedWorkShape::Mixed,
        }
    }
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

        // Fast path: list of Scalar or Enum items (`[String!]!`, `[Int]`, `[Float!]!`,
        // `[MyEnum!]!`) — classify `LeafKind` once, validate owned `Vec<Value>` in place
        // without allocating a second `Vec`, and amortize cancellation checks.
        if matches!(item_type_def, TypeDef::Scalar(_) | TypeDef::Enum(_)) {
            return complete_leaf_list_step(ctx, meta, item_type_def, path, result);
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
    let owned_shared_keys;
    let (collected, shared_keys, mode, all_leaves, has_custom) =
        if let Some(compiled) = meta.precompiled_children {
            (
                compiled.fields.as_ref(),
                Some(&compiled.shared_keys),
                compiled.mode,
                compiled.all_leaves,
                compiled.has_custom,
            )
        } else {
            let mut c = with_sub_selection_sets(meta.field_nodes, |sub_sets| {
                collect_compiled_fields(ctx, item_obj, sub_sets)
            });
            if len > 1 {
                precoerce_compiled_args(ctx, &mut c);
            }
            precompile_object_children(ctx, &mut c, 8);
            let mode = classify_owned_parent_mode(&c, ctx.has_field_hooks);
            let all_leaves = is_all_leaves(&c);
            let has_custom = has_any_custom_resolver(&c);
            owned_shared_keys = (len > 1).then(|| LazySharedKeys::for_fields(&c));
            owned_collected = c;
            (
                owned_collected.as_slice(),
                owned_shared_keys.as_ref(),
                mode,
                all_leaves,
                has_custom,
            )
        };

    let items_slice = match result.as_ref() {
        Value::List(items) => items.as_slice(),
        _ => unreachable!(),
    };
    let any_wrapped = any_collected_field_wrapped_for_list(
        ctx,
        item_obj,
        collected,
        path.field_depth() + 1,
        items_slice,
    );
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
            shared_keys,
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
    let mut list_active_buf = if len > 1 && (has_custom || list_has_field_work) {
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
        shared_keys,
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
                    plan.shared_keys,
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
                plan.shared_keys,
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
    let mut detached_futs: Vec<DetachedFutSlot<'a>> = Vec::new();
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
                    plan.shared_keys,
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
                    plan.shared_keys,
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
                plan.shared_keys,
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
                object,
                slot,
                pending,
            } => {
                if detached_futs.is_empty() && len > 1 {
                    detached_futs.reserve(len - idx);
                    detached_meta.reserve(len - idx);
                }
                let (fut, meta_entry) = PendingListDetached::from_parts(idx, object, slot, pending);
                detached_futs.push(DetachedFutSlot::Stage1(fut));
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
                plan.shared_keys,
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

/// Fast-path list completion for lists of scalars or enums (`[String!]!`,
/// `[Int]`, `[Float!]!`, `[Enum!]!`): classifies [`LeafKind`] once outside the
/// loop and validates owned `Vec<Value>` buffers in place with zero extra
/// allocations on valid inputs.
fn complete_leaf_list_step<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: ListFieldMeta<'a, '_>,
    item_type_def: &'a TypeDef,
    path: &mut ExecPath<'_, '_, 'a>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let item_non_null = meta.item_non_null;
    let leaf_kind = LeafKind::from_type_def(Some(item_type_def));
    let mut bubbled = false;

    match result {
        ValueInput::Owned(Value::List(mut items)) => {
            for (idx, item) in items.iter_mut().enumerate() {
                if idx.trailing_zeros() >= 6 && ctx.is_cancelled() {
                    return StepResult::Ready(Err(NullBubble));
                }
                if item.is_null() {
                    if item_non_null {
                        let err_path = path.with_index(idx, |p| p.to_vec());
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
                if is_valid_leaf_fast(leaf_kind, item) {
                    continue;
                }
                let raw = std::mem::replace(item, Value::Null);
                match serialize_leaf_value_owned(item_type_def, raw) {
                    Ok(coerced) => *item = coerced,
                    Err(err) => {
                        let err_path = path.with_index(idx, |p| p.to_vec());
                        let gql_err = err
                            .into_graphql_error(ctx.location(meta.field_nodes[0].span), err_path);
                        ctx.push_error(gql_err);
                        if item_non_null {
                            bubbled = true;
                        }
                    }
                }
            }
            if bubbled {
                StepResult::Ready(Err(NullBubble))
            } else {
                StepResult::Ready(Ok(Value::List(items)))
            }
        }
        ValueInput::Borrowed(Value::List(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for (idx, item) in items.iter().enumerate() {
                if idx.trailing_zeros() >= 6 && ctx.is_cancelled() {
                    return StepResult::Ready(Err(NullBubble));
                }
                if item.is_null() {
                    if item_non_null {
                        let err_path = path.with_index(idx, |p| p.to_vec());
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
                if is_valid_leaf_fast(leaf_kind, item) {
                    out.push(item.clone());
                    continue;
                }
                match serialize_leaf_value(item_type_def, item) {
                    Ok(coerced) => out.push(coerced),
                    Err(err) => {
                        let err_path = path.with_index(idx, |p| p.to_vec());
                        let gql_err = err
                            .into_graphql_error(ctx.location(meta.field_nodes[0].span), err_path);
                        ctx.push_error(gql_err);
                        if item_non_null {
                            bubbled = true;
                        }
                        out.push(Value::Null);
                    }
                }
            }
            if bubbled {
                StepResult::Ready(Err(NullBubble))
            } else {
                StepResult::Ready(Ok(Value::List(out)))
            }
        }
        _ => unreachable!(),
    }
}

/// General list completion (nested lists and fallback cases).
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
    shared_keys: Option<LazySharedKeys>,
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

#[expect(clippy::too_many_arguments)]
fn resolve_abstract_list_member<'a>(
    ctx: &'a ExecCtx<'a>,
    abstract_type_name: &'a str,
    meta: ListFieldMeta<'a, '_>,
    item_path: &ExecPath<'_, '_, 'a>,
    val_ref: &Value,
    list_len: usize,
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
    if list_len > 1 {
        precoerce_compiled_args(ctx, &mut collected);
    }
    precompile_object_children(ctx, &mut collected, 8);
    let mode = classify_owned_parent_mode(&collected, ctx.has_field_hooks);
    let all_leaves = is_all_leaves(&collected);
    let has_custom = has_any_custom_resolver(&collected);
    let shared_keys = (list_len > 1).then(|| LazySharedKeys::for_fields(&collected));
    let hints = SlotHints::new(collected.len());
    let idx = cache.len();
    cache.push(CompiledAbstractMember {
        object_type: concrete_obj,
        collected,
        shared_keys,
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
                if ctx.is_cancelled() {
                    return StepResult::Ready(Err(NullBubble));
                }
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
                            len,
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
                            member.shared_keys.as_ref(),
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
                            member.shared_keys.as_ref(),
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
                if ctx.is_cancelled() {
                    return StepResult::Ready(Err(NullBubble));
                }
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
                            len,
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
                            member.shared_keys.as_ref(),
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
                            member.shared_keys.as_ref(),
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
#[expect(clippy::too_many_lines)]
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
                    plan.shared_keys,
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
                    plan.shared_keys,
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
                plan.shared_keys,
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
    let mut detached_futs: Vec<DetachedFutSlot<'a>> = Vec::new();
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
                            plan.shared_keys,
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
                            plan.shared_keys,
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
                    plan.shared_keys,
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
                    object,
                    slot,
                    pending,
                } => {
                    if detached_futs.is_empty() && len > 1 {
                        detached_futs.reserve(len - idx);
                        detached_meta.reserve(len - idx);
                    }
                    let (fut, meta_entry) =
                        PendingListDetached::from_parts(out.len(), object, slot, pending);
                    out.push(Value::Null);
                    detached_futs.push(DetachedFutSlot::Stage1(fut));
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
                plan.shared_keys,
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

/// Apply a resolved detached field outcome to its parent item object.
///
/// [`ObjectResult::Bubbled`] and [`ResultSlot::Discarded`] make out-of-bounds
/// sentinel indexing unrepresentable.
#[inline]
pub(super) fn finish_detached_item_object(
    mut object: ObjectResult,
    slot: ResultSlot,
    outcome: Result<Value, NullBubble>,
) -> Result<Value, NullBubble> {
    match outcome {
        Ok(val) => {
            object.set_slot(slot, val);
            object.into_object_result()
        }
        Err(NullBubble) => Err(NullBubble),
    }
}

/// Run a single detached item through its explicit two-stage lifecycle
/// (`AwaitingStage1 -> CompletingStage2 -> AwaitingStage2Children -> Completed | Cancelled`),
/// driven by [`detached_stage_transition`].
pub(super) async fn run_single_detached_item<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: PendingListDetached<'a>,
    fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
) -> Result<Value, NullBubble> {
    let mut phase = DetachedStagePhase::AwaitingStage1;
    let res = fut.await;

    let stage1_ev = if ctx.is_cancelled() {
        DetachedStageEvent::CancelledObserved
    } else {
        DetachedStageEvent::Stage1Resolved
    };
    let (next_phase, action) = detached_stage_transition(phase, stage1_ev);
    phase = next_phase;
    match action {
        DetachedStageAction::RunStage2Step => {}
        DetachedStageAction::AbortCancelled => return Err(NullBubble),
        DetachedStageAction::AwaitChildren
        | DetachedStageAction::FinalizeOk
        | DetachedStageAction::Invalid => {
            unreachable!("AwaitingStage1 only yields RunStage2Step or AbortCancelled");
        }
    }

    let mut path_buf: Option<ActivePathBuf<'a>> = None;
    let step = complete_detached_field_step(ctx, &meta, res, &mut path_buf);
    drop(path_buf);

    let outcome = match step {
        StepResult::Ready(o) => {
            let ev = if ctx.is_cancelled() {
                DetachedStageEvent::CancelledObserved
            } else {
                DetachedStageEvent::Stage2AllSync
            };
            let (_next_phase, action) = detached_stage_transition(phase, ev);
            match action {
                DetachedStageAction::FinalizeOk => o,
                DetachedStageAction::AbortCancelled => return Err(NullBubble),
                DetachedStageAction::RunStage2Step
                | DetachedStageAction::AwaitChildren
                | DetachedStageAction::Invalid => {
                    unreachable!("CompletingStage2/Ready only yields FinalizeOk or AbortCancelled");
                }
            }
        }
        StepResult::Pending(child_fut) => {
            let ev = if ctx.is_cancelled() {
                DetachedStageEvent::CancelledObserved
            } else {
                DetachedStageEvent::Stage2HasChildren
            };
            let (next_phase, action) = detached_stage_transition(phase, ev);
            phase = next_phase;
            match action {
                DetachedStageAction::AwaitChildren => {}
                DetachedStageAction::AbortCancelled => return Err(NullBubble),
                DetachedStageAction::RunStage2Step
                | DetachedStageAction::FinalizeOk
                | DetachedStageAction::Invalid => {
                    unreachable!(
                        "CompletingStage2/Pending only yields AwaitChildren or AbortCancelled"
                    );
                }
            }
            let child_res = child_fut.await;
            let done_ev = if ctx.is_cancelled() {
                DetachedStageEvent::CancelledObserved
            } else {
                DetachedStageEvent::Stage2ChildrenResolved
            };
            let (_final_phase, action) = detached_stage_transition(phase, done_ev);
            match action {
                DetachedStageAction::FinalizeOk => child_res,
                DetachedStageAction::AbortCancelled => return Err(NullBubble),
                DetachedStageAction::RunStage2Step
                | DetachedStageAction::AwaitChildren
                | DetachedStageAction::Invalid => {
                    unreachable!("AwaitingStage2Children only yields FinalizeOk or AbortCancelled");
                }
            }
        }
    };

    finish_detached_item_object(meta.object, meta.slot, outcome)
}

/// Explicit future state for [`PureDetachedFuture`].
enum PureDetachedFutureState<'a, F> {
    /// One or more items are still in `Stage1` or `Stage2`.
    Polling {
        futs: Vec<DetachedFutSlot<'a>>,
        meta: Vec<PendingListDetached<'a>>,
        remaining: usize,
        on_item: F,
    },
    /// Terminal state: all items completed, cancelled, or unwound.
    Done,
}

/// Unboxed concurrent driver for pure-detached list / stream items.
///
/// Keeps hot poll slots (`Vec<DetachedFutSlot>`, 24 B/item) separate from cold
/// metadata (`Vec<PendingListDetached>`) while advancing each item's
/// `Stage1 -> cancel check -> Stage2 -> Stage2 child` immediately when its own
/// Stage 1 future resolves. Matches `JoinAll` of per-item boxed futures on
/// error order, sibling interleaving, and Stage-2 scheduling with zero
/// per-item wrapper boxes and zero Stage-2 child Vec allocations.
struct PureDetachedFuture<'a, F> {
    ctx: &'a ExecCtx<'a>,
    state: PureDetachedFutureState<'a, F>,
}

impl<F> Unpin for PureDetachedFuture<'_, F> {}

impl<'a, F> Future for PureDetachedFuture<'a, F>
where
    F: FnMut(usize, Result<Value, NullBubble>),
{
    type Output = DetachedBatchOutcome;

    #[deny(clippy::wildcard_enum_match_arm)]
    #[expect(clippy::too_many_lines)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let ctx = this.ctx;
        // Move `Polling` out before polling children so cancellation or unwind
        // leaves `Done` and drops all remaining sibling futures immediately.
        let mut state = std::mem::replace(&mut this.state, PureDetachedFutureState::Done);
        match &mut state {
            PureDetachedFutureState::Done => {
                panic!("PureDetachedFuture polled after completion")
            }
            PureDetachedFutureState::Polling {
                futs,
                meta,
                remaining,
                on_item,
            } => {
                if ctx.is_cancelled() {
                    return Poll::Ready(DetachedBatchOutcome::Cancelled);
                }
                let mut shared_path_buf: Option<ActivePathBuf<'a>> = None;
                for (slot, item_meta) in futs.iter_mut().zip(meta.iter_mut()) {
                    match slot {
                        DetachedFutSlot::Done => {}
                        DetachedFutSlot::Stage1(fut) => {
                            let Poll::Ready(res) = fut.as_mut().poll(cx) else {
                                continue;
                            };
                            *slot = DetachedFutSlot::Done;
                            let stage1_ev = if ctx.is_cancelled() {
                                DetachedStageEvent::CancelledObserved
                            } else {
                                DetachedStageEvent::Stage1Resolved
                            };
                            let (phase, action) = detached_stage_transition(
                                DetachedStagePhase::AwaitingStage1,
                                stage1_ev,
                            );
                            match action {
                                DetachedStageAction::RunStage2Step => {}
                                DetachedStageAction::AbortCancelled => {
                                    return Poll::Ready(DetachedBatchOutcome::Cancelled);
                                }
                                DetachedStageAction::AwaitChildren
                                | DetachedStageAction::FinalizeOk
                                | DetachedStageAction::Invalid => {
                                    unreachable!(
                                        "AwaitingStage1 only yields RunStage2Step or AbortCancelled"
                                    );
                                }
                            }

                            match complete_detached_field_step(
                                ctx,
                                item_meta,
                                res,
                                &mut shared_path_buf,
                            ) {
                                StepResult::Ready(outcome) => {
                                    let ev = if ctx.is_cancelled() {
                                        DetachedStageEvent::CancelledObserved
                                    } else {
                                        DetachedStageEvent::Stage2AllSync
                                    };
                                    let (_next, action) = detached_stage_transition(phase, ev);
                                    match action {
                                        DetachedStageAction::FinalizeOk => {
                                            let object = item_meta.take_object();
                                            let item_res = finish_detached_item_object(
                                                object,
                                                item_meta.slot,
                                                outcome,
                                            );
                                            on_item(item_meta.list_idx, item_res);
                                            *remaining -= 1;
                                        }
                                        DetachedStageAction::AbortCancelled => {
                                            return Poll::Ready(DetachedBatchOutcome::Cancelled);
                                        }
                                        DetachedStageAction::RunStage2Step
                                        | DetachedStageAction::AwaitChildren
                                        | DetachedStageAction::Invalid => {
                                            unreachable!(
                                                "CompletingStage2/Ready only yields FinalizeOk or AbortCancelled"
                                            );
                                        }
                                    }
                                }
                                StepResult::Pending(mut child_fut) => {
                                    let ev = if ctx.is_cancelled() {
                                        DetachedStageEvent::CancelledObserved
                                    } else {
                                        DetachedStageEvent::Stage2HasChildren
                                    };
                                    let (child_phase, action) =
                                        detached_stage_transition(phase, ev);
                                    match action {
                                        DetachedStageAction::AwaitChildren => {}
                                        DetachedStageAction::AbortCancelled => {
                                            return Poll::Ready(DetachedBatchOutcome::Cancelled);
                                        }
                                        DetachedStageAction::RunStage2Step
                                        | DetachedStageAction::FinalizeOk
                                        | DetachedStageAction::Invalid => {
                                            unreachable!(
                                                "CompletingStage2/Pending only yields AwaitChildren or AbortCancelled"
                                            );
                                        }
                                    }
                                    // Poll the Stage 2 child future in this same poll pass so
                                    // sibling DataLoader keys coalesce in Wave 2 and already-ready
                                    // children finish without an extra poll round-trip.
                                    match child_fut.as_mut().poll(cx) {
                                        Poll::Ready(outcome) => {
                                            let done_ev = if ctx.is_cancelled() {
                                                DetachedStageEvent::CancelledObserved
                                            } else {
                                                DetachedStageEvent::Stage2ChildrenResolved
                                            };
                                            let (_final, action) =
                                                detached_stage_transition(child_phase, done_ev);
                                            match action {
                                                DetachedStageAction::FinalizeOk => {
                                                    let object = item_meta.take_object();
                                                    let item_res = finish_detached_item_object(
                                                        object,
                                                        item_meta.slot,
                                                        outcome,
                                                    );
                                                    on_item(item_meta.list_idx, item_res);
                                                    *remaining -= 1;
                                                }
                                                DetachedStageAction::AbortCancelled => {
                                                    return Poll::Ready(
                                                        DetachedBatchOutcome::Cancelled,
                                                    );
                                                }
                                                DetachedStageAction::RunStage2Step
                                                | DetachedStageAction::AwaitChildren
                                                | DetachedStageAction::Invalid => {
                                                    unreachable!(
                                                        "AwaitingStage2Children only yields FinalizeOk or AbortCancelled"
                                                    );
                                                }
                                            }
                                        }
                                        Poll::Pending => {
                                            *slot = DetachedFutSlot::Stage2(child_fut);
                                        }
                                    }
                                }
                            }
                        }
                        DetachedFutSlot::Stage2(fut) => {
                            let Poll::Ready(outcome) = fut.as_mut().poll(cx) else {
                                continue;
                            };
                            *slot = DetachedFutSlot::Done;
                            let done_ev = if ctx.is_cancelled() {
                                DetachedStageEvent::CancelledObserved
                            } else {
                                DetachedStageEvent::Stage2ChildrenResolved
                            };
                            let (_final, action) = detached_stage_transition(
                                DetachedStagePhase::AwaitingStage2Children,
                                done_ev,
                            );
                            match action {
                                DetachedStageAction::FinalizeOk => {
                                    let object = item_meta.take_object();
                                    let item_res = finish_detached_item_object(
                                        object,
                                        item_meta.slot,
                                        outcome,
                                    );
                                    on_item(item_meta.list_idx, item_res);
                                    *remaining -= 1;
                                }
                                DetachedStageAction::AbortCancelled => {
                                    return Poll::Ready(DetachedBatchOutcome::Cancelled);
                                }
                                DetachedStageAction::RunStage2Step
                                | DetachedStageAction::AwaitChildren
                                | DetachedStageAction::Invalid => {
                                    unreachable!(
                                        "AwaitingStage2Children only yields FinalizeOk or AbortCancelled"
                                    );
                                }
                            }
                        }
                    }
                }

                if *remaining > 0 {
                    this.state = state;
                    return Poll::Pending;
                }
            }
        }
        Poll::Ready(DetachedBatchOutcome::Completed)
    }
}

/// Run a pure-detached batch of items through its explicit per-item two-stage
/// lifecycle (`Stage 1 -> cancel guard -> Stage 2 complete_detached_field_step
/// -> Stage 2 child`), invoking `on_item(list_idx, outcome)` as each item
/// finishes.
pub(super) async fn run_pure_detached_items<'a, F>(
    ctx: &'a ExecCtx<'a>,
    detached_futs: Vec<DetachedFutSlot<'a>>,
    detached_meta: Vec<PendingListDetached<'a>>,
    on_item: F,
) -> DetachedBatchOutcome
where
    F: FnMut(usize, Result<Value, NullBubble>),
{
    debug_assert_eq!(detached_futs.len(), detached_meta.len());
    let remaining = detached_futs.len();
    PureDetachedFuture {
        ctx,
        state: PureDetachedFutureState::Polling {
            futs: detached_futs,
            meta: detached_meta,
            remaining,
            on_item,
        },
    }
    .await
}

/// Merge detached items and multi-pending items into a single list-index-ordered
/// `(slots, futs)` pair so error ordering and Stage-2 `DataLoader` wave
/// coalescing match across `complete.rs` and `stream_items.rs`.
#[cold]
#[inline(never)]
pub(super) fn merge_detached_and_pending_in_index_order<'a>(
    ctx: &'a ExecCtx<'a>,
    detached_futs: Vec<DetachedFutSlot<'a>>,
    detached_meta: Vec<PendingListDetached<'a>>,
    pending_slots: Vec<usize>,
    pending_futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>>,
) -> (Vec<usize>, JoinAll<ItemOutcomeFut<'a>>) {
    let total = detached_futs.len() + pending_futs.len();
    let mut merged_slots = Vec::with_capacity(total);
    let mut merged_futs: JoinAll<ItemOutcomeFut<'a>> = JoinAll::with_capacity(total);

    let mut det_iter = detached_meta.into_iter().zip(detached_futs).peekable();
    let mut pen_iter = pending_slots.into_iter().zip(pending_futs).peekable();

    while det_iter.peek().is_some() || pen_iter.peek().is_some() {
        let take_det = match (det_iter.peek(), pen_iter.peek()) {
            (Some((meta, _)), Some((slot, _))) => meta.list_idx < *slot,
            (Some(_), None) => true,
            (None, _) => false,
        };
        if take_det {
            let (meta, slot) = det_iter.next().expect("peeked Some");
            let DetachedFutSlot::Stage1(fut) = slot else {
                unreachable!(
                    "merge_detached_and_pending_in_index_order only receives Stage1 slots"
                );
            };
            merged_slots.push(meta.list_idx);
            merged_futs.push(Box::pin(run_single_detached_item(ctx, meta, fut)));
        } else {
            let (slot, fut) = pen_iter.next().expect("peeked Some");
            merged_slots.push(slot);
            merged_futs.push(fut);
        }
    }

    (merged_slots, merged_futs)
}

/// Cold fallback for lists that mix 1-detached items with multi-pending items:
/// merges both into a single list-index-ordered [`JoinAll`] so error order and
/// Stage-2 wave coalescing match [`finalize_list_results`] regardless of parent
/// representation.
#[cold]
#[inline(never)]
fn finalize_list_mixed_detached<'a>(
    ctx: &'a ExecCtx<'a>,
    work: DetachedListWork<'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let DetachedListWork {
        mut items,
        mut bubbled,
        item_non_null,
        detached_futs,
        detached_meta,
        pending_slots,
        pending_futs,
    } = work;
    let (merged_slots, merged_futs) = merge_detached_and_pending_in_index_order(
        ctx,
        detached_futs,
        detached_meta,
        pending_slots,
        pending_futs,
    );

    StepResult::Pending(Box::pin(async move {
        let completed = merged_futs.await;
        if ctx.is_cancelled() {
            return Err(NullBubble);
        }
        for (slot, res) in merged_slots.into_iter().zip(completed) {
            match res {
                Ok(val) => items[slot] = val,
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
    }))
}

#[inline(never)]
fn finalize_list_detached<'a>(
    ctx: &'a ExecCtx<'a>,
    work: DetachedListWork<'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match detached_dispatch_strategy(work.shape()) {
        DetachedDispatchStrategy::Immediate => StepResult::Ready(if work.bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::List(work.items))
        }),
        DetachedDispatchStrategy::AwaitPending => finalize_list_results(
            work.items,
            work.bubbled,
            work.item_non_null,
            work.pending_slots,
            work.pending_futs,
        ),
        DetachedDispatchStrategy::MergedIndexOrder => finalize_list_mixed_detached(ctx, work),
        DetachedDispatchStrategy::TwoStageDetached => {
            let DetachedListWork {
                mut items,
                mut bubbled,
                item_non_null,
                detached_futs,
                detached_meta,
                ..
            } = work;
            StepResult::Pending(Box::pin(async move {
                let outcome =
                    run_pure_detached_items(ctx, detached_futs, detached_meta, |list_idx, res| {
                        match res {
                            Ok(val) => items[list_idx] = val,
                            Err(NullBubble) => {
                                if item_non_null {
                                    bubbled = true;
                                }
                            }
                        }
                    })
                    .await;
                match outcome {
                    DetachedBatchOutcome::Cancelled => Err(NullBubble),
                    DetachedBatchOutcome::Completed => {
                        if bubbled {
                            Err(NullBubble)
                        } else {
                            Ok(Value::List(items))
                        }
                    }
                }
            }))
        }
    }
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

#[cfg(test)]
mod tests {
    use super::{
        DetachedDispatchStrategy, DetachedStageAction, DetachedStageEvent, DetachedStagePhase,
        DetachedWorkShape, detached_dispatch_strategy, detached_stage_transition,
        finish_detached_item_object,
    };
    use crate::executor::path::NullBubble;
    use crate::executor::wrapped::{ObjectResult, ResultSlot};
    use crate::map::OrderedMap;
    use crate::value::Value;

    /// Pins every row of `detached_dispatch_strategy` against
    /// `DispatchStrategy(shape)` in `crates/artemis-core/spec/DetachedListWork.tla`.
    #[test]
    fn detached_dispatch_strategy_agrees_with_spec_on_every_shape() {
        let table = [
            (
                DetachedWorkShape::SyncOnly,
                DetachedDispatchStrategy::Immediate,
            ),
            (
                DetachedWorkShape::PendingOnly,
                DetachedDispatchStrategy::AwaitPending,
            ),
            (
                DetachedWorkShape::OneDetached,
                DetachedDispatchStrategy::TwoStageDetached,
            ),
            (
                DetachedWorkShape::ManyPureDetached,
                DetachedDispatchStrategy::TwoStageDetached,
            ),
            (
                DetachedWorkShape::Mixed,
                DetachedDispatchStrategy::MergedIndexOrder,
            ),
        ];
        assert_eq!(table.len(), 5);
        for (shape, expected) in table {
            assert_eq!(
                detached_dispatch_strategy(shape),
                expected,
                "mismatch for shape {shape:?}"
            );
        }
    }

    /// Pins every `(DetachedStagePhase, DetachedStageEvent)` pair (25/25) of
    /// `detached_stage_transition` against `StageTransition(phase, ev)` in
    /// `crates/artemis-core/spec/DetachedListWork.tla`.
    #[test]
    #[expect(clippy::match_same_arms)]
    fn detached_stage_transition_agrees_with_spec_on_every_pair() {
        use DetachedStageAction as A;
        use DetachedStageEvent as E;
        use DetachedStagePhase as P;

        let all_phases = [
            P::AwaitingStage1,
            P::CompletingStage2,
            P::AwaitingStage2Children,
            P::Completed,
            P::Cancelled,
        ];
        let all_events = [
            E::Stage1Resolved,
            E::CancelledObserved,
            E::Stage2AllSync,
            E::Stage2HasChildren,
            E::Stage2ChildrenResolved,
        ];

        let mut checked = 0usize;
        for &phase in &all_phases {
            for &event in &all_events {
                let expected = match (phase, event) {
                    (P::AwaitingStage1, E::Stage1Resolved) => {
                        (P::CompletingStage2, A::RunStage2Step)
                    }
                    (P::AwaitingStage1, E::CancelledObserved) => (P::Cancelled, A::AbortCancelled),
                    (P::AwaitingStage1, _) => (P::AwaitingStage1, A::Invalid),

                    (P::CompletingStage2, E::CancelledObserved) => {
                        (P::Cancelled, A::AbortCancelled)
                    }
                    (P::CompletingStage2, E::Stage2AllSync) => (P::Completed, A::FinalizeOk),
                    (P::CompletingStage2, E::Stage2HasChildren) => {
                        (P::AwaitingStage2Children, A::AwaitChildren)
                    }
                    (P::CompletingStage2, _) => (P::CompletingStage2, A::Invalid),

                    (P::AwaitingStage2Children, E::CancelledObserved) => {
                        (P::Cancelled, A::AbortCancelled)
                    }
                    (P::AwaitingStage2Children, E::Stage2ChildrenResolved) => {
                        (P::Completed, A::FinalizeOk)
                    }
                    (P::AwaitingStage2Children, _) => (P::AwaitingStage2Children, A::Invalid),

                    (P::Completed, _) => (P::Completed, A::Invalid),
                    (P::Cancelled, _) => (P::Cancelled, A::Invalid),
                };
                assert_eq!(
                    detached_stage_transition(phase, event),
                    expected,
                    "mismatch for ({phase:?}, {event:?})"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 25);
    }

    /// Confirms `finish_detached_item_object` safely handles `ObjectResult::Bubbled`
    /// and `ResultSlot::Discarded` without any sentinel indexing.
    #[test]
    fn finish_detached_item_object_guards_discarded_slot() {
        assert!(matches!(
            finish_detached_item_object(
                ObjectResult::Bubbled,
                ResultSlot::Discarded,
                Ok(Value::from("ok")),
            ),
            Err(NullBubble)
        ));
        let mut map = OrderedMap::new();
        map.insert("id".to_owned(), Value::from("1"));
        let Ok(res) = finish_detached_item_object(
            ObjectResult::Building(map),
            ResultSlot::Discarded,
            Ok(Value::from("ignored")),
        ) else {
            panic!("Building with Discarded slot must ignore write without OOB");
        };
        assert_eq!(res.to_json_string(), r#"{"id":"1"}"#);
    }
}
