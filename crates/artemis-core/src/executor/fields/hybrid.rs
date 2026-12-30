//! Two-phase hybrid execution for objects mixing custom resolvers and default fields.

use std::sync::{Arc, OnceLock};

use super::super::NULL_VALUE;
use super::super::compile::{CollectedField, LeafKind};
use super::super::complete::{
    complete_value_step, finish_resolved_value_step, push_non_null_error,
};
use super::super::path::{
    ActivePathBuf, ExecCtx, ExecPath, FieldOutcome, InstStates, NullBubble, RootFieldLocal,
    StepResult, ValueInput,
};
use super::super::wrapped::{ObjectResult, ResultSlot};
use crate::coerce::serialize_leaf_value_owned;
use crate::local_context::{LocalContext, ResolvedValue};
use crate::map::{OrderedMap, fast_str_eq};
use crate::resolver::{
    BoxFuture, FieldResolver, OwnedFieldNodes, OwnedResolveContext, ResolveContext, ResolveFuture,
    ResolveStep, SavedPath,
};
use crate::types::{ObjectType, TypeDef};
use crate::value::{TypedObject, Value};

use super::all_leaf::{
    TypedAccess, find_entry_with_hint, find_entry_with_hint_ro, finish_leaf_slow,
    is_valid_leaf_fast, push_non_null_error_for_field, reuse_spare_key_in_place,
};
use super::staging::{
    BubbleState, FieldStep, HybridCompactSlot, HybridPhase1, HybridPhase2, HybridStaged,
    ObjectBuilder, PendingDetachedField, PendingFieldsAction, PendingFieldsEvent,
    PendingFieldsPhase, PendingObjectFields, SlotTarget, TakenCustom, field_response_name,
    finalize_pending_object_results, pending_fields_transition, resolve_field_args,
};
use super::{
    CompiledSelection, FieldDef, FieldExecArgs, ObjectExecArgs, PathNode,
    box_borrowed_async_fallback, hybrid_owned_peak_capacity, make_pending_detached_step,
    shared_child_input,
};

/// Hybrid zero-clone execution path when `parent_map` is owned, instrumentation
/// is inactive, and `collected` mixes custom resolvers with unique,
/// argument-free default-resolved fields.
///
/// Phase 1 starts all custom resolvers while `&parent_val` is completely intact.
/// Phase 2 compacts `parent_map`'s existing `Vec` in place for default fields
/// and custom resolver outputs, reusing spare key buffers so neither the `Vec`
/// nor response key `String`s need fresh heap allocations.
pub(in crate::executor) enum HybridStep<'a> {
    Ready(Result<Value, NullBubble>),
    OneDetached {
        object: ObjectResult,
        slot: ResultSlot,
        pending: PendingDetachedField<'a>,
    },
    Pending(BoxFuture<'a, Result<Value, NullBubble>>),
}

pub(in crate::executor) struct PendingListDetached<'a> {
    pub(in crate::executor) list_idx: usize,
    pub(in crate::executor) object: ObjectResult,
    pub(in crate::executor) slot: ResultSlot,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    field_nodes: OwnedFieldNodes<'a>,
    named_return_type: Option<&'a TypeDef>,
    child_selection: Option<Arc<CompiledSelection<'a>>>,
    parent_path: SavedPath<'a, 2>,
    local_context: LocalContext,
}

impl<'a> PendingListDetached<'a> {
    #[inline]
    pub(in crate::executor) fn from_parts(
        list_idx: usize,
        object: ObjectResult,
        slot: ResultSlot,
        pd: PendingDetachedField<'a>,
    ) -> (
        BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
        Self,
    ) {
        (
            pd.fut,
            Self {
                list_idx,
                object,
                slot,
                parent_type: pd.parent_type,
                field_def: pd.field_def,
                field_nodes: pd.field_nodes,
                named_return_type: pd.named_return_type,
                child_selection: pd.child_selection,
                parent_path: pd.parent_path,
                local_context: pd.local_context,
            },
        )
    }

    /// Move out the accumulated [`ObjectResult`], leaving [`ObjectResult::Bubbled`]
    /// in place so accidental reuse can never observe a stale partial map.
    #[inline]
    pub(in crate::executor) fn take_object(&mut self) -> ObjectResult {
        std::mem::replace(&mut self.object, ObjectResult::Bubbled)
    }
}

/// Complete an uninstrumented detached async resolver's result synchronously
/// whenever possible (leaves and sync child objects complete inline without
/// boxing an async continuation).
pub(in crate::executor) fn complete_detached_field_step<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: &PendingListDetached<'a>,
    resolved: Result<ResolvedValue, crate::error::FieldError>,
    shared_path_buf: &mut Option<ActivePathBuf<'a>>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let field_node = meta.field_nodes.first();
    let response_name = field_response_name(&meta.field_nodes);
    let field_name = &meta.field_def.name;
    match resolved {
        Err(field_err) => {
            let gql_err = field_err.into_graphql_error(
                ctx.location(field_node.span),
                meta.parent_path.to_vec_with_trailing_field(response_name),
            );
            ctx.push_error(gql_err);
            StepResult::Ready(if meta.field_def.ty.is_non_null() {
                Err(NullBubble)
            } else {
                Ok(Value::Null)
            })
        }
        Ok(ResolvedValue {
            value: raw_value,
            local_updates: local_tree,
        }) => {
            if let Some(type_def @ (TypeDef::Scalar(_) | TypeDef::Enum(_))) = meta.named_return_type
            {
                if raw_value.is_null() {
                    if meta.field_def.ty.is_non_null() {
                        push_non_null_error(
                            ctx,
                            &meta.parent_type.name,
                            field_name,
                            field_node.span,
                            meta.parent_path.to_vec_with_trailing_field(response_name),
                        );
                        return StepResult::Ready(Err(NullBubble));
                    }
                    return StepResult::Ready(Ok(Value::Null));
                }
                return StepResult::Ready(match serialize_leaf_value_owned(type_def, raw_value) {
                    Ok(v) => Ok(v),
                    Err(err) => {
                        let gql_err = err.into_graphql_error(
                            ctx.location(field_node.span),
                            meta.parent_path.to_vec_with_trailing_field(response_name),
                        );
                        ctx.push_error(gql_err);
                        if meta.field_def.ty.is_non_null() {
                            Err(NullBubble)
                        } else {
                            Ok(Value::Null)
                        }
                    }
                });
            }

            let use_active = meta
                .child_selection
                .as_deref()
                .is_some_and(|c| c.has_custom);
            let parent_node = PathNode::Saved(meta.parent_path.as_slice());
            let mut exec_path = if use_active {
                let parent = meta.parent_path.as_slice();
                let buf = shared_path_buf
                    .get_or_insert_with(|| ActivePathBuf::with_capacity((parent.len() + 1).max(8)));
                buf.set_from_parent_and_field(parent, response_name);
                ExecPath::Active(buf)
            } else {
                ExecPath::Lazy(PathNode::Field(&parent_node, response_name))
            };
            complete_value_step(
                ctx,
                &meta.field_def.ty,
                &meta.parent_type.name,
                field_name,
                meta.field_nodes.as_slice(),
                meta.named_return_type,
                meta.child_selection.as_deref(),
                &mut exec_path,
                &meta.local_context,
                local_tree,
                ValueInput::Owned(raw_value),
            )
        }
    }
}

#[cold]
#[inline(never)]
fn finalize_one_detached_object<'a>(
    ctx: &'a ExecCtx<'a>,
    object: ObjectResult,
    slot: ResultSlot,
    pending: PendingDetachedField<'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    finalize_pending_object_results(
        ctx,
        object,
        PendingObjectFields::OneDetached { slot, pending },
    )
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
fn finish_hybrid_step<'a>(
    ctx: &'a ExecCtx<'a>,
    step: HybridStep<'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match step {
        HybridStep::Ready(r) => StepResult::Ready(r),
        HybridStep::Pending(fut) => StepResult::Pending(fut),
        HybridStep::OneDetached {
            object,
            slot,
            pending,
        } => finalize_one_detached_object(ctx, object, slot, pending),
    }
}

#[inline(never)]
pub(in crate::executor) fn execute_compiled_fields_hybrid_owned<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_map: OrderedMap<String, Value>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    finish_hybrid_step(
        exec.ctx,
        execute_compiled_fields_hybrid_owned_raw(exec, parent_map, hints, path),
    )
}

#[inline(never)]
pub(in crate::executor) fn execute_compiled_fields_hybrid_borrowed<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_val: &Value,
    parent_map: &OrderedMap<String, Value>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    finish_hybrid_step(
        exec.ctx,
        execute_compiled_fields_hybrid_borrowed_raw(exec, parent_val, parent_map, hints, path),
    )
}

/// Sink receiving the outcome of a single custom field resolved by
/// [`resolve_hybrid_custom_into`], keeping the synchronous path free of
/// `PendingDetachedField`-sized returns.
enum HybridCustomSink<'a, 'b, 's> {
    Phase1 {
        phase1: &'b mut HybridPhase1<'s, 'a>,
        idx: usize,
        err_mark: usize,
        /// Selection fields after `idx`, used to size a heap spill exactly.
        rest: &'b [CollectedField<'a>],
    },
    Borrowed {
        entries: &'b mut ObjectBuilder,
        pending: &'b mut PendingObjectFields<'a>,
        response_name: &'a str,
    },
}

impl<'a> HybridCustomSink<'a, '_, '_> {
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(in crate::executor) fn push_compact(
        self,
        ctx: &'a ExecCtx<'a>,
        slot: HybridCompactSlot<'a>,
    ) {
        match self {
            Self::Phase1 {
                phase1,
                idx,
                err_mark,
                rest,
            } => phase1.record_compact_step(ctx, idx, err_mark, slot, rest),
            Self::Borrowed {
                entries,
                pending,
                response_name,
            } => match slot {
                HybridCompactSlot::Ready(FieldOutcome::Value(v)) => {
                    entries.push_value(response_name, v);
                }
                HybridCompactSlot::Ready(FieldOutcome::Omit) => {
                    entries.push_value(response_name, Value::Null);
                }
                HybridCompactSlot::Ready(FieldOutcome::NullBubble) => {
                    entries.bubble();
                }
                HybridCompactSlot::PendingFuture(fut) => {
                    let slot = entries.reserve_slot(response_name);
                    pending.push_future(ctx, slot, fut);
                }
            },
        }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(in crate::executor) fn push_detached(
        self,
        ctx: &'a ExecCtx<'a>,
        pd: PendingDetachedField<'a>,
    ) {
        match self {
            Self::Phase1 {
                phase1,
                idx,
                err_mark,
                ..
            } => phase1.record_detached_step(ctx, idx, err_mark, pd),
            Self::Borrowed {
                entries,
                pending,
                response_name,
            } => {
                let slot = entries.reserve_slot(response_name);
                if pending.is_none() {
                    let (exp_p, act_p) = pending_fields_transition(
                        PendingFieldsPhase::None,
                        PendingFieldsEvent::PushDetached,
                    );
                    debug_assert_eq!(act_p, PendingFieldsAction::StoreOneDetached);
                    *pending = PendingObjectFields::OneDetached { slot, pending: pd };
                    debug_assert_eq!(pending.phase(), exp_p);
                } else {
                    pending.push_detached(ctx, slot, pd);
                }
            }
        }
    }
}

#[cold]
#[inline(never)]
fn push_detached_hybrid_custom<'a>(
    field: FieldExecArgs<'a, '_>,
    field_path: &ExecPath<'_, '_, 'a>,
    fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
    sink: HybridCustomSink<'a, '_, '_>,
) {
    sink.push_detached(
        field.ctx,
        PendingDetachedField {
            fut,
            parent_type: field.parent_type,
            field_def: field.field_def,
            field_nodes: field.cf.nodes.to_owned_nodes(),
            named_return_type: field.cf.named_return_type,
            child_selection: field.cf.child_selection.clone(),
            parent_path: field_path.to_saved_parent_cap(field.cf.response_name),
            local_context: field.local.clone(),
        },
    );
}

#[inline]
fn resolve_hybrid_custom_into<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_val: &Value,
    cf: &CollectedField<'a>,
    resolver: &'a Arc<dyn FieldResolver>,
    path: &mut ExecPath<'_, '_, 'a>,
    sink: HybridCustomSink<'a, '_, '_>,
) {
    let ObjectExecArgs {
        ctx,
        object_type,
        local,
        ..
    } = exec;
    let field_def = cf
        .field_def
        .expect("HybridCustomAndDefault guarantees field_def");
    let field_node = cf.nodes.first();
    let field = FieldExecArgs {
        ctx,
        parent_type: object_type,
        field_def,
        cf,
        local,
    };
    path.with_field(cf.response_name, |field_path| {
        let arguments = match resolve_field_args(ctx, field_def, cf, field_path) {
            Ok(args) => args,
            Err(outcome) => {
                sink.push_compact(ctx, HybridCompactSlot::Ready(outcome));
                return;
            }
        };

        let p_cow = field_path.as_cow();
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: parent_val,
            parent_type: object_type,
            field_def,
            field_node,
            field_nodes: cf.nodes.as_slice(),
            arguments: arguments.as_ref(),
            variables: ctx.variables,
            extensions: ctx.extensions,
            path: p_cow.as_ref(),
            data: ctx.data,
            local_context: local,
            operation: ctx.operation,
            fragments: ctx.fragments,
            errors: &ctx.errors,
            response_headers: &ctx.response_headers,
        };

        match resolver
            .resolve_detached_borrowed(rctx)
            .map(ResolveFuture::into_step)
        {
            Some(ResolveStep::Ready(res)) => {
                let compact = match finish_resolved_value_step(
                    ctx,
                    object_type,
                    field_def,
                    cf,
                    field_path,
                    local,
                    InstStates::None,
                    res.map(|rv| (ValueInput::Owned(rv.value), rv.local_updates)),
                ) {
                    StepResult::Ready(o) => HybridCompactSlot::Ready(o),
                    StepResult::Pending(f) => HybridCompactSlot::PendingFuture(f),
                };
                sink.push_compact(ctx, compact);
            }
            Some(ResolveStep::Pending(fut)) => {
                drop(p_cow);
                push_detached_hybrid_custom(field, field_path, fut, sink);
            }
            None => {
                drop(p_cow);
                resolve_hybrid_owned_or_borrowed_async_into(
                    field,
                    parent_val,
                    field_path,
                    resolver,
                    arguments.into_owned(),
                    sink,
                );
            }
        }
    });
}

/// Whether single-pass hybrid borrowed execution
/// (`execute_compiled_fields_hybrid_borrowed_raw`) must observe cancellation
/// before field `idx`: once on entry, before every custom resolver, and before
/// every default field that can run user code (custom scalar coercer) or a
/// child selection.
///
/// Uninstrumented `__typename` and argument-free built-in leaves only read or
/// clone values, so they skip [`ExecCtx::is_cancelled`] after index 0.
#[deny(clippy::wildcard_enum_match_arm)]
#[inline]
pub(in crate::executor) const fn hybrid_borrowed_checks_cancellation(
    idx: usize,
    cf: &CollectedField<'_>,
) -> bool {
    idx == 0
        || cf.resolver.is_some()
        || match cf.leaf_kind {
            LeafKind::NotLeaf => !cf.is_introspection,
            LeafKind::CustomScalar(_) => true,
            LeafKind::String
            | LeafKind::Id
            | LeafKind::Int
            | LeafKind::Float
            | LeafKind::Boolean
            | LeafKind::Enum(_) => false,
        }
}

/// Complete a non-leaf default field on a hybrid object path (where
/// instrumentation is inactive).
#[inline]
fn complete_hybrid_default_non_leaf_step<'a>(
    exec: ObjectExecArgs<'a, '_>,
    cf: &CollectedField<'a>,
    child_input: ValueInput<'_>,
    path: &mut ExecPath<'_, '_, 'a>,
) -> StepResult<'a, FieldOutcome> {
    let field_def = cf
        .field_def
        .expect("HybridCustomAndDefault guarantees field_def");
    path.with_field(cf.response_name, |field_path| {
        let local_tree =
            RootFieldLocal::for_default_field(exec.ctx.root_field_local, cf.field_name, || {
                field_path.field_depth()
            });
        finish_resolved_value_step(
            exec.ctx,
            exec.object_type,
            field_def,
            cf,
            field_path,
            exec.local,
            InstStates::None,
            Ok((child_input, local_tree)),
        )
    })
}

/// Apply the result of a default field lookup (`Some(val)` or absent `None`)
/// into a builder + pending queue for borrowed/shared hybrid object paths.
#[inline]
fn apply_hybrid_default_into_builder<'a>(
    exec: ObjectExecArgs<'a, '_>,
    cf: &CollectedField<'a>,
    entry_val: Option<&Value>,
    path: &mut ExecPath<'_, '_, 'a>,
    entries: &mut ObjectBuilder,
    pending: &mut PendingObjectFields<'a>,
) {
    if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
        let child_input = match entry_val {
            Some(v) => shared_child_input(v),
            None => ValueInput::Borrowed(&NULL_VALUE),
        };
        match complete_hybrid_default_non_leaf_step(exec, cf, child_input, path) {
            StepResult::Ready(FieldOutcome::Value(val)) => {
                entries.push_value(cf.response_name, val);
            }
            StepResult::Ready(FieldOutcome::Omit) => {
                entries.push_value(cf.response_name, Value::Null);
            }
            StepResult::Ready(FieldOutcome::NullBubble) => {
                entries.bubble();
            }
            StepResult::Pending(fut) => {
                let slot = entries.reserve_slot(cf.response_name);
                pending.push_future(exec.ctx, slot, fut);
            }
        }
    } else if let Some(entry_val) = entry_val {
        if is_valid_leaf_fast(cf.leaf_kind, entry_val) {
            if entries.is_building() {
                entries.push_value(cf.response_name, entry_val.clone());
            }
        } else {
            let mut val = entry_val.clone();
            if finish_leaf_slow(exec.ctx, exec.object_type, cf, path, &mut val) {
                entries.bubble();
            }
            entries.push_value(cf.response_name, val);
        }
    } else {
        if cf.non_null {
            push_non_null_error_for_field(exec.ctx, exec.object_type, cf, path);
            entries.bubble();
        }
        entries.push_value(cf.response_name, Value::Null);
    }
}

/// Complete a default field in-place inside an owned entry slot during hybrid
/// Phase 2 compaction.
#[inline]
fn apply_hybrid_default_in_place<'a>(
    exec: ObjectExecArgs<'a, '_>,
    cf: &CollectedField<'a>,
    slot_val: &mut Value,
    idx: usize,
    path: &mut ExecPath<'_, '_, 'a>,
    bubble: &mut BubbleState,
    pending: &mut PendingObjectFields<'a>,
) {
    if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
        let raw_val = std::mem::replace(slot_val, Value::Null);
        match complete_hybrid_default_non_leaf_step(exec, cf, ValueInput::Owned(raw_val), path) {
            StepResult::Ready(FieldOutcome::Value(val)) => {
                *slot_val = val;
            }
            StepResult::Ready(FieldOutcome::Omit) => {}
            StepResult::Ready(FieldOutcome::NullBubble) => {
                bubble.bubble();
            }
            StepResult::Pending(fut) => {
                pending.push_future(exec.ctx, bubble.slot(idx), fut);
            }
        }
    } else if !is_valid_leaf_fast(cf.leaf_kind, slot_val)
        && finish_leaf_slow(exec.ctx, exec.object_type, cf, path, slot_val)
    {
        bubble.bubble();
    }
}

/// Consume a staged Phase 1 custom field outcome into an [`ObjectBuilder`].
#[inline]
fn take_phase2_custom_into_builder<'a>(
    ctx: &'a ExecCtx<'a>,
    idx: usize,
    cf: &CollectedField<'a>,
    phase2: &mut HybridPhase2<'_, 'a>,
    entries: &mut ObjectBuilder,
    pending: &mut PendingObjectFields<'a>,
) {
    let Some(taken) = phase2.take_custom_into(
        ctx,
        idx,
        pending,
        SlotTarget::Builder(entries, cf.response_name),
    ) else {
        unreachable!("Phase 1 must stage every custom field in order");
    };
    match taken {
        TakenCustom::Ready(FieldOutcome::Value(v)) => {
            entries.push_value(cf.response_name, v);
        }
        TakenCustom::Ready(FieldOutcome::Omit) => {
            entries.push_value(cf.response_name, Value::Null);
        }
        TakenCustom::Ready(FieldOutcome::NullBubble) => {
            entries.bubble();
        }
        TakenCustom::QueuedPending => {}
    }
}

/// Single-pass document-order hybrid execution for borrowed or shared
/// `Value::Object` parents: runs custom resolvers and default property lookups
/// in selection-set order without mutating `parent_map`.
#[inline(never)]
pub(in crate::executor) fn execute_compiled_fields_hybrid_borrowed_raw<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_val: &Value,
    parent_map: &OrderedMap<String, Value>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> HybridStep<'a> {
    let ObjectExecArgs {
        ctx,
        object_type,
        collected,
        shared_keys,
        ..
    } = exec;
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut entries = ObjectBuilder::new(collected, shared_keys);
    let mut pending = PendingObjectFields::None;

    for (idx, cf) in collected.iter().enumerate() {
        if hybrid_borrowed_checks_cancellation(idx, cf) && ctx.is_cancelled() {
            return HybridStep::Ready(Err(NullBubble));
        }
        if let Some(resolver) = cf.resolver {
            resolve_hybrid_custom_into(
                exec,
                parent_val,
                cf,
                resolver,
                path,
                HybridCustomSink::Borrowed {
                    entries: &mut entries,
                    pending: &mut pending,
                    response_name: cf.response_name,
                },
            );
        } else if cf.is_introspection {
            if entries.is_building() {
                entries.push_value(cf.response_name, Value::String(object_type.name.clone()));
            }
        } else {
            let entry_val = if let Some(slice) = active {
                find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
            } else {
                parent_map.get_str(cf.field_name)
            };
            apply_hybrid_default_into_builder(
                exec,
                cf,
                entry_val,
                path,
                &mut entries,
                &mut pending,
            );
        }
    }

    if pending.is_none() {
        return HybridStep::Ready(entries.into_result());
    }
    pending.into_hybrid_step_pending(ctx, entries.into_object_result())
}

/// Whether hybrid Phase 2 must observe cancellation before field `idx`: once on
/// entry, then before every field that can run user code (a custom scalar
/// coercer) or a child selection.
///
/// Staged outcomes, `__typename`, and built-in leaves only read or move values, and
/// [`ExecCtx::is_cancelled`] reads the clock whenever the request has a
/// deadline, so those fields skip the check.
#[deny(clippy::wildcard_enum_match_arm)]
#[inline]
pub(in crate::executor) const fn phase2_checks_cancellation(
    idx: usize,
    cf: &CollectedField<'_>,
) -> bool {
    idx == 0
        || (cf.resolver.is_none()
            && match cf.leaf_kind {
                LeafKind::NotLeaf => !cf.is_introspection,
                LeafKind::CustomScalar(_) => true,
                LeafKind::String
                | LeafKind::Id
                | LeafKind::Int
                | LeafKind::Float
                | LeafKind::Boolean
                | LeafKind::Enum(_) => false,
            })
}

#[inline(never)]
pub(in crate::executor) fn execute_compiled_fields_hybrid_shared_phase2<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_map: &OrderedMap<String, Value>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    mut phase2: HybridPhase2<'_, 'a>,
) -> HybridStep<'a> {
    let ObjectExecArgs {
        ctx,
        object_type,
        collected,
        shared_keys,
        ..
    } = exec;
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut entries = ObjectBuilder::from_bubble_state(phase2.bubble(), collected, shared_keys);
    let mut pending = PendingObjectFields::None;

    for (idx, cf) in collected.iter().enumerate() {
        if phase2_checks_cancellation(idx, cf) && ctx.is_cancelled() {
            phase2.abort();
            return HybridStep::Ready(Err(NullBubble));
        }
        if cf.resolver.is_some() {
            take_phase2_custom_into_builder(ctx, idx, cf, &mut phase2, &mut entries, &mut pending);
        } else if cf.is_introspection {
            if entries.is_building() {
                entries.push_value(cf.response_name, Value::String(object_type.name.clone()));
            }
        } else {
            let entry_val = if let Some(slice) = active {
                find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
            } else {
                parent_map.get_str(cf.field_name)
            };
            apply_hybrid_default_into_builder(
                exec,
                cf,
                entry_val,
                path,
                &mut entries,
                &mut pending,
            );
        }
    }

    phase2.finish(!pending.is_none());
    if pending.is_none() {
        return HybridStep::Ready(entries.into_result());
    }
    pending.into_hybrid_step_pending(ctx, entries.into_object_result())
}

#[inline(never)]
pub(in crate::executor) fn execute_compiled_fields_hybrid_phase1<'s, 'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_val: &Value,
    path: &mut ExecPath<'_, '_, 'a>,
    mut phase1: HybridPhase1<'s, 'a>,
) -> Result<HybridPhase2<'s, 'a>, NullBubble> {
    let ObjectExecArgs { ctx, collected, .. } = exec;
    // Phase 1: start custom resolvers while `parent_val` is intact. Any errors
    // pushed synchronously are extracted into `phase1.errors` so Phase 2 emits
    // them in document order alongside default-field errors (and flushes them
    // automatically on early return, cancellation, or unwind via `Drop`).
    for (idx, cf) in collected.iter().enumerate() {
        let Some(resolver) = cf.resolver else {
            continue;
        };
        if ctx.is_cancelled() {
            phase1.abort();
            return Err(NullBubble);
        }
        let err_mark = ctx.errors.count_fast();
        resolve_hybrid_custom_into(
            exec,
            parent_val,
            cf,
            resolver,
            path,
            HybridCustomSink::Phase1 {
                phase1: &mut phase1,
                idx,
                err_mark,
                rest: &collected[idx + 1..],
            },
        );
    }

    Ok(phase1.enter_phase2())
}

/// Outlined in-place Phase 2 for uniquely-owned `SharedSlice` maps when all
/// selected default fields are present and custom/`__typename` slots sit after
/// the last default field. Kept out of line so
/// [`execute_compiled_fields_hybrid_owned_raw`] does not reserve two full
/// Phase-2 stack frames.
#[inline(never)]
fn execute_compiled_fields_hybrid_unique_shared_phase2<'a>(
    exec: ObjectExecArgs<'a, '_>,
    mut parent_map: OrderedMap<String, Value>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    mut phase2: HybridPhase2<'_, 'a>,
) -> HybridStep<'a> {
    let ObjectExecArgs {
        ctx,
        object_type,
        collected,
        ..
    } = exec;
    let n = collected.len();
    let mut bubble = phase2.bubble();
    let mut pending = PendingObjectFields::None;
    {
        let Some((slice, start, end)) = parent_map.try_unique_shared_mut() else {
            unreachable!("caller verified uniquely-owned SharedSlice");
        };
        let active = &mut slice[start as usize..*end as usize];
        for (idx, cf) in collected.iter().enumerate() {
            if phase2_checks_cancellation(idx, cf) && ctx.is_cancelled() {
                phase2.abort();
                return HybridStep::Ready(Err(NullBubble));
            }
            if cf.resolver.is_some() {
                let Some(taken) = phase2.take_custom_into(
                    ctx,
                    idx,
                    &mut pending,
                    SlotTarget::InPlace(bubble, idx),
                ) else {
                    unreachable!("Phase 1 must stage every custom field in order");
                };
                let val = match taken {
                    TakenCustom::Ready(FieldOutcome::Value(v)) => v,
                    TakenCustom::Ready(FieldOutcome::Omit) | TakenCustom::QueuedPending => {
                        Value::Null
                    }
                    TakenCustom::Ready(FieldOutcome::NullBubble) => {
                        bubble.bubble();
                        Value::Null
                    }
                };
                if !bubble.is_bubbled() {
                    reuse_spare_key_in_place(active, idx, cf.response_name);
                }
                active[idx].1 = val;
            } else if cf.is_introspection {
                if !bubble.is_bubbled() {
                    let keep = active[idx].0 == "__typename"
                        && (matches!(&active[idx].1, Value::String(s) if *s == object_type.name)
                            || matches!(&active[idx].1, Value::SharedStr(s) if s.as_ref() == object_type.name));
                    reuse_spare_key_in_place(active, idx, cf.response_name);
                    if !keep {
                        active[idx].1 = Value::String(object_type.name.clone());
                    }
                }
            } else {
                let pos = find_entry_with_hint(active, idx, cf.field_name, hints)
                    .expect("all_defaults_present verified");
                if pos != idx {
                    active.swap(idx, pos);
                }
                if !bubble.is_bubbled() && cf.is_aliased {
                    active[idx].0.clear();
                    active[idx].0.push_str(cf.response_name);
                }
                apply_hybrid_default_in_place(
                    exec,
                    cf,
                    &mut active[idx].1,
                    idx,
                    path,
                    &mut bubble,
                    &mut pending,
                );
            }
        }
        phase2.finish(!pending.is_none());
        for entry in &mut active[n..] {
            entry.0 = String::new();
            entry.1 = Value::Null;
        }
        #[expect(clippy::cast_possible_truncation)]
        {
            *end = start + n as u32;
        }
    }
    let object = bubble.into_object_result(parent_map);
    pending.into_hybrid_step(ctx, object)
}

#[inline(never)]
#[expect(clippy::too_many_lines)]
pub(in crate::executor) fn execute_compiled_fields_hybrid_owned_raw<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_map: OrderedMap<String, Value>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> HybridStep<'a> {
    let ObjectExecArgs {
        ctx,
        object_type,
        collected,
        ..
    } = exec;
    // Already-shared `SharedSlice` parents cannot be compacted in place, so
    // execute them in a single document-order pass without Phase 1/2 staging.
    if parent_map
        .as_shared_slice()
        .is_some_and(|(data, _, _)| Arc::strong_count(data) > 1 || Arc::weak_count(data) > 0)
    {
        let parent_val = Value::Object(parent_map);
        let Value::Object(ref parent_ref) = parent_val else {
            unreachable!("parent_val was constructed from Value::Object");
        };
        return execute_compiled_fields_hybrid_borrowed_raw(
            exec,
            &parent_val,
            parent_ref,
            hints,
            path,
        );
    }

    let parent_val = Value::Object(parent_map);
    let mut staged = HybridStaged::new();
    let Ok(mut phase2) =
        execute_compiled_fields_hybrid_phase1(exec, &parent_val, path, staged.begin_phase1())
    else {
        return HybridStep::Ready(Err(NullBubble));
    };

    // Phase 2: nothing borrows `parent_val` anymore; compact `parent_map` in place
    // (or clone only the selected default fields if an async resolver in Phase 1
    // cloned `parent_val` and turned it shared).
    let Value::Object(parent_map) = parent_val else {
        unreachable!("parent_val was constructed from Value::Object");
    };
    let n = collected.len();
    let last_default_idx = collected
        .iter()
        .rposition(|cf| cf.resolver.is_none() && !cf.is_introspection);

    if let Some((data, start, end)) = parent_map.as_shared_slice() {
        if Arc::strong_count(data) > 1 || Arc::weak_count(data) > 0 {
            return execute_compiled_fields_hybrid_shared_phase2(
                exec,
                &parent_map,
                hints,
                path,
                phase2,
            );
        }
        let active = &data[start..end];
        let can_compact_in_place = n <= active.len()
            && collected.iter().enumerate().all(|(idx, cf)| {
                if cf.resolver.is_some() || cf.is_introspection {
                    last_default_idx.is_none_or(|last| idx > last)
                } else {
                    active.iter().any(|(k, _)| fast_str_eq(k, cf.field_name))
                }
            });
        if can_compact_in_place {
            return execute_compiled_fields_hybrid_unique_shared_phase2(
                exec, parent_map, hints, path, phase2,
            );
        }
    }

    let peak_cap = hybrid_owned_peak_capacity(&parent_map, collected, last_default_idx);
    let mut raw = parent_map.into_entries_moving(peak_cap, || Value::Null);

    let mut bubble = phase2.bubble();
    let mut pending = PendingObjectFields::None;

    for (idx, cf) in collected.iter().enumerate() {
        if phase2_checks_cancellation(idx, cf) && ctx.is_cancelled() {
            phase2.abort();
            return HybridStep::Ready(Err(NullBubble));
        }
        if cf.resolver.is_some() {
            let Some(taken) =
                phase2.take_custom_into(ctx, idx, &mut pending, SlotTarget::InPlace(bubble, idx))
            else {
                unreachable!("Phase 1 must stage every custom field in order");
            };
            let val = match taken {
                TakenCustom::Ready(FieldOutcome::Value(v)) => v,
                TakenCustom::Ready(FieldOutcome::Omit) | TakenCustom::QueuedPending => Value::Null,
                TakenCustom::Ready(FieldOutcome::NullBubble) => {
                    bubble.bubble();
                    Value::Null
                }
            };
            if last_default_idx.is_none_or(|last| idx > last) && idx < raw.len() {
                if !bubble.is_bubbled() {
                    reuse_spare_key_in_place(&mut raw, idx, cf.response_name);
                }
                raw[idx].1 = val;
            } else {
                let key = if bubble.is_bubbled() {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                raw.push((key, val));
                let last = raw.len() - 1;
                if idx != last {
                    raw.swap(idx, last);
                }
            }
        } else if cf.is_introspection {
            if last_default_idx.is_none_or(|last| idx > last) && idx < raw.len() {
                if !bubble.is_bubbled() {
                    let keep = raw[idx].0 == "__typename"
                        && (matches!(&raw[idx].1, Value::String(s) if *s == object_type.name)
                            || matches!(&raw[idx].1, Value::SharedStr(s) if s.as_ref() == object_type.name));
                    reuse_spare_key_in_place(&mut raw, idx, cf.response_name);
                    if !keep {
                        raw[idx].1 = Value::String(object_type.name.clone());
                    }
                }
            } else {
                let key = if bubble.is_bubbled() {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                let val = if bubble.is_bubbled() {
                    Value::Null
                } else {
                    Value::String(object_type.name.clone())
                };
                raw.push((key, val));
                let last = raw.len() - 1;
                if idx != last {
                    raw.swap(idx, last);
                }
            }
        } else {
            if let Some(pos) = find_entry_with_hint(&raw, idx, cf.field_name, hints) {
                if pos != idx {
                    raw.swap(idx, pos);
                }
                if !bubble.is_bubbled() && cf.is_aliased {
                    raw[idx].0.clear();
                    raw[idx].0.push_str(cf.response_name);
                }
            } else {
                let key = if bubble.is_bubbled() {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                raw.push((key, Value::Null));
                let last = raw.len() - 1;
                if idx != last {
                    raw.swap(idx, last);
                }
            }

            apply_hybrid_default_in_place(
                exec,
                cf,
                &mut raw[idx].1,
                idx,
                path,
                &mut bubble,
                &mut pending,
            );
        }
    }

    phase2.finish(!pending.is_none());
    let object = match bubble {
        BubbleState::Building => {
            raw.truncate(n);
            ObjectResult::Building(OrderedMap::from_unique_entries(raw))
        }
        BubbleState::Bubbled => ObjectResult::Bubbled,
    };
    pending.into_hybrid_step(ctx, object)
}

#[inline(never)]
pub(in crate::executor) fn execute_compiled_fields_hybrid_typed<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_arc: Arc<dyn TypedObject>,
    path: &mut ExecPath<'_, '_, 'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    finish_hybrid_step(
        exec.ctx,
        execute_compiled_fields_hybrid_typed_raw(exec, parent_arc, path),
    )
}

/// Hybrid execution path for owned [`Value::Typed`] parents mixing custom
/// resolvers with default-resolved struct fields.
///
/// Phase 1 dispatches all custom resolvers while `&parent_val` is intact (so
/// sync resolvers borrow `&T` directly and async resolvers clone `Arc<T>`).
/// Phase 2 builds the response map, moving fields via `take_field` when no
/// async resolver retained an `Arc` clone.
#[inline(never)]
pub(in crate::executor) fn execute_compiled_fields_hybrid_typed_raw<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_arc: Arc<dyn TypedObject>,
    path: &mut ExecPath<'_, '_, 'a>,
) -> HybridStep<'a> {
    let ObjectExecArgs {
        ctx,
        object_type,
        collected,
        shared_keys,
        ..
    } = exec;
    let parent_val = Value::Typed(parent_arc);
    let mut staged = HybridStaged::new();
    let Ok(mut phase2) =
        execute_compiled_fields_hybrid_phase1(exec, &parent_val, path, staged.begin_phase1())
    else {
        return HybridStep::Ready(Err(NullBubble));
    };

    // Phase 2: all sync custom resolvers finished; move default fields when no
    // async resolver retained an `Arc` clone (`Arc::get_mut` succeeds).
    let Value::Typed(mut parent_arc) = parent_val else {
        unreachable!("parent_val was constructed from Value::Typed");
    };
    let mut typed_access = match Arc::get_mut(&mut parent_arc) {
        Some(obj) => TypedAccess::Unique(obj),
        None => TypedAccess::Shared(parent_arc.as_ref()),
    };
    let mut entries = ObjectBuilder::from_bubble_state(phase2.bubble(), collected, shared_keys);
    let mut pending = PendingObjectFields::None;

    for (idx, cf) in collected.iter().enumerate() {
        if phase2_checks_cancellation(idx, cf) && ctx.is_cancelled() {
            phase2.abort();
            return HybridStep::Ready(Err(NullBubble));
        }
        if cf.resolver.is_some() {
            take_phase2_custom_into_builder(ctx, idx, cf, &mut phase2, &mut entries, &mut pending);
        } else if cf.is_introspection {
            if entries.is_building() {
                entries.push_value(cf.response_name, Value::String(object_type.name.clone()));
            }
        } else if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            let child_input = typed_access.read_input(cf.field_name);
            let step = complete_hybrid_default_non_leaf_step(exec, cf, child_input, path);
            match step {
                StepResult::Ready(FieldOutcome::Value(val)) => {
                    entries.push_value(cf.response_name, val);
                }
                StepResult::Ready(FieldOutcome::Omit) => {
                    entries.push_value(cf.response_name, Value::Null);
                }
                StepResult::Ready(FieldOutcome::NullBubble) => {
                    entries.bubble();
                }
                StepResult::Pending(fut) => {
                    let slot = entries.reserve_slot(cf.response_name);
                    pending.push_future(ctx, slot, fut);
                }
            }
        } else {
            let mut raw_val = typed_access.read(cf.field_name);
            if !is_valid_leaf_fast(cf.leaf_kind, &raw_val)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw_val)
            {
                entries.bubble();
            }
            entries.push_value(cf.response_name, raw_val);
        }
    }

    phase2.finish(!pending.is_none());
    if pending.is_none() {
        return HybridStep::Ready(entries.into_result());
    }
    pending.into_hybrid_step_pending(ctx, entries.into_object_result())
}

#[cold]
#[inline(never)]
fn resolve_hybrid_owned_or_borrowed_async_into<'a>(
    field: FieldExecArgs<'a, '_>,
    parent_val: &Value,
    field_path: &mut ExecPath<'_, '_, 'a>,
    resolver: &'a Arc<dyn FieldResolver>,
    arguments: OrderedMap<String, Value>,
    sink: HybridCustomSink<'a, '_, '_>,
) {
    let FieldExecArgs {
        ctx,
        parent_type: object_type,
        field_def,
        cf,
        local,
    } = field;
    let mut owned_slot = Some(OwnedResolveContext {
        exec: ctx,
        parent: parent_val.clone(),
        parent_type: object_type,
        field_def,
        field_nodes: cf.nodes.to_owned_nodes(),
        arguments: (!arguments.is_empty()).then(|| Box::new(arguments)),
        parent_path: field_path.to_saved_parent_cap(cf.response_name),
        path_cache: OnceLock::new(),
        local_context: local.clone(),
    });
    match resolver
        .resolve_owned(&mut owned_slot)
        .map(ResolveFuture::into_step)
    {
        Some(ResolveStep::Ready(res)) => {
            let compact = match finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                InstStates::None,
                res.map(|rv| (ValueInput::Owned(rv.value), rv.local_updates)),
            ) {
                StepResult::Ready(o) => HybridCompactSlot::Ready(o),
                StepResult::Pending(f) => HybridCompactSlot::PendingFuture(f),
            };
            sink.push_compact(ctx, compact);
        }
        Some(ResolveStep::Pending(fut)) => {
            push_detached_hybrid_custom(field, field_path, fut, sink);
        }
        None => {
            let fut = box_borrowed_async_fallback(
                ctx,
                object_type,
                field_def,
                cf,
                resolver,
                owned_slot.expect("owned_slot populated when resolve_owned returns None"),
                InstStates::None,
            );
            sink.push_compact(ctx, HybridCompactSlot::PendingFuture(fut));
        }
    }
}

#[cold]
#[inline(never)]
pub(in crate::executor) fn execute_field_step_owned_or_borrowed_async<'a>(
    field: FieldExecArgs<'a, '_>,
    parent_value: &Value,
    path: &mut ExecPath<'_, '_, 'a>,
    resolver: &'a Arc<dyn FieldResolver>,
    arguments: OrderedMap<String, Value>,
    inst_states: InstStates,
) -> FieldStep<'a> {
    let FieldExecArgs {
        ctx,
        parent_type,
        field_def,
        cf,
        local,
    } = field;
    let mut owned_slot = Some(OwnedResolveContext {
        exec: ctx,
        parent: parent_value.clone(),
        parent_type,
        field_def,
        field_nodes: cf.nodes.to_owned_nodes(),
        arguments: (!arguments.is_empty()).then(|| Box::new(arguments)),
        parent_path: path.to_saved_parent_cap(cf.response_name),
        path_cache: OnceLock::new(),
        local_context: local.clone(),
    });
    match resolver
        .resolve_owned(&mut owned_slot)
        .map(ResolveFuture::into_step)
    {
        Some(ResolveStep::Ready(res)) => match finish_resolved_value_step(
            ctx,
            parent_type,
            field_def,
            cf,
            path,
            local,
            inst_states,
            res.map(|rv| (ValueInput::Owned(rv.value), rv.local_updates)),
        ) {
            StepResult::Ready(o) => FieldStep::Ready(o),
            StepResult::Pending(f) => FieldStep::PendingFuture(f),
        },
        Some(ResolveStep::Pending(fut)) => {
            make_pending_detached_step(field, fut, path, inst_states)
        }
        None => FieldStep::PendingFuture(box_borrowed_async_fallback(
            ctx,
            parent_type,
            field_def,
            cf,
            resolver,
            owned_slot.expect("owned_slot populated when resolve_owned returns None"),
            inst_states,
        )),
    }
}
