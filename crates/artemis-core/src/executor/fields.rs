//! Core selection-set and field execution across borrowed, owned, shared,
//! typed, and hybrid fast paths.

use std::sync::{Arc, OnceLock};

use artemis_parser as ast;

use super::compile::{
    CollectedField, CompiledSelection, LeafKind, OwnedParentMode, build_collected_field,
    classify_owned_parent_mode, collect_compiled_fields, does_fragment_type_apply, is_all_leaves,
    with_sub_selection_sets,
};
use super::complete::{
    complete_value_step, finish_resolved_saved_async, finish_resolved_value_step,
    push_non_null_error,
};
use super::introspection::{
    IntrospectionPlan, TypeRefCache, execute_introspection_plan_node,
    execute_root_type_introspection,
};
use super::path::{
    ActivePathBuf, ExecCtx, ExecPath, FieldNodes, FieldOutcome, InstStates, NullBubble, PathNode,
    RootFieldLocal, StepResult, ValueInput, any_collected_field_wrapped, any_wrapper_wraps_field,
};
use super::wrapped::{WrappedFieldCall, execute_compiled_fields_wrapped, execute_field_wrapped};
use super::{EMPTY_ARGS, NULL_VALUE};
use crate::coerce::{coerce_argument_values, serialize_leaf_value_owned};
use crate::dispatch::JoinAll;
use crate::error::GraphQLError;
use crate::instrumentation::FieldInstrumentationContext;
use crate::introspection::{
    IntroObjKind, IntroSchemaObjs, IntrospectionTarget, resolve_introspection_field,
};
use crate::local_context::{LocalContext, ResolvedValue};
use crate::map::{OrderedMap, fast_str_eq};
use crate::resolver::{
    BoxFuture, FieldResolver, OwnedResolveContext, ResolveContext, ResolveFuture, SavedPath,
};
use crate::types::{EnumType, FieldDef, ObjectType, TypeDef, is_introspection_type};
use crate::value::{ObjectField, TypedObject, Value};

// ---------------------------------------------------------------------------
// Selection set & field execution (sync fast-path + async fallback)
// ---------------------------------------------------------------------------

/// Compact 32-byte return value for [`execute_field_step`]: avoids returning
/// the larger [`PendingDetachedField`] by value on every synchronous field call.
pub(super) enum FieldStep<'a> {
    Ready(FieldOutcome),
    /// A detached async resolver suspended; its payload was written into the
    /// caller-provided `detached_out` slot.
    PendingDetached,
    /// Already-boxed pending field (nested async selection/list or borrowing
    /// `resolve()` fallback).
    PendingFuture(BoxFuture<'a, FieldOutcome>),
}

/// Unboxed continuation state for a detached async resolver future.
pub(super) struct PendingDetachedField<'a> {
    pub(super) fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
    pub(super) parent_type: &'a ObjectType,
    pub(super) field_def: &'a FieldDef,
    pub(super) response_name: &'a str,
    pub(super) field_nodes: FieldNodes<'a>,
    pub(super) named_return_type: Option<&'a TypeDef>,
    pub(super) child_selection: Option<Arc<CompiledSelection<'a>>>,
    pub(super) path: SavedPath<'a>,
    pub(super) local_context: LocalContext,
    pub(super) inst_states: InstStates,
}

impl<'a> PendingDetachedField<'a> {
    pub(super) fn into_boxed(self, ctx: &'a ExecCtx<'a>) -> BoxFuture<'a, FieldOutcome> {
        Box::pin(async move {
            let resolved = self.fut.await;
            finish_resolved_saved_async(
                ctx,
                self.parent_type,
                self.field_def,
                self.response_name,
                &self.field_def.name,
                self.field_nodes,
                self.named_return_type,
                self.child_selection.as_deref(),
                self.path,
                &self.local_context,
                self.inst_states,
                resolved,
            )
            .await
        })
    }
}

/// Compact pending-field tracker for `AllDefault` selection sets (never has
/// detached custom resolvers, so stays 48 bytes on the stack).
pub(super) enum PendingFutures<'a> {
    None,
    One {
        slot_idx: usize,
        fut: BoxFuture<'a, FieldOutcome>,
    },
    Many {
        slots: Vec<usize>,
        futs: Vec<BoxFuture<'a, FieldOutcome>>,
    },
}

impl<'a> PendingFutures<'a> {
    #[inline]
    fn push(&mut self, slot_idx: usize, fut: BoxFuture<'a, FieldOutcome>) {
        match std::mem::replace(self, Self::None) {
            Self::None => *self = Self::One { slot_idx, fut },
            Self::One {
                slot_idx: first_slot,
                fut: first_fut,
            } => {
                *self = Self::Many {
                    slots: vec![first_slot, slot_idx],
                    futs: vec![first_fut, fut],
                };
            }
            Self::Many {
                mut slots,
                mut futs,
            } => {
                slots.push(slot_idx);
                futs.push(fut);
                *self = Self::Many { slots, futs };
            }
        }
    }
}

/// Compact 48-byte pending-field tracker for selection sets that may include
/// detached custom resolvers (payload lives in a single sibling `Option`).
pub(super) enum PendingObjectFields<'a> {
    None,
    OneDetached(usize),
    OneFuture {
        slot_idx: usize,
        fut: BoxFuture<'a, FieldOutcome>,
    },
    Many {
        slots: Vec<usize>,
        futs: Vec<BoxFuture<'a, FieldOutcome>>,
    },
}

impl<'a> PendingObjectFields<'a> {
    /// Absorb a `FieldStep::PendingDetached` outcome from the two-slot
    /// (`detached_holder`, `step_detached`) stack arrangement while preserving
    /// the coupling invariant `matches!(self, OneDetached(_)) == detached_holder.is_some()`.
    #[inline]
    pub(super) fn record_detached_from_slots(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        slot_idx: usize,
        detached_holder: &mut Option<PendingDetachedField<'a>>,
        step_detached: &mut Option<PendingDetachedField<'a>>,
    ) {
        if let Some(pd) = step_detached.take() {
            self.push_detached(ctx, slot_idx, pd, detached_holder);
        } else if matches!(self, Self::None) {
            debug_assert!(
                detached_holder.is_some(),
                "PendingDetached must populate detached_holder when self is None"
            );
            *self = Self::OneDetached(slot_idx);
        } else {
            let pd = detached_holder
                .take()
                .expect("PendingDetached populated detached_holder");
            self.push_detached(ctx, slot_idx, pd, detached_holder);
        }
        debug_assert_eq!(
            matches!(self, Self::OneDetached(_)),
            detached_holder.is_some(),
            "PendingObjectFields::OneDetached must stay coupled with detached_holder"
        );
    }

    #[inline]
    pub(super) fn push_detached(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        slot_idx: usize,
        pd: PendingDetachedField<'a>,
        detached_holder: &mut Option<PendingDetachedField<'a>>,
    ) {
        match std::mem::replace(self, Self::None) {
            Self::None => {
                *detached_holder = Some(pd);
                *self = Self::OneDetached(slot_idx);
            }
            Self::OneDetached(first_slot) => {
                let first_pd = detached_holder
                    .take()
                    .expect("OneDetached always populates detached_holder");
                *self = Self::Many {
                    slots: vec![first_slot, slot_idx],
                    futs: vec![first_pd.into_boxed(ctx), pd.into_boxed(ctx)],
                };
            }
            Self::OneFuture {
                slot_idx: first_slot,
                fut: first_fut,
            } => {
                *self = Self::Many {
                    slots: vec![first_slot, slot_idx],
                    futs: vec![first_fut, pd.into_boxed(ctx)],
                };
            }
            Self::Many {
                mut slots,
                mut futs,
            } => {
                slots.push(slot_idx);
                futs.push(pd.into_boxed(ctx));
                *self = Self::Many { slots, futs };
            }
        }
    }

    #[inline]
    pub(super) fn push_future(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        slot_idx: usize,
        fut: BoxFuture<'a, FieldOutcome>,
        detached_holder: &mut Option<PendingDetachedField<'a>>,
    ) {
        match std::mem::replace(self, Self::None) {
            Self::None => *self = Self::OneFuture { slot_idx, fut },
            Self::OneDetached(first_slot) => {
                let first_pd = detached_holder
                    .take()
                    .expect("OneDetached always populates detached_holder");
                *self = Self::Many {
                    slots: vec![first_slot, slot_idx],
                    futs: vec![first_pd.into_boxed(ctx), fut],
                };
            }
            Self::OneFuture {
                slot_idx: first_slot,
                fut: first_fut,
            } => {
                *self = Self::Many {
                    slots: vec![first_slot, slot_idx],
                    futs: vec![first_fut, fut],
                };
            }
            Self::Many {
                mut slots,
                mut futs,
            } => {
                slots.push(slot_idx);
                futs.push(fut);
                *self = Self::Many { slots, futs };
            }
        }
    }
}

/// Inline storage for custom resolver results pre-started while an owned
/// `Value::Object` parent map is still intact.
pub(super) enum HybridSlot<'a> {
    Ready(FieldOutcome),
    PendingDetached,
    PendingFuture(BoxFuture<'a, FieldOutcome>),
}

pub(super) enum HybridResults<'a> {
    None,
    One(usize, Option<HybridSlot<'a>>),
    Many(Vec<(usize, Option<HybridSlot<'a>>)>),
}

impl<'a> HybridResults<'a> {
    #[inline]
    fn push(&mut self, idx: usize, slot: HybridSlot<'a>) {
        match std::mem::replace(self, Self::None) {
            Self::None => *self = Self::One(idx, Some(slot)),
            Self::One(first_idx, first_slot) => {
                *self = Self::Many(vec![(first_idx, first_slot), (idx, Some(slot))]);
            }
            Self::Many(mut v) => {
                v.push((idx, Some(slot)));
                *self = Self::Many(v);
            }
        }
    }

    #[inline]
    fn take(&mut self, target_idx: usize) -> HybridSlot<'a> {
        match self {
            Self::One(idx, slot) if *idx == target_idx => {
                slot.take().expect("hybrid slot already consumed")
            }
            Self::Many(v) => v
                .iter_mut()
                .find(|(idx, _)| *idx == target_idx)
                .and_then(|(_, slot)| slot.take())
                .expect("hybrid slot missing"),
            _ => unreachable!("hybrid slot index mismatch"),
        }
    }
}

#[inline(never)]
#[expect(clippy::too_many_arguments)]
pub(super) fn execute_direct_fields_1<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    rname: &'a str,
    field: &'a ast::Field,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let type_resolvers = ctx.get_type_resolvers(&object_type.name);
    let is_intro_obj = is_introspection_type(&object_type.name);
    let is_query_root = object_type.name == ctx.schema.query_type_name();
    let cf = build_collected_field(
        ctx,
        object_type,
        type_resolvers,
        is_intro_obj,
        is_query_root,
        rname,
        field,
    );
    let mode = classify_owned_parent_mode(std::slice::from_ref(&cf), ctx.has_field_hooks);
    let all_leaves = !matches!(cf.leaf_kind, LeafKind::NotLeaf);
    execute_compiled_fields_step(
        ctx,
        object_type,
        parent_value,
        std::slice::from_ref(&cf),
        mode,
        all_leaves,
        &mut [],
        path,
        local,
        serial,
    )
}

#[inline(never)]
#[expect(clippy::too_many_arguments)]
pub(super) fn execute_direct_fields_2<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    r0: &'a str,
    f0: &'a ast::Field,
    r1: &'a str,
    f1: &'a ast::Field,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let type_resolvers = ctx.get_type_resolvers(&object_type.name);
    let is_intro_obj = is_introspection_type(&object_type.name);
    let is_query_root = object_type.name == ctx.schema.query_type_name();
    let cfs = [
        build_collected_field(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            r0,
            f0,
        ),
        build_collected_field(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            r1,
            f1,
        ),
    ];
    let mode = classify_owned_parent_mode(&cfs, ctx.has_field_hooks);
    let all_leaves = is_all_leaves(&cfs);
    execute_compiled_fields_step(
        ctx,
        object_type,
        parent_value,
        &cfs,
        mode,
        all_leaves,
        &mut [],
        path,
        local,
        serial,
    )
}

#[inline(never)]
#[expect(clippy::too_many_arguments)]
pub(super) fn execute_direct_fields_3<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    names: [&'a str; 3],
    fields: [&'a ast::Field; 3],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let type_resolvers = ctx.get_type_resolvers(&object_type.name);
    let is_intro_obj = is_introspection_type(&object_type.name);
    let is_query_root = object_type.name == ctx.schema.query_type_name();
    let cfs = [
        build_collected_field(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            names[0],
            fields[0],
        ),
        build_collected_field(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            names[1],
            fields[1],
        ),
        build_collected_field(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            names[2],
            fields[2],
        ),
    ];
    let mode = classify_owned_parent_mode(&cfs, ctx.has_field_hooks);
    let all_leaves = is_all_leaves(&cfs);
    execute_compiled_fields_step(
        ctx,
        object_type,
        parent_value,
        &cfs,
        mode,
        all_leaves,
        &mut [],
        path,
        local,
        serial,
    )
}

#[expect(clippy::too_many_lines)]
pub(super) fn execute_selection_set_step<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    selection_sets: &[&'a ast::SelectionSet],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    // Fast path for a single selection set: unwrap a single unconditional
    // fragment spread (e.g. `{ ...F1 }`) and handle 1–3 direct distinct fields
    // with no directives entirely on the stack (zero `Vec<CollectedField>` alloc).
    // Each arity lives in its own `#[inline(never)]` helper so debug builds do
    // not reserve stack slots for all arities in every recursive frame.
    if selection_sets.len() == 1 {
        let mut ss = selection_sets[0];
        if ss.selections.len() == 1
            && let ast::Selection::FragmentSpread(spread) = &ss.selections[0]
            && spread.directives.is_empty()
            && let Some(&frag) = ctx.fragments.get(spread.name.as_str())
            && does_fragment_type_apply(ctx.schema, object_type, frag.type_condition.as_str())
        {
            ss = &frag.selection_set;
        }

        match ss.selections.as_slice() {
            [ast::Selection::Field(f0)] if f0.directives.is_empty() => {
                let r0 = f0
                    .alias
                    .as_ref()
                    .map_or_else(|| f0.name.as_str(), ast::Name::as_str);
                return execute_direct_fields_1(
                    ctx,
                    object_type,
                    parent_value,
                    r0,
                    f0,
                    path,
                    local,
                    serial,
                );
            }
            [ast::Selection::Field(f0), ast::Selection::Field(f1)]
                if f0.directives.is_empty() && f1.directives.is_empty() =>
            {
                let r0 = f0
                    .alias
                    .as_ref()
                    .map_or_else(|| f0.name.as_str(), ast::Name::as_str);
                let r1 = f1
                    .alias
                    .as_ref()
                    .map_or_else(|| f1.name.as_str(), ast::Name::as_str);
                if r0 != r1 {
                    return execute_direct_fields_2(
                        ctx,
                        object_type,
                        parent_value,
                        r0,
                        f0,
                        r1,
                        f1,
                        path,
                        local,
                        serial,
                    );
                }
            }
            [
                ast::Selection::Field(f0),
                ast::Selection::Field(f1),
                ast::Selection::Field(f2),
            ] if f0.directives.is_empty()
                && f1.directives.is_empty()
                && f2.directives.is_empty() =>
            {
                let r0 = f0
                    .alias
                    .as_ref()
                    .map_or_else(|| f0.name.as_str(), ast::Name::as_str);
                let r1 = f1
                    .alias
                    .as_ref()
                    .map_or_else(|| f1.name.as_str(), ast::Name::as_str);
                let r2 = f2
                    .alias
                    .as_ref()
                    .map_or_else(|| f2.name.as_str(), ast::Name::as_str);
                if r0 != r1 && r0 != r2 && r1 != r2 {
                    return execute_direct_fields_3(
                        ctx,
                        object_type,
                        parent_value,
                        [r0, r1, r2],
                        [f0, f1, f2],
                        path,
                        local,
                        serial,
                    );
                }
            }
            _ => {}
        }
    }

    let collected = collect_compiled_fields(ctx, object_type, selection_sets);
    let mode = classify_owned_parent_mode(&collected, ctx.has_field_hooks);
    let all_leaves = is_all_leaves(&collected);
    execute_compiled_fields_step(
        ctx,
        object_type,
        parent_value,
        &collected,
        mode,
        all_leaves,
        &mut [],
        path,
        local,
        serial,
    )
}

#[expect(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) fn execute_compiled_fields_step<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    collected: &[CollectedField<'a>],
    mode: OwnedParentMode,
    all_leaves: bool,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    if !serial {
        if any_collected_field_wrapped(
            ctx,
            object_type,
            collected,
            path.field_depth() + 1,
            parent_value.as_ref(),
        ) {
            if collected.len() > 1 {
                return execute_compiled_fields_wrapped(
                    ctx,
                    object_type,
                    parent_value,
                    collected,
                    path,
                    local,
                );
            }
        } else if let ValueInput::Owned(Value::Typed(parent_arc)) = parent_value {
            return execute_compiled_fields_typed_dispatch(
                ctx,
                object_type,
                parent_arc,
                collected,
                mode,
                all_leaves,
                path,
                local,
            );
        } else if let ValueInput::Borrowed(Value::Typed(parent_arc)) = parent_value {
            return execute_compiled_fields_typed_dispatch(
                ctx,
                object_type,
                Arc::clone(parent_arc),
                collected,
                mode,
                all_leaves,
                path,
                local,
            );
        } else if let ValueInput::Owned(Value::Object(parent_map)) = parent_value {
            match mode {
                OwnedParentMode::AllDefault => {
                    if all_leaves {
                        if !ctx.has_field_callbacks {
                            return StepResult::Ready(execute_all_leaf_fields_owned(
                                ctx,
                                object_type,
                                parent_map,
                                collected,
                                hints,
                                path,
                            ));
                        }
                        match try_execute_all_leaf_shared_owned_with_callbacks(
                            ctx,
                            object_type,
                            parent_map,
                            collected,
                            hints,
                            path,
                            local,
                        ) {
                            Ok(val) => return StepResult::Ready(Ok(val)),
                            Err(parent_map) => {
                                return execute_compiled_fields_owned::<false>(
                                    ctx,
                                    object_type,
                                    parent_map,
                                    collected,
                                    hints,
                                    path,
                                    local,
                                );
                            }
                        }
                    }
                    return execute_compiled_fields_owned::<false>(
                        ctx,
                        object_type,
                        parent_map,
                        collected,
                        hints,
                        path,
                        local,
                    );
                }
                OwnedParentMode::AllDefaultWithTypename => {
                    return execute_compiled_fields_owned::<true>(
                        ctx,
                        object_type,
                        parent_map,
                        collected,
                        hints,
                        path,
                        local,
                    );
                }
                OwnedParentMode::HybridCustomAndDefault if !ctx.has_field_hooks => {
                    return execute_compiled_fields_hybrid_owned(
                        ctx,
                        object_type,
                        parent_map,
                        collected,
                        hints,
                        path,
                        local,
                    );
                }
                OwnedParentMode::BorrowedOnly | OwnedParentMode::HybridCustomAndDefault => {
                    return execute_compiled_fields_borrowed(
                        ctx,
                        object_type,
                        &Value::Object(parent_map),
                        collected,
                        path,
                        local,
                        false,
                    );
                }
            }
        } else if let ValueInput::Borrowed(parent_val @ Value::Object(parent_map)) = parent_value {
            return execute_compiled_fields_borrowed_object_dispatch(
                ctx,
                object_type,
                parent_val,
                parent_map,
                collected,
                mode,
                all_leaves,
                hints,
                path,
                local,
            );
        }
    }

    execute_compiled_fields_borrowed(
        ctx,
        object_type,
        parent_value.as_ref(),
        collected,
        path,
        local,
        serial,
    )
}

#[expect(clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_borrowed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: &Value,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    if serial || collected.len() <= 1 {
        let mut result_map = OrderedMap::with_capacity(collected.len());
        let mut detached_slot: Option<PendingDetachedField<'a>> = None;
        for (idx, cf) in collected.iter().enumerate() {
            if ctx.is_cancelled() {
                return StepResult::Ready(Err(NullBubble));
            }
            let step = path.with_field(cf.response_name, |field_path| {
                execute_field_step(
                    ctx,
                    object_type,
                    parent_value,
                    cf,
                    field_path,
                    local,
                    &mut detached_slot,
                )
            });
            match step {
                FieldStep::Ready(FieldOutcome::Value(val)) => {
                    result_map.push_unique(cf.response_name.to_owned(), val);
                }
                FieldStep::Ready(FieldOutcome::Omit) => {}
                FieldStep::Ready(FieldOutcome::NullBubble) => {
                    return StepResult::Ready(Err(NullBubble));
                }
                FieldStep::PendingDetached => {
                    let pd = detached_slot
                        .take()
                        .expect("PendingDetached always populates detached_slot");
                    let response_name = cf.response_name;
                    let has_remaining = idx + 1 < collected.len();
                    if !has_remaining {
                        return StepResult::Pending(Box::pin(async move {
                            let resolved = pd.fut.await;
                            match finish_resolved_saved_async(
                                ctx,
                                pd.parent_type,
                                pd.field_def,
                                pd.response_name,
                                &pd.field_def.name,
                                pd.field_nodes,
                                pd.named_return_type,
                                pd.child_selection.as_deref(),
                                pd.path,
                                &pd.local_context,
                                pd.inst_states,
                                resolved,
                            )
                            .await
                            {
                                FieldOutcome::Value(val) => {
                                    result_map.push_unique(response_name.to_owned(), val);
                                    Ok(Value::Object(result_map))
                                }
                                FieldOutcome::Omit => Ok(Value::Object(result_map)),
                                FieldOutcome::NullBubble => Err(NullBubble),
                            }
                        }));
                    }
                    let fut = pd.into_boxed(ctx);
                    return continue_serial_pending(
                        ctx,
                        object_type,
                        parent_value,
                        collected,
                        idx,
                        response_name,
                        result_map,
                        path,
                        local,
                        fut,
                    );
                }
                FieldStep::PendingFuture(fut) => {
                    let response_name = cf.response_name;
                    let has_remaining = idx + 1 < collected.len();
                    if !has_remaining {
                        return StepResult::Pending(Box::pin(async move {
                            match fut.await {
                                FieldOutcome::Value(val) => {
                                    result_map.push_unique(response_name.to_owned(), val);
                                    Ok(Value::Object(result_map))
                                }
                                FieldOutcome::Omit => Ok(Value::Object(result_map)),
                                FieldOutcome::NullBubble => Err(NullBubble),
                            }
                        }));
                    }
                    return continue_serial_pending(
                        ctx,
                        object_type,
                        parent_value,
                        collected,
                        idx,
                        response_name,
                        result_map,
                        path,
                        local,
                        fut,
                    );
                }
            }
        }
        return StepResult::Ready(Ok(Value::Object(result_map)));
    }

    // Parallel execution (queries & nested object selection sets):
    // execute all synchronous fields inline without boxing, and only box/join
    // fields that genuinely suspend.
    let mut result_map = OrderedMap::with_capacity(collected.len());
    let mut bubbled = false;
    let mut pending = PendingObjectFields::None;
    let mut detached_holder: Option<PendingDetachedField<'a>> = None;

    for cf in collected {
        if ctx.is_cancelled() {
            return StepResult::Ready(Err(NullBubble));
        }
        let mut step_detached: Option<PendingDetachedField<'a>> = None;
        let step = path.with_field(cf.response_name, |field_path| {
            let slot = if detached_holder.is_none() {
                &mut detached_holder
            } else {
                &mut step_detached
            };
            execute_field_step(ctx, object_type, parent_value, cf, field_path, local, slot)
        });
        match step {
            FieldStep::Ready(FieldOutcome::Value(val)) => {
                result_map.push_unique(cf.response_name.to_owned(), val);
            }
            FieldStep::Ready(FieldOutcome::Omit) => {}
            FieldStep::Ready(FieldOutcome::NullBubble) => {
                bubbled = true;
            }
            FieldStep::PendingDetached => {
                let slot_idx = result_map.len();
                result_map.push_unique(cf.response_name.to_owned(), Value::Null);
                pending.record_detached_from_slots(
                    ctx,
                    slot_idx,
                    &mut detached_holder,
                    &mut step_detached,
                );
            }
            FieldStep::PendingFuture(fut) => {
                let slot_idx = result_map.len();
                result_map.push_unique(cf.response_name.to_owned(), Value::Null);
                pending.push_future(ctx, slot_idx, fut, &mut detached_holder);
            }
        }
    }

    if matches!(pending, PendingObjectFields::None) {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(result_map))
        });
    }
    finalize_pending_object_results(ctx, result_map, bubbled, pending, detached_holder)
}

#[inline(never)]
pub(super) fn execute_compiled_fields_borrowed_parallel_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: &Value,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
    let mut result_map = OrderedMap::with_capacity(collected.len());
    let mut bubbled = false;
    let mut pending = PendingObjectFields::None;
    let mut detached_holder: Option<PendingDetachedField<'a>> = None;

    for cf in collected {
        if ctx.is_cancelled() {
            return HybridStep::Ready(Err(NullBubble));
        }
        let mut step_detached: Option<PendingDetachedField<'a>> = None;
        let step = path.with_field(cf.response_name, |field_path| {
            let slot = if detached_holder.is_none() {
                &mut detached_holder
            } else {
                &mut step_detached
            };
            execute_field_step(ctx, object_type, parent_value, cf, field_path, local, slot)
        });
        match step {
            FieldStep::Ready(FieldOutcome::Value(val)) => {
                result_map.push_unique(cf.response_name.to_owned(), val);
            }
            FieldStep::Ready(FieldOutcome::Omit) => {}
            FieldStep::Ready(FieldOutcome::NullBubble) => {
                bubbled = true;
            }
            FieldStep::PendingDetached => {
                let slot_idx = result_map.len();
                result_map.push_unique(cf.response_name.to_owned(), Value::Null);
                pending.record_detached_from_slots(
                    ctx,
                    slot_idx,
                    &mut detached_holder,
                    &mut step_detached,
                );
            }
            FieldStep::PendingFuture(fut) => {
                let slot_idx = result_map.len();
                result_map.push_unique(cf.response_name.to_owned(), Value::Null);
                pending.push_future(ctx, slot_idx, fut, &mut detached_holder);
            }
        }
    }

    if matches!(pending, PendingObjectFields::None) {
        return HybridStep::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(result_map))
        });
    }
    if let PendingObjectFields::OneDetached(slot_idx) = pending {
        let pending = detached_holder.expect("OneDetached always populates detached_holder");
        return HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        };
    }
    match finalize_pending_object_results(ctx, result_map, bubbled, pending, detached_holder) {
        StepResult::Ready(r) => HybridStep::Ready(r),
        StepResult::Pending(fut) => HybridStep::Pending(fut),
    }
}

#[expect(clippy::too_many_arguments)]
pub(super) fn continue_serial_pending<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: &Value,
    collected: &[CollectedField<'a>],
    idx: usize,
    response_name: &'a str,
    mut result_map: OrderedMap<String, Value>,
    path: &ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    fut: BoxFuture<'a, FieldOutcome>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let remaining: Vec<OwnedCollectedField<'a>> = collected[(idx + 1)..]
        .iter()
        .map(OwnedCollectedField::from_ref)
        .collect();
    let owned_parent = parent_value.clone();
    let owned_local = local.clone();
    let saved_path = path.to_saved();
    StepResult::Pending(Box::pin(async move {
        match fut.await {
            FieldOutcome::Value(val) => {
                result_map.push_unique(response_name.to_owned(), val);
            }
            FieldOutcome::Omit => {}
            FieldOutcome::NullBubble => return Err(NullBubble),
        }
        for rem in remaining {
            if ctx.is_cancelled() {
                return Err(NullBubble);
            }
            let rem_cf = rem.as_collected();
            let mut detached_slot: Option<PendingDetachedField<'a>> = None;
            let next_step = {
                let mut p = ExecPath::Lazy(PathNode::Saved(saved_path.as_slice()));
                p.with_field(rem_cf.response_name, |fp| {
                    execute_field_step(
                        ctx,
                        object_type,
                        &owned_parent,
                        &rem_cf,
                        fp,
                        &owned_local,
                        &mut detached_slot,
                    )
                })
            };
            let outcome = match next_step {
                FieldStep::Ready(o) => o,
                FieldStep::PendingDetached => {
                    let pd = detached_slot
                        .take()
                        .expect("PendingDetached always populates detached_slot");
                    let resolved = pd.fut.await;
                    finish_resolved_saved_async(
                        ctx,
                        pd.parent_type,
                        pd.field_def,
                        pd.response_name,
                        &pd.field_def.name,
                        pd.field_nodes,
                        pd.named_return_type,
                        pd.child_selection.as_deref(),
                        pd.path,
                        &pd.local_context,
                        pd.inst_states,
                        resolved,
                    )
                    .await
                }
                FieldStep::PendingFuture(f) => f.await,
            };
            match outcome {
                FieldOutcome::Value(val) => {
                    result_map.push_unique(rem_cf.response_name.to_owned(), val);
                }
                FieldOutcome::Omit => {}
                FieldOutcome::NullBubble => return Err(NullBubble),
            }
        }
        Ok(Value::Object(result_map))
    }))
}

pub(super) struct OwnedCollectedField<'a> {
    response_name: &'a str,
    field_name: &'a str,
    nodes: FieldNodes<'a>,
    field_def: Option<&'a FieldDef>,
    resolver: Option<&'a Arc<dyn FieldResolver>>,
    named_return_type: Option<&'a TypeDef>,
    leaf_kind: LeafKind<'a>,
    non_null: bool,
    is_aliased: bool,
    is_introspection: bool,
    child_selection: Option<Arc<CompiledSelection<'a>>>,
}

impl<'a> OwnedCollectedField<'a> {
    fn from_ref(cf: &CollectedField<'a>) -> Self {
        Self {
            response_name: cf.response_name,
            field_name: cf.field_name,
            nodes: cf.nodes.clone_ref(),
            field_def: cf.field_def,
            resolver: cf.resolver,
            named_return_type: cf.named_return_type,
            leaf_kind: cf.leaf_kind,
            non_null: cf.non_null,
            is_aliased: cf.is_aliased,
            is_introspection: cf.is_introspection,
            child_selection: cf.child_selection.clone(),
        }
    }

    fn as_collected(&self) -> CollectedField<'a> {
        CollectedField {
            response_name: self.response_name,
            field_name: self.field_name,
            nodes: self.nodes.clone_ref(),
            field_def: self.field_def,
            resolver: self.resolver,
            named_return_type: self.named_return_type,
            leaf_kind: self.leaf_kind,
            non_null: self.non_null,
            is_aliased: self.is_aliased,
            is_introspection: self.is_introspection,
            child_selection: self.child_selection.clone(),
        }
    }
}

#[inline]
pub(super) fn is_valid_enum_fast(enum_ty: &EnumType, s: &str) -> bool {
    let slice = enum_ty.values.as_slice();
    if slice.len() <= 12 {
        for (k, _) in slice {
            if fast_str_eq(k, s) {
                return true;
            }
        }
        false
    } else {
        enum_ty.values.contains_key(s)
    }
}

/// Fast read-only check whether `val` is already a valid serialized leaf value
/// for `kind` with no coercion, allocation, or error needed.
#[expect(clippy::inline_always)]
#[inline(always)]
pub(super) fn is_valid_leaf_fast(kind: LeafKind<'_>, val: &Value) -> bool {
    match kind {
        LeafKind::String | LeafKind::Id => matches!(val, Value::String(_) | Value::SharedStr(_)),
        LeafKind::Int => matches!(val, Value::Int(i) if i32::try_from(*i).is_ok()),
        LeafKind::Float => matches!(val, Value::Float(f) if f.is_finite()),
        LeafKind::Boolean => matches!(val, Value::Boolean(_)),
        LeafKind::Enum(enum_ty) => matches!(val, Value::Enum(s) if is_valid_enum_fast(enum_ty, s)),
        LeafKind::CustomScalar(scalar) => scalar.coercer.is_none() && !val.is_null(),
        LeafKind::NotLeaf => false,
    }
}

#[cold]
#[inline(never)]
pub(super) fn push_non_null_error_for_field<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
) {
    let err_path = path.with_field(cf.response_name, |fp| fp.to_vec());
    push_non_null_error(
        ctx,
        &object_type.name,
        cf.field_name,
        cf.nodes.first().span,
        err_path,
    );
}

/// Cold path for leaf serialization when `val` is null, needs coercion (e.g.
/// `Int` -> `ID`, `String` -> `Enum`), uses a custom scalar coercer, or fails
/// validation. Mutates `val` in place and returns `true` on `NullBubble`.
#[cold]
#[inline(never)]
pub(super) fn finish_leaf_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
    val: &mut Value,
) -> bool {
    if val.is_null() {
        if cf.non_null {
            push_non_null_error_for_field(ctx, object_type, cf, path);
            return true;
        }
        return false;
    }
    let type_def = cf
        .named_return_type
        .expect("leaf field always has named_return_type");
    let owned = std::mem::replace(val, Value::Null);
    match serialize_leaf_value_owned(type_def, owned) {
        Ok(v) => {
            *val = v;
            false
        }
        Err(err) => {
            let err_path = path.with_field(cf.response_name, |fp| fp.to_vec());
            let gql_err = err.into_graphql_error(ctx.location(cf.nodes.first().span), err_path);
            ctx.push_error(gql_err);
            cf.non_null
        }
    }
}

/// Find `field_name` in `raw[idx..]` using `hints[idx]` first, updating the
/// hint on a miss.
#[expect(clippy::inline_always)]
#[inline(always)]
pub(super) fn find_entry_with_hint(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let h = hints.get(idx).copied().unwrap_or(idx);
    if h >= idx && h < raw.len() && fast_str_eq(&raw[h].0, field_name) {
        return Some(h);
    }
    find_entry_miss(raw, idx, field_name, hints)
}

#[cold]
#[inline(never)]
pub(super) fn find_entry_miss(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let pos = raw
        .get(idx..)?
        .iter()
        .position(|(k, _)| fast_str_eq(k, field_name))
        .map(|rel| idx + rel)?;
    if let Some(slot) = hints.get_mut(idx) {
        *slot = pos;
    }
    Some(pos)
}

/// Overwrite `raw[idx]`'s key with `name`, reusing an existing string buffer
/// (picking a sufficiently large spare buffer in `raw[idx..]` when available)
/// so renaming a discarded field into a custom resolver's key allocates zero
/// memory.
#[inline]
pub(super) fn reuse_spare_key_in_place(raw: &mut [(String, Value)], idx: usize, name: &str) {
    if raw[idx].0 == name {
        return;
    }
    if raw[idx].0.capacity() < name.len()
        && let Some(rel) = raw[(idx + 1)..]
            .iter()
            .position(|(k, _)| k.capacity() >= name.len())
    {
        raw.swap(idx, idx + 1 + rel);
    }
    raw[idx].0.clear();
    raw[idx].0.push_str(name);
}

/// Zero-allocation, zero-clone tight fast path for owned objects whose
/// collected fields are all unique, argument-free, default-resolved leaves
/// with no instrumentation active.
///
/// Compacts `parent_map`'s existing `Vec<(String, Value)>` in place using
/// per-list `hints` so subsets and reordered field selections never allocate a
/// second `Vec` or linearly scan keys after the first element.
/// In-place core of [`execute_all_leaf_fields_owned`]: compacts `raw` and
/// validates every leaf field without moving the owning `Value::Object`.
/// Returns `true` if a non-null error bubbled up.
#[inline]
pub(super) fn execute_all_leaf_entries_in_place<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    raw: &mut Vec<(String, Value)>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> bool {
    let n = collected.len();
    let mut bubbled = false;

    for (idx, cf) in collected.iter().enumerate() {
        if let Some(pos) = find_entry_with_hint(raw, idx, cf.field_name, hints) {
            if pos != idx {
                raw.swap(idx, pos);
            }
            if cf.is_aliased {
                raw[idx].0.clear();
                raw[idx].0.push_str(cf.response_name);
            }
            if !is_valid_leaf_fast(cf.leaf_kind, &raw[idx].1)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw[idx].1)
            {
                bubbled = true;
            }
        } else {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            raw.push((key, Value::Null));
            let last = raw.len() - 1;
            if idx != last {
                raw.swap(idx, last);
            }
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
        }
    }

    if !bubbled {
        raw.truncate(n);
    }
    bubbled
}

/// Read-only hint lookup across the full slice `raw` (entries are never swapped).
#[expect(clippy::inline_always)]
#[inline(always)]
pub(super) fn find_entry_with_hint_ro(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let h = hints.get(idx).copied().unwrap_or(idx);
    if h < raw.len() && fast_str_eq(&raw[h].0, field_name) {
        return Some(h);
    }
    find_entry_miss_ro(raw, idx, field_name, hints)
}

#[cold]
#[inline(never)]
pub(super) fn find_entry_miss_ro(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let pos = raw.iter().position(|(k, _)| fast_str_eq(k, field_name))?;
    if let Some(slot) = hints.get_mut(idx) {
        *slot = pos;
    }
    Some(pos)
}

/// Outcome of validating a shared read-only all-leaf object against `collected`.
pub(super) enum SharedLeafPlan {
    Narrow {
        start: u32,
        end: u32,
    },
    Project {
        indices: [u8; crate::map::PROJECTED_INLINE_CAP],
        len: u8,
    },
    Empty,
    Fallback,
}

/// Validate a shared read-only slice in a tight loop without touching `Arc`
/// refcounts. Returns a plan that mutates `parent_map` in place when all fields
/// are unaliased, present, and valid leaves.
#[expect(clippy::cast_possible_truncation, clippy::inline_always)]
#[inline(always)]
pub(super) fn plan_all_leaf_shared(
    active: &[(String, Value)],
    start: usize,
    end: usize,
    collected: &[CollectedField<'_>],
    hints: &mut [usize],
    any_alias: bool,
) -> SharedLeafPlan {
    let n = collected.len();
    if n == 0 {
        return SharedLeafPlan::Empty;
    }
    if any_alias {
        return SharedLeafPlan::Fallback;
    }
    let mut indices = [0u8; crate::map::PROJECTED_INLINE_CAP];
    let can_project = n <= crate::map::PROJECTED_INLINE_CAP && end <= 256;
    let mut first_abs = 0usize;
    let mut contiguous = n <= crate::map::INDEX_THRESHOLD;
    let active_len = active.len();
    let has_hints = hints.len() >= n;

    for (idx, cf) in collected.iter().enumerate() {
        let h = if has_hints { hints[idx] } else { idx };
        let rel_pos = if h < active_len && fast_str_eq(&active[h].0, cf.field_name) {
            h
        } else if let Some(pos) = find_entry_miss_ro(active, idx, cf.field_name, hints) {
            pos
        } else {
            return SharedLeafPlan::Fallback;
        };
        if !is_valid_leaf_fast(cf.leaf_kind, &active[rel_pos].1) {
            return SharedLeafPlan::Fallback;
        }
        let abs_pos = start + rel_pos;
        if idx == 0 {
            first_abs = abs_pos;
        } else if abs_pos != first_abs + idx {
            contiguous = false;
        }
        if can_project {
            indices[idx] = abs_pos as u8;
        }
    }

    if contiguous {
        SharedLeafPlan::Narrow {
            start: first_abs as u32,
            end: (first_abs + n) as u32,
        }
    } else if can_project {
        SharedLeafPlan::Project {
            indices,
            len: n as u8,
        }
    } else {
        SharedLeafPlan::Fallback
    }
}

#[cold]
#[inline(never)]
pub(super) fn execute_all_leaf_shared_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &mut OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> bool {
    let Some((data, start, end)) = parent_map.as_shared_slice() else {
        return parent_map.mutate_entries_unique(|raw| {
            execute_all_leaf_entries_in_place(ctx, object_type, raw, collected, hints, path)
        });
    };
    let active = &data[start..end];
    let mut out = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    for (idx, cf) in collected.iter().enumerate() {
        if let Some(rel_pos) = find_entry_with_hint_ro(active, idx, cf.field_name, hints) {
            let mut val = active[rel_pos].1.clone();
            if !is_valid_leaf_fast(cf.leaf_kind, &val)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut val)
            {
                bubbled = true;
            }
            if !bubbled {
                let key = if cf.is_aliased {
                    cf.response_name.to_owned()
                } else {
                    active[rel_pos].0.clone()
                };
                out.push((key, val));
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
            if !bubbled {
                out.push((cf.response_name.to_owned(), Value::Null));
            }
        }
    }
    if !bubbled {
        *parent_map = OrderedMap::from_unique_entries(out);
    }
    bubbled
}

#[inline]
pub(super) fn take_spare_key(spare_slice: &mut [(String, Value)], response_name: &str) -> String {
    let need = response_name.len();
    for (k, _) in spare_slice {
        if k.capacity() >= need && !k.is_empty() {
            let mut reused = std::mem::take(k);
            reused.clear();
            reused.push_str(response_name);
            return reused;
        }
    }
    response_name.to_owned()
}

#[cold]
#[inline(never)]
pub(super) fn finish_unique_shared_missing_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    active: &mut [(String, Value)],
    missing_idx: usize,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    mut bubbled: bool,
) -> Option<OrderedMap<String, Value>> {
    let n = collected.len();
    let mut out = if bubbled {
        Vec::new()
    } else {
        let mut v = Vec::with_capacity(n);
        for entry in &mut active[..missing_idx] {
            v.push(std::mem::replace(entry, (String::new(), Value::Null)));
        }
        v
    };

    let cf_missing = &collected[missing_idx];
    if cf_missing.non_null {
        push_non_null_error_for_field(ctx, object_type, cf_missing, path);
        bubbled = true;
    }
    if !bubbled {
        out.push((String::new(), Value::Null));
    }

    let mut rem_start = missing_idx;
    for cf in &collected[missing_idx + 1..] {
        if let Some(rel) = active[rem_start..]
            .iter()
            .position(|(k, _)| fast_str_eq(k, cf.field_name))
        {
            let pos = rem_start + rel;
            let (mut k, mut v) = std::mem::replace(&mut active[pos], (String::new(), Value::Null));
            if pos != rem_start {
                active.swap(rem_start, pos);
            }
            rem_start += 1;
            if !is_valid_leaf_fast(cf.leaf_kind, &v)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut v)
            {
                bubbled = true;
            }
            if !bubbled {
                if cf.is_aliased {
                    k.clear();
                    k.push_str(cf.response_name);
                }
                out.push((k, v));
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
            if !bubbled {
                out.push((String::new(), Value::Null));
            }
        }
    }

    if bubbled {
        return None;
    }
    for (entry, cf) in out[missing_idx..].iter_mut().zip(&collected[missing_idx..]) {
        if entry.0.is_empty() {
            entry.0 = take_spare_key(&mut active[rem_start..], cf.response_name);
        }
    }
    Some(OrderedMap::from_unique_entries(out))
}

#[cold]
#[inline(never)]
pub(super) fn execute_all_leaf_unique_shared_grow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    active: &mut [(String, Value)],
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Option<OrderedMap<String, Value>> {
    let n = collected.len();
    let mut out = Vec::with_capacity(n);
    let mut bubbled = false;
    let mut any_missing = false;
    let mut rem_start = 0usize;

    for cf in collected {
        if let Some(rel) = active[rem_start..]
            .iter()
            .position(|(k, _)| fast_str_eq(k, cf.field_name))
        {
            let pos = rem_start + rel;
            let (mut k, mut v) = std::mem::replace(&mut active[pos], (String::new(), Value::Null));
            if pos != rem_start {
                active.swap(rem_start, pos);
            }
            rem_start += 1;
            if !is_valid_leaf_fast(cf.leaf_kind, &v)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut v)
            {
                bubbled = true;
            }
            if !bubbled {
                if cf.is_aliased {
                    k.clear();
                    k.push_str(cf.response_name);
                }
                out.push((k, v));
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
            if !bubbled {
                any_missing = true;
                out.push((String::new(), Value::Null));
            }
        }
    }

    if bubbled {
        return None;
    }
    if any_missing {
        for (entry, cf) in out.iter_mut().zip(collected) {
            if entry.0.is_empty() {
                entry.0 = take_spare_key(&mut active[rem_start..], cf.response_name);
            }
        }
    }
    Some(OrderedMap::from_unique_entries(out))
}

/// Complete all-leaf default fields directly on `parent_map`, using in-place
/// compaction for uniquely-owned maps (`Linear` or uniquely-owned `SharedSlice`)
/// and zero-allocation, zero-refcount-churn slicing/projection for shared maps.
#[inline]
#[expect(clippy::cast_possible_truncation, clippy::too_many_lines)]
pub(super) fn execute_all_leaf_map_in_place<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &mut OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    any_alias: bool,
) -> bool {
    match parent_map.leaf_access_mut() {
        crate::map::LeafMapAccess::ReadOnlyShared { data, start, end } => {
            match plan_all_leaf_shared(&data[start..end], start, end, collected, hints, any_alias) {
                SharedLeafPlan::Narrow {
                    start: new_start,
                    end: new_end,
                } => {
                    parent_map.narrow_shared_slice(new_start, new_end);
                    false
                }
                SharedLeafPlan::Project { indices, len } => {
                    parent_map.convert_shared_to_projected(indices, len);
                    false
                }
                SharedLeafPlan::Empty => {
                    *parent_map = OrderedMap::new();
                    false
                }
                SharedLeafPlan::Fallback => execute_all_leaf_shared_slow(
                    ctx,
                    object_type,
                    parent_map,
                    collected,
                    hints,
                    path,
                ),
            }
        }
        crate::map::LeafMapAccess::Owned(raw) => {
            if raw.len() <= crate::map::INDEX_THRESHOLD
                && collected.len() <= crate::map::INDEX_THRESHOLD
            {
                return execute_all_leaf_entries_in_place(
                    ctx,
                    object_type,
                    raw,
                    collected,
                    hints,
                    path,
                );
            }
            parent_map.mutate_entries_unique(|raw| {
                execute_all_leaf_entries_in_place(ctx, object_type, raw, collected, hints, path)
            })
        }
        crate::map::LeafMapAccess::UniqueShared { slice, start, end } => {
            let active = &mut slice[start as usize..*end as usize];
            let n = collected.len();
            if n <= active.len() {
                let mut bubbled = false;
                let mut replaced: Option<Option<OrderedMap<String, Value>>> = None;
                for (idx, cf) in collected.iter().enumerate() {
                    if let Some(pos) = find_entry_with_hint(active, idx, cf.field_name, hints) {
                        if pos != idx {
                            active.swap(idx, pos);
                        }
                        if cf.is_aliased {
                            active[idx].0.clear();
                            active[idx].0.push_str(cf.response_name);
                        }
                        if !is_valid_leaf_fast(cf.leaf_kind, &active[idx].1)
                            && finish_leaf_slow(ctx, object_type, cf, path, &mut active[idx].1)
                        {
                            bubbled = true;
                        }
                    } else {
                        replaced = Some(finish_unique_shared_missing_slow(
                            ctx,
                            object_type,
                            active,
                            idx,
                            collected,
                            path,
                            bubbled,
                        ));
                        break;
                    }
                }
                if let Some(maybe_map) = replaced {
                    if let Some(map) = maybe_map {
                        *parent_map = map;
                        return false;
                    }
                    return true;
                }
                if !bubbled {
                    for entry in &mut active[n..] {
                        entry.0 = String::new();
                        entry.1 = Value::Null;
                    }
                    *end = start + n as u32;
                }
                return bubbled;
            }
            match execute_all_leaf_unique_shared_grow(ctx, object_type, active, collected, path) {
                Some(map) => {
                    *parent_map = map;
                    false
                }
                None => true,
            }
        }
        crate::map::LeafMapAccess::Other => parent_map.mutate_entries_unique(|raw| {
            execute_all_leaf_entries_in_place(ctx, object_type, raw, collected, hints, path)
        }),
    }
}

/// Fire `on_field_start` / `on_field_end` callbacks synchronously for a
/// validated default leaf field without cloning the field value or allocating
/// an output map.
#[inline]
fn fire_leaf_field_callbacks<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    cf: &CollectedField<'a>,
    val: &Value,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) {
    let field_def = cf.field_def.expect("AllDefault guarantees field_def");
    path.with_field(cf.response_name, |field_path| {
        let p = field_path.as_cow();
        let mut inst_ctx = FieldInstrumentationContext {
            execution_id: ctx.execution_id,
            parent_type: object_type,
            field_def,
            response_name: cf.response_name,
            path: p.as_ref(),
            has_custom_resolver: false,
            data: ctx.data,
            local_context: local,
            extensions: ctx.extensions,
            request_state: None,
        };
        let inst_states = InstStates::start(
            ctx.instrumentations,
            ctx.field_cb_mask,
            ctx.request_states,
            &mut inst_ctx,
        );
        inst_states.end(
            ctx.instrumentations,
            ctx.field_cb_mask,
            ctx.request_states,
            &mut inst_ctx,
            Ok(val),
        );
    });
}

/// Zero-copy all-leaf fast path for owned `SharedSlice` maps when field
/// callbacks (`on_field_start` / `on_field_end`) are active: validates the
/// slice, fires callbacks in selection order against the backing values, and
/// narrows/projects the map in place without allocating.
#[inline]
fn try_execute_all_leaf_shared_owned_with_callbacks<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> Result<Value, OrderedMap<String, Value>> {
    let any_alias = collected.iter().any(|cf| cf.is_aliased);
    let plan = match parent_map.as_shared_slice() {
        Some((data, start, end)) => {
            let plan =
                plan_all_leaf_shared(&data[start..end], start, end, collected, hints, any_alias);
            match plan {
                SharedLeafPlan::Narrow {
                    start: new_start,
                    end: _,
                } => {
                    for (i, cf) in collected.iter().enumerate() {
                        fire_leaf_field_callbacks(
                            ctx,
                            object_type,
                            cf,
                            &data[new_start as usize + i].1,
                            path,
                            local,
                        );
                    }
                }
                SharedLeafPlan::Project { indices, len: _ } => {
                    for (i, cf) in collected.iter().enumerate() {
                        fire_leaf_field_callbacks(
                            ctx,
                            object_type,
                            cf,
                            &data[indices[i] as usize].1,
                            path,
                            local,
                        );
                    }
                }
                SharedLeafPlan::Empty | SharedLeafPlan::Fallback => {}
            }
            plan
        }
        None => SharedLeafPlan::Fallback,
    };
    match plan {
        SharedLeafPlan::Narrow {
            start: new_start,
            end: new_end,
        } => {
            parent_map.narrow_shared_slice(new_start, new_end);
            Ok(Value::Object(parent_map))
        }
        SharedLeafPlan::Project { indices, len } => {
            parent_map.convert_shared_to_projected(indices, len);
            Ok(Value::Object(parent_map))
        }
        SharedLeafPlan::Empty => Ok(Value::empty_object()),
        SharedLeafPlan::Fallback => Err(parent_map),
    }
}

/// Zero-copy all-leaf fast path for borrowed `SharedSlice` maps when field
/// callbacks (`on_field_start` / `on_field_end`) are active.
#[inline]
fn try_execute_all_leaf_shared_borrowed_with_callbacks<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> Option<Value> {
    let (data, start, end) = parent_map.as_shared_slice()?;
    let any_alias = collected.iter().any(|cf| cf.is_aliased);
    match plan_all_leaf_shared(&data[start..end], start, end, collected, hints, any_alias) {
        SharedLeafPlan::Narrow {
            start: new_start,
            end: new_end,
        } => {
            for (i, cf) in collected.iter().enumerate() {
                fire_leaf_field_callbacks(
                    ctx,
                    object_type,
                    cf,
                    &data[new_start as usize + i].1,
                    path,
                    local,
                );
            }
            Some(Value::Object(OrderedMap::from_shared_slice(
                Arc::clone(data),
                new_start,
                new_end,
            )))
        }
        SharedLeafPlan::Project { indices, len } => {
            for (i, cf) in collected.iter().enumerate() {
                fire_leaf_field_callbacks(
                    ctx,
                    object_type,
                    cf,
                    &data[indices[i] as usize].1,
                    path,
                    local,
                );
            }
            Some(Value::Object(OrderedMap::from_projected(
                Arc::clone(data),
                indices,
                len,
            )))
        }
        SharedLeafPlan::Empty => Some(Value::empty_object()),
        SharedLeafPlan::Fallback => None,
    }
}

pub(super) fn execute_all_leaf_fields_owned<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Result<Value, NullBubble> {
    let any_alias = collected.iter().any(|cf| cf.is_aliased);
    if execute_all_leaf_map_in_place(
        ctx,
        object_type,
        &mut parent_map,
        collected,
        hints,
        path,
        any_alias,
    ) {
        return Err(NullBubble);
    }
    Ok(Value::Object(parent_map))
}

/// Complete all-leaf default fields from a borrowed [`OrderedMap`], returning a
/// zero-copy `SharedSlice` or `Projected` view (single `Arc::clone`, zero heap
/// allocations) whenever `parent_map` is a `SharedSlice` and all selected fields
/// are unaliased valid leaves.
#[inline]
pub(super) fn execute_all_leaf_fields_borrowed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    any_alias: bool,
) -> Result<Value, NullBubble> {
    if let Some((data, start, end)) = parent_map.as_shared_slice() {
        match plan_all_leaf_shared(&data[start..end], start, end, collected, hints, any_alias) {
            SharedLeafPlan::Narrow {
                start: new_start,
                end: new_end,
            } => {
                return Ok(Value::Object(OrderedMap::from_shared_slice(
                    Arc::clone(data),
                    new_start,
                    new_end,
                )));
            }
            SharedLeafPlan::Project { indices, len } => {
                return Ok(Value::Object(OrderedMap::from_projected(
                    Arc::clone(data),
                    indices,
                    len,
                )));
            }
            SharedLeafPlan::Empty => return Ok(Value::empty_object()),
            SharedLeafPlan::Fallback => {}
        }
    }
    execute_all_leaf_borrowed_slow(ctx, object_type, parent_map, collected, hints, path)
}

#[inline(never)]
pub(super) fn execute_all_leaf_borrowed_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Result<Value, NullBubble> {
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut out = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    for (idx, cf) in collected.iter().enumerate() {
        let entry_val = if let Some(slice) = active {
            find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
        } else {
            parent_map.get_str(cf.field_name)
        };
        if let Some(raw_val) = entry_val {
            if is_valid_leaf_fast(cf.leaf_kind, raw_val) {
                if !bubbled {
                    out.push((cf.response_name.to_owned(), raw_val.clone()));
                }
            } else {
                let mut val = raw_val.clone();
                if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                    bubbled = true;
                }
                if !bubbled {
                    out.push((cf.response_name.to_owned(), val));
                }
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
            if !bubbled {
                out.push((cf.response_name.to_owned(), Value::Null));
            }
        }
    }
    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::Object(OrderedMap::from_unique_entries(out)))
    }
}

/// Convert a borrowed field value from a shared/borrowed parent into a
/// [`ValueInput`], cloning `SharedSlice`/`Projected`/`Typed` handles in O(1)
/// (zero heap allocation) so nested all-leaf objects can narrow/project
/// zero-copy and nested objects keep owned fast paths.
#[inline]
pub(super) fn shared_child_input(entry_val: &Value) -> ValueInput<'_> {
    match entry_val {
        Value::Object(map) if map.is_shared_or_projected() => {
            ValueInput::Owned(Value::Object(map.clone()))
        }
        Value::Typed(arc) => ValueInput::Owned(Value::Typed(Arc::clone(arc))),
        other => ValueInput::Borrowed(other),
    }
}

/// Out-of-line dispatch for borrowed `Value::Object` parents so
/// [`execute_compiled_fields_step`] stays compact on owned hot paths.
#[expect(clippy::too_many_arguments)]
#[inline(never)]
pub(super) fn execute_compiled_fields_borrowed_object_dispatch<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    mode: OwnedParentMode,
    all_leaves: bool,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match mode {
        OwnedParentMode::AllDefault => {
            if all_leaves {
                if !ctx.has_field_callbacks {
                    let any_alias = collected.iter().any(|cf| cf.is_aliased);
                    return StepResult::Ready(execute_all_leaf_fields_borrowed(
                        ctx,
                        object_type,
                        parent_map,
                        collected,
                        hints,
                        path,
                        any_alias,
                    ));
                }
                if let Some(val) = try_execute_all_leaf_shared_borrowed_with_callbacks(
                    ctx,
                    object_type,
                    parent_map,
                    collected,
                    hints,
                    path,
                    local,
                ) {
                    return StepResult::Ready(Ok(val));
                }
            }
            execute_compiled_fields_shared::<false>(
                ctx,
                object_type,
                parent_map,
                collected,
                hints,
                path,
                local,
            )
        }
        OwnedParentMode::AllDefaultWithTypename => execute_compiled_fields_shared::<true>(
            ctx,
            object_type,
            parent_map,
            collected,
            hints,
            path,
            local,
        ),
        OwnedParentMode::HybridCustomAndDefault if !ctx.has_field_hooks => {
            execute_compiled_fields_hybrid_borrowed(
                ctx,
                object_type,
                parent_val,
                parent_map,
                collected,
                hints,
                path,
                local,
            )
        }
        OwnedParentMode::BorrowedOnly | OwnedParentMode::HybridCustomAndDefault => {
            execute_compiled_fields_borrowed(
                ctx,
                object_type,
                parent_val,
                collected,
                path,
                local,
                false,
            )
        }
    }
}

/// Out-of-line dispatch for owned [`Value::Typed`] parents so the recursive
/// [`execute_compiled_fields_step`] frame stays compact in debug builds.
#[expect(clippy::too_many_arguments)]
#[inline(never)]
pub(super) fn execute_compiled_fields_typed_dispatch<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_arc: Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    mode: OwnedParentMode,
    all_leaves: bool,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match mode {
        OwnedParentMode::AllDefault => {
            if all_leaves && !ctx.has_field_callbacks {
                return StepResult::Ready(execute_all_leaf_fields_typed(
                    ctx,
                    object_type,
                    &mut parent_arc,
                    collected,
                    path,
                ));
            }
            execute_compiled_fields_typed::<false>(
                ctx,
                object_type,
                parent_arc,
                collected,
                path,
                local,
            )
        }
        OwnedParentMode::AllDefaultWithTypename => execute_compiled_fields_typed::<true>(
            ctx,
            object_type,
            parent_arc,
            collected,
            path,
            local,
        ),
        OwnedParentMode::HybridCustomAndDefault if !ctx.has_field_hooks => {
            execute_compiled_fields_hybrid_typed(
                ctx,
                object_type,
                parent_arc,
                collected,
                path,
                local,
            )
        }
        OwnedParentMode::BorrowedOnly | OwnedParentMode::HybridCustomAndDefault => {
            execute_compiled_fields_borrowed(
                ctx,
                object_type,
                &Value::Typed(parent_arc),
                collected,
                path,
                local,
                false,
            )
        }
    }
}

/// Access to a [`TypedObject`] after checking `Arc::get_mut` once: moves
/// fields out when uniquely owned, otherwise borrows.
pub(super) enum TypedAccess<'a> {
    Unique(&'a mut dyn TypedObject),
    Shared(&'a dyn TypedObject),
}

impl TypedAccess<'_> {
    #[inline]
    fn read(&mut self, field_name: &str) -> Value {
        match self {
            Self::Unique(obj) => obj.take_field(field_name).unwrap_or(Value::Null),
            Self::Shared(obj) => obj
                .field(field_name)
                .map_or(Value::Null, ObjectField::into_value),
        }
    }

    /// Read a nested (non-leaf) field as a [`ValueInput`]: moves it out when
    /// uniquely owned, otherwise borrows it from the shared object instead of
    /// deep-cloning the whole subtree.
    #[inline]
    fn read_input(&mut self, field_name: &str) -> ValueInput<'_> {
        match self {
            Self::Unique(obj) => {
                ValueInput::Owned(obj.take_field(field_name).unwrap_or(Value::Null))
            }
            Self::Shared(obj) => typed_default_field(*obj, field_name),
        }
    }
}

/// Fast path for owned [`Value::Typed`] objects whose collected fields are all
/// unique, argument-free, default-resolved leaves. Moves field values out via
/// `take_field` when the executor owns the sole `Arc` reference.
pub(super) fn execute_all_leaf_fields_typed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_arc: &mut Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Result<Value, NullBubble> {
    let mut raw = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    let unique = Arc::get_mut(parent_arc);

    if let Some(obj) = unique {
        for cf in collected {
            match obj.take_field(cf.field_name) {
                Some(mut val) => {
                    if !is_valid_leaf_fast(cf.leaf_kind, &val)
                        && finish_leaf_slow(ctx, object_type, cf, path, &mut val)
                    {
                        bubbled = true;
                    }
                    if !bubbled {
                        raw.push((cf.response_name.to_owned(), val));
                    }
                }
                None => {
                    if cf.non_null {
                        push_non_null_error_for_field(ctx, object_type, cf, path);
                        bubbled = true;
                    } else if !bubbled {
                        raw.push((cf.response_name.to_owned(), Value::Null));
                    }
                }
            }
        }
    } else {
        for cf in collected {
            match parent_arc.field(cf.field_name) {
                Some(field) => {
                    let mut val = field.into_value();
                    if !is_valid_leaf_fast(cf.leaf_kind, &val)
                        && finish_leaf_slow(ctx, object_type, cf, path, &mut val)
                    {
                        bubbled = true;
                    }
                    if !bubbled {
                        raw.push((cf.response_name.to_owned(), val));
                    }
                }
                None => {
                    if cf.non_null {
                        push_non_null_error_for_field(ctx, object_type, cf, path);
                        bubbled = true;
                    } else if !bubbled {
                        raw.push((cf.response_name.to_owned(), Value::Null));
                    }
                }
            }
        }
    }

    if bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::Object(OrderedMap::from_unique_entries(raw)))
    }
}

/// Fast path for owned [`Value::Typed`] objects when all collected fields are
/// unique, argument-free, default-resolved fields (possibly with nested objects,
/// lists, `__typename`, or field instrumentation).
#[expect(clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_typed<'a, const HAS_TYPENAME: bool>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_arc: Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let has_inst = ctx.has_field_callbacks;
    let mut raw = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    let mut pending = PendingFutures::None;
    let mut typed_access = match Arc::get_mut(&mut parent_arc) {
        Some(obj) => TypedAccess::Unique(obj),
        None => TypedAccess::Shared(parent_arc.as_ref()),
    };

    for (idx, cf) in collected.iter().enumerate() {
        if HAS_TYPENAME && cf.is_introspection {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            let val = if bubbled {
                Value::Null
            } else {
                Value::String(object_type.name.clone())
            };
            raw.push((key, val));
            continue;
        }

        if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            let mut raw_val = typed_access.read(cf.field_name);
            if !is_valid_leaf_fast(cf.leaf_kind, &raw_val)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw_val)
            {
                bubbled = true;
            }
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            raw.push((key, raw_val));
            continue;
        }

        let field_def = cf.field_def.expect("AllDefault guarantees field_def");
        let child_input = typed_access.read_input(cf.field_name);
        let step = path.with_field(cf.response_name, |field_path| {
            let inst_states = if has_inst {
                let p = field_path.as_cow();
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type: object_type,
                    field_def,
                    response_name: cf.response_name,
                    path: p.as_ref(),
                    has_custom_resolver: false,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                InstStates::start(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                )
            } else {
                InstStates::None
            };
            let local_tree =
                RootFieldLocal::for_default_field(ctx.root_field_local, cf.field_name, || {
                    field_path.field_depth()
                });
            finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                inst_states,
                Ok((child_input, local_tree)),
            )
        });
        let key = if bubbled {
            String::new()
        } else {
            cf.response_name.to_owned()
        };
        match step {
            StepResult::Ready(FieldOutcome::Value(val)) => {
                raw.push((key, val));
            }
            StepResult::Ready(FieldOutcome::Omit) => {
                raw.push((key, Value::Null));
            }
            StepResult::Ready(FieldOutcome::NullBubble) => {
                bubbled = true;
                raw.push((String::new(), Value::Null));
            }
            StepResult::Pending(fut) => {
                raw.push((key, Value::Null));
                pending.push(idx, fut);
            }
        }
    }

    if matches!(pending, PendingFutures::None) {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(OrderedMap::from_unique_entries(raw)))
        });
    }
    let result_map = OrderedMap::from_unique_entries(raw);
    finalize_pending_futures(result_map, bubbled, pending)
}

/// Fast execution path for shared/borrowed `Value::Object` parents when all
/// collected fields are unique, argument-free, default-resolved fields (with
/// nested objects, lists, `__typename`, or field instrumentation).
///
/// Clones only the selected leaf entries using `hints` and `is_valid_leaf_fast`
/// and passes O(1)-cloned shared child objects / borrowed child lists downstream.
#[inline(never)]
#[expect(clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_shared<'a, const HAS_TYPENAME: bool>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let has_inst = ctx.has_field_callbacks;
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut out: Vec<(String, Value)> = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    let mut pending = PendingFutures::None;

    for (idx, cf) in collected.iter().enumerate() {
        if HAS_TYPENAME && cf.is_introspection {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            let val = if bubbled {
                Value::Null
            } else {
                Value::String(object_type.name.clone())
            };
            out.push((key, val));
            continue;
        }

        let entry_val = if let Some(slice) = active {
            find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
        } else {
            parent_map.get_str(cf.field_name)
        };

        if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            if let Some(raw_val) = entry_val {
                if is_valid_leaf_fast(cf.leaf_kind, raw_val) {
                    if bubbled {
                        out.push((String::new(), Value::Null));
                    } else {
                        out.push((cf.response_name.to_owned(), raw_val.clone()));
                    }
                } else {
                    let mut val = raw_val.clone();
                    if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                        bubbled = true;
                    }
                    if bubbled {
                        out.push((String::new(), Value::Null));
                    } else {
                        out.push((cf.response_name.to_owned(), val));
                    }
                }
            } else {
                if cf.non_null {
                    push_non_null_error_for_field(ctx, object_type, cf, path);
                    bubbled = true;
                }
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, Value::Null));
            }
            continue;
        }

        let field_def = cf.field_def.expect("AllDefault guarantees field_def");
        let child_input = match entry_val {
            Some(v) => shared_child_input(v),
            None => ValueInput::Borrowed(&NULL_VALUE),
        };
        let step = path.with_field(cf.response_name, |field_path| {
            let inst_states = if has_inst {
                let p = field_path.as_cow();
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type: object_type,
                    field_def,
                    response_name: cf.response_name,
                    path: p.as_ref(),
                    has_custom_resolver: false,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                InstStates::start(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                )
            } else {
                InstStates::None
            };
            let local_tree =
                RootFieldLocal::for_default_field(ctx.root_field_local, cf.field_name, || {
                    field_path.field_depth()
                });
            finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                inst_states,
                Ok((child_input, local_tree)),
            )
        });
        match step {
            StepResult::Ready(FieldOutcome::Value(val)) => {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, val));
            }
            StepResult::Ready(FieldOutcome::Omit) => {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, Value::Null));
            }
            StepResult::Ready(FieldOutcome::NullBubble) => {
                bubbled = true;
                out.push((String::new(), Value::Null));
            }
            StepResult::Pending(fut) => {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, Value::Null));
                pending.push(idx, fut);
            }
        }
    }

    if matches!(pending, PendingFutures::None) {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(OrderedMap::from_unique_entries(out)))
        });
    }
    let result_map = OrderedMap::from_unique_entries(out);
    finalize_pending_futures(result_map, bubbled, pending)
}

#[inline]
pub(super) fn owned_peak_capacity<const HAS_TYPENAME: bool>(
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'_>],
) -> usize {
    let len = parent_map.len();
    let mut extra = 0usize;
    if let Some(slice) = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD)
    {
        for cf in collected {
            let key = if HAS_TYPENAME && cf.is_introspection {
                "__typename"
            } else {
                cf.field_name
            };
            if !slice.iter().any(|(k, _)| fast_str_eq(k, key)) {
                extra += 1;
            }
        }
    } else {
        for cf in collected {
            let key = if HAS_TYPENAME && cf.is_introspection {
                "__typename"
            } else {
                cf.field_name
            };
            if parent_map.get_str(key).is_none() {
                extra += 1;
            }
        }
    }
    (len + extra).max(collected.len())
}

#[inline]
pub(super) fn hybrid_owned_peak_capacity(
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'_>],
    last_default_idx: Option<usize>,
) -> usize {
    let mut peak = parent_map.len();
    let small_slice = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    for (idx, cf) in collected.iter().enumerate() {
        if cf.resolver.is_some() || cf.is_introspection {
            if !(last_default_idx.is_none_or(|last| idx > last) && idx < peak) {
                peak += 1;
            }
        } else {
            let present = if let Some(slice) = small_slice {
                slice.iter().any(|(k, _)| fast_str_eq(k, cf.field_name))
            } else {
                parent_map.get_str(cf.field_name).is_some()
            };
            if !present {
                peak += 1;
            }
        }
    }
    peak.max(collected.len())
}

/// Zero-clone execution path when `parent_map` is owned and all collected fields
/// are unique, argument-free, default-resolved fields.
///
/// Compacts `parent_map`'s existing `Vec<(String, Value)>` in place using
/// per-list `hints`, completing fields without allocating a new `Vec`, key
/// `String`s, or leaf `String`s even when the selection is a subset or
/// reordered relative to the parent object's keys.
#[expect(clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_owned<'a, const HAS_TYPENAME: bool>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let has_inst = ctx.has_field_callbacks;
    if parent_map
        .as_shared_slice()
        .is_some_and(|(data, _, _)| Arc::strong_count(data) > 1 || Arc::weak_count(data) > 0)
    {
        return execute_compiled_fields_shared::<HAS_TYPENAME>(
            ctx,
            object_type,
            &parent_map,
            collected,
            hints,
            path,
            local,
        );
    }

    // In-place compaction on uniquely-owned `SharedSlice` (`strong_count == 1`)
    // when no extra entries need pushing, avoiding a `Vec` allocation and clones.
    if let Some((slice, start, end)) = parent_map.try_unique_shared_mut() {
        let active = &mut slice[start as usize..*end as usize];
        let n = collected.len();
        if n <= active.len()
            && (!HAS_TYPENAME || !collected.iter().any(|cf| cf.is_introspection))
            && collected
                .iter()
                .all(|cf| active.iter().any(|(k, _)| fast_str_eq(k, cf.field_name)))
        {
            let mut bubbled = false;
            let mut pending = PendingFutures::None;
            for (idx, cf) in collected.iter().enumerate() {
                let pos = find_entry_with_hint(active, idx, cf.field_name, hints)
                    .expect("all fields verified present");
                if pos != idx {
                    active.swap(idx, pos);
                }
                if cf.is_aliased {
                    active[idx].0.clear();
                    active[idx].0.push_str(cf.response_name);
                }
                if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                    if !is_valid_leaf_fast(cf.leaf_kind, &active[idx].1)
                        && finish_leaf_slow(ctx, object_type, cf, path, &mut active[idx].1)
                    {
                        bubbled = true;
                    }
                    continue;
                }
                let field_def = cf.field_def.expect("AllDefault guarantees field_def");
                let raw_val = std::mem::replace(&mut active[idx].1, Value::Null);
                let step = path.with_field(cf.response_name, |field_path| {
                    let inst_states = if has_inst {
                        let p = field_path.as_cow();
                        let mut inst_ctx = FieldInstrumentationContext {
                            execution_id: ctx.execution_id,
                            parent_type: object_type,
                            field_def,
                            response_name: cf.response_name,
                            path: p.as_ref(),
                            has_custom_resolver: false,
                            data: ctx.data,
                            local_context: local,
                            extensions: ctx.extensions,
                            request_state: None,
                        };
                        InstStates::start(
                            ctx.instrumentations,
                            ctx.field_cb_mask,
                            ctx.request_states,
                            &mut inst_ctx,
                        )
                    } else {
                        InstStates::None
                    };
                    let local_tree = RootFieldLocal::for_default_field(
                        ctx.root_field_local,
                        cf.field_name,
                        || field_path.field_depth(),
                    );
                    finish_resolved_value_step(
                        ctx,
                        object_type,
                        field_def,
                        cf,
                        field_path,
                        local,
                        inst_states,
                        Ok((ValueInput::Owned(raw_val), local_tree)),
                    )
                });
                match step {
                    StepResult::Ready(FieldOutcome::Value(val)) => {
                        active[idx].1 = val;
                    }
                    StepResult::Ready(FieldOutcome::Omit) => {}
                    StepResult::Ready(FieldOutcome::NullBubble) => {
                        bubbled = true;
                    }
                    StepResult::Pending(fut) => {
                        pending.push(idx, fut);
                    }
                }
            }
            for entry in &mut active[n..] {
                entry.0 = String::new();
                entry.1 = Value::Null;
            }
            #[expect(clippy::cast_possible_truncation)]
            {
                *end = start + n as u32;
            }
            if matches!(pending, PendingFutures::None) {
                return StepResult::Ready(if bubbled {
                    Err(NullBubble)
                } else {
                    Ok(Value::Object(parent_map))
                });
            }
            return finalize_pending_futures(parent_map, bubbled, pending);
        }
    }

    let n = collected.len();
    let peak_cap = owned_peak_capacity::<HAS_TYPENAME>(&parent_map, collected);
    let mut raw = parent_map.into_entries_moving(peak_cap, || Value::Null);
    let mut bubbled = false;
    let mut pending = PendingFutures::None;

    for (idx, cf) in collected.iter().enumerate() {
        if HAS_TYPENAME && cf.is_introspection {
            // `__typename` never consumes a later default field's key unless it
            // matches `__typename` itself; push + swap if another key sits at `idx`.
            if let Some(pos) = find_entry_with_hint(&raw, idx, "__typename", hints) {
                if pos != idx {
                    raw.swap(idx, pos);
                }
                if cf.response_name != "__typename" {
                    raw[idx].0.clear();
                    raw[idx].0.push_str(cf.response_name);
                }
                let keep = matches!(&raw[idx].1, Value::String(s) if *s == object_type.name)
                    || matches!(&raw[idx].1, Value::SharedStr(s) if s.as_ref() == object_type.name);
                if !keep {
                    raw[idx].1 = Value::String(object_type.name.clone());
                }
            } else {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                raw.push((key, Value::String(object_type.name.clone())));
                let last = raw.len() - 1;
                if idx != last {
                    raw.swap(idx, last);
                }
            }
            continue;
        }

        if let Some(pos) = find_entry_with_hint(&raw, idx, cf.field_name, hints) {
            if pos != idx {
                raw.swap(idx, pos);
            }
            if cf.is_aliased {
                raw[idx].0.clear();
                raw[idx].0.push_str(cf.response_name);
            }
        } else {
            let key = if bubbled {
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

        if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            if !is_valid_leaf_fast(cf.leaf_kind, &raw[idx].1)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw[idx].1)
            {
                bubbled = true;
            }
            continue;
        }

        let field_def = cf.field_def.expect("AllDefault guarantees field_def");
        let raw_val = std::mem::replace(&mut raw[idx].1, Value::Null);
        let step = path.with_field(cf.response_name, |field_path| {
            let inst_states = if has_inst {
                let p = field_path.as_cow();
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type: object_type,
                    field_def,
                    response_name: cf.response_name,
                    path: p.as_ref(),
                    has_custom_resolver: false,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                InstStates::start(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                )
            } else {
                InstStates::None
            };
            let local_tree =
                RootFieldLocal::for_default_field(ctx.root_field_local, cf.field_name, || {
                    field_path.field_depth()
                });
            finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                inst_states,
                Ok((ValueInput::Owned(raw_val), local_tree)),
            )
        });
        match step {
            StepResult::Ready(FieldOutcome::Value(val)) => {
                raw[idx].1 = val;
            }
            StepResult::Ready(FieldOutcome::Omit) => {}
            StepResult::Ready(FieldOutcome::NullBubble) => {
                bubbled = true;
            }
            StepResult::Pending(fut) => {
                pending.push(idx, fut);
            }
        }
    }

    if matches!(pending, PendingFutures::None) {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            raw.truncate(n);
            Ok(Value::Object(OrderedMap::from_unique_entries(raw)))
        });
    }
    raw.truncate(n);
    let result_map = OrderedMap::from_unique_entries(raw);
    finalize_pending_futures(result_map, bubbled, pending)
}

/// Hybrid zero-clone execution path when `parent_map` is owned, instrumentation
/// is inactive, and `collected` mixes custom resolvers with unique,
/// argument-free default-resolved fields.
///
/// Phase 1 starts all custom resolvers while `&parent_val` is completely intact.
/// Phase 2 compacts `parent_map`'s existing `Vec` in place for default fields
/// and custom resolver outputs, reusing spare key buffers so neither the `Vec`
/// nor response key `String`s need fresh heap allocations.
pub(super) enum HybridStep<'a> {
    Ready(Result<Value, NullBubble>),
    OneDetached {
        result_map: OrderedMap<String, Value>,
        bubbled: bool,
        slot_idx: usize,
        pending: PendingDetachedField<'a>,
    },
    Pending(BoxFuture<'a, Result<Value, NullBubble>>),
}

pub(super) struct PendingListDetached<'a> {
    pub(super) list_idx: usize,
    pub(super) result_map: OrderedMap<String, Value>,
    pub(super) bubbled: bool,
    pub(super) slot_idx: usize,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    field_nodes: FieldNodes<'a>,
    named_return_type: Option<&'a TypeDef>,
    child_selection: Option<Arc<CompiledSelection<'a>>>,
    path: SavedPath<'a>,
    local_context: LocalContext,
}

impl<'a> PendingListDetached<'a> {
    #[inline]
    pub(super) fn from_parts(
        list_idx: usize,
        result_map: OrderedMap<String, Value>,
        bubbled: bool,
        slot_idx: usize,
        pd: PendingDetachedField<'a>,
    ) -> (
        BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
        Self,
    ) {
        (
            pd.fut,
            Self {
                list_idx,
                result_map,
                bubbled,
                slot_idx,
                parent_type: pd.parent_type,
                field_def: pd.field_def,
                field_nodes: pd.field_nodes,
                named_return_type: pd.named_return_type,
                child_selection: pd.child_selection,
                path: pd.path,
                local_context: pd.local_context,
            },
        )
    }
}

/// Complete an uninstrumented detached async resolver's result synchronously
/// whenever possible (leaves and sync child objects complete inline without
/// boxing an async continuation).
pub(super) fn complete_detached_field_step<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: &PendingListDetached<'a>,
    resolved: Result<ResolvedValue, crate::error::FieldError>,
    shared_path_buf: &mut Option<ActivePathBuf<'a>>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let field_node = meta.field_nodes.first();
    let field_name = &meta.field_def.name;
    match resolved {
        Err(field_err) => {
            let gql_err =
                field_err.into_graphql_error(ctx.location(field_node.span), meta.path.to_vec());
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
                            meta.path.to_vec(),
                        );
                        return StepResult::Ready(Err(NullBubble));
                    }
                    return StepResult::Ready(Ok(Value::Null));
                }
                return StepResult::Ready(match serialize_leaf_value_owned(type_def, raw_value) {
                    Ok(v) => Ok(v),
                    Err(err) => {
                        let gql_err = err
                            .into_graphql_error(ctx.location(field_node.span), meta.path.to_vec());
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
            let mut exec_path = if use_active {
                let buf = match shared_path_buf.as_mut() {
                    Some(buf) => {
                        buf.set_from_saved(&meta.path);
                        buf
                    }
                    None => shared_path_buf.insert(ActivePathBuf::from_saved(&meta.path)),
                };
                ExecPath::Active(buf)
            } else {
                ExecPath::Lazy(PathNode::Saved(meta.path.as_slice()))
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

#[inline]
pub(super) fn execute_compiled_fields_hybrid_owned<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match execute_compiled_fields_hybrid_owned_raw(
        ctx,
        object_type,
        parent_map,
        collected,
        hints,
        path,
        local,
    ) {
        HybridStep::Ready(r) => StepResult::Ready(r),
        HybridStep::Pending(fut) => StepResult::Pending(fut),
        HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        } => finalize_pending_object_results(
            ctx,
            result_map,
            bubbled,
            PendingObjectFields::OneDetached(slot_idx),
            Some(pending),
        ),
    }
}

#[inline]
#[expect(clippy::too_many_arguments)]
pub(super) fn execute_compiled_fields_hybrid_borrowed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match execute_compiled_fields_hybrid_borrowed_raw(
        ctx,
        object_type,
        parent_val,
        parent_map,
        collected,
        hints,
        path,
        local,
    ) {
        HybridStep::Ready(r) => StepResult::Ready(r),
        HybridStep::Pending(fut) => StepResult::Pending(fut),
        HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        } => finalize_pending_object_results(
            ctx,
            result_map,
            bubbled,
            PendingObjectFields::OneDetached(slot_idx),
            Some(pending),
        ),
    }
}

pub(super) struct Phase1ErrorsInner {
    cursor: usize,
    entries: Vec<(usize, Vec<GraphQLError>)>,
}

/// Errors emitted synchronously by custom resolvers during hybrid Phase 1,
/// buffered out-of-line so Phase 2 can re-emit them in document order alongside
/// default-field errors. Zero allocations and zero mutex locks when no errors
/// occur.
#[derive(Default)]
pub(super) struct Phase1Errors(Option<Box<Phase1ErrorsInner>>);

impl Phase1Errors {
    #[inline]
    pub(super) fn record_if_any(&mut self, ctx: &ExecCtx<'_>, field_idx: usize, err_mark: usize) {
        if ctx.errors.count_fast() > err_mark {
            self.record_cold(ctx, field_idx, err_mark);
        }
    }

    #[cold]
    #[inline(never)]
    pub(super) fn record_cold(&mut self, ctx: &ExecCtx<'_>, field_idx: usize, err_mark: usize) {
        let drained = ctx.errors.truncate_and_drain(err_mark);
        if drained.is_empty() {
            return;
        }
        let inner = self.0.get_or_insert_with(|| {
            Box::new(Phase1ErrorsInner {
                cursor: 0,
                entries: Vec::new(),
            })
        });
        inner.entries.push((field_idx, drained));
    }

    #[inline]
    pub(super) fn flush_field(&mut self, ctx: &ExecCtx<'_>, field_idx: usize) {
        if self.0.is_some() {
            self.flush_field_cold(ctx, field_idx);
        }
    }

    #[cold]
    #[inline(never)]
    pub(super) fn flush_field_cold(&mut self, ctx: &ExecCtx<'_>, field_idx: usize) {
        let Some(inner) = self.0.as_mut() else {
            return;
        };
        if let Some((idx, errs)) = inner.entries.get_mut(inner.cursor)
            && *idx == field_idx
        {
            ctx.errors.extend(std::mem::take(errs));
            inner.cursor += 1;
        }
    }

    #[cold]
    #[inline(never)]
    pub(super) fn flush_remaining(&mut self, ctx: &ExecCtx<'_>) {
        let Some(mut inner) = self.0.take() else {
            return;
        };
        for (_, errs) in inner.entries.drain(inner.cursor..) {
            ctx.errors.extend(errs);
        }
    }

    #[cfg(debug_assertions)]
    pub(super) fn is_drained(&self) -> bool {
        self.0
            .as_ref()
            .is_none_or(|inner| inner.cursor == inner.entries.len())
    }
}

#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
#[inline]
pub(super) fn resolve_hybrid_custom_field<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    cf: &CollectedField<'a>,
    resolver: &'a Arc<dyn FieldResolver>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    single_detached: &mut Option<PendingDetachedField<'a>>,
    bubbled: &mut bool,
) -> HybridSlot<'a> {
    let field_def = cf
        .field_def
        .expect("HybridCustomAndDefault guarantees field_def");
    let field_node = cf.nodes.first();
    path.with_field(cf.response_name, |field_path| {
        let arguments = if field_def.arguments.is_empty() {
            OrderedMap::new()
        } else {
            match coerce_argument_values(
                ctx.schema,
                &field_def.arguments,
                &field_node.arguments,
                ctx.variables,
                ctx.source,
            ) {
                Ok(args) => args,
                Err(mut err) => {
                    err.path = field_path.to_vec();
                    if err.locations.is_empty()
                        && let Some(loc) = ctx.location(field_node.span)
                    {
                        err.locations.push(loc);
                    }
                    ctx.push_error(*err);
                    return HybridSlot::Ready(if field_def.ty.is_non_null() {
                        *bubbled = true;
                        FieldOutcome::NullBubble
                    } else {
                        FieldOutcome::Value(Value::Null)
                    });
                }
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
            arguments: &arguments,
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

        match resolver.resolve_detached_borrowed(rctx) {
            Some(ResolveFuture::Ready(res)) => match finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                InstStates::None,
                res.map(|rv| (ValueInput::Owned(rv.value), rv.local_updates)),
            ) {
                StepResult::Ready(o) => {
                    if matches!(o, FieldOutcome::NullBubble) {
                        *bubbled = true;
                    }
                    HybridSlot::Ready(o)
                }
                StepResult::Pending(f) => HybridSlot::PendingFuture(f),
            },
            Some(ResolveFuture::Pending(fut)) => {
                let pd = PendingDetachedField {
                    fut,
                    parent_type: object_type,
                    field_def,
                    response_name: cf.response_name,
                    field_nodes: cf.nodes.clone_ref(),
                    named_return_type: cf.named_return_type,
                    child_selection: cf.child_selection.clone(),
                    path: field_path.to_saved(),
                    local_context: local.clone(),
                    inst_states: InstStates::None,
                };
                if single_detached.is_none() {
                    *single_detached = Some(pd);
                    HybridSlot::PendingDetached
                } else {
                    HybridSlot::PendingFuture(pd.into_boxed(ctx))
                }
            }
            None => {
                drop(p_cow);
                resolve_hybrid_owned_or_borrowed_async(
                    ctx,
                    parent_val,
                    object_type,
                    field_def,
                    cf,
                    field_path,
                    local,
                    resolver,
                    arguments,
                    single_detached,
                    bubbled,
                )
            }
        }
    })
}

/// Single-pass document-order hybrid execution for borrowed or shared
/// `Value::Object` parents: runs custom resolvers and default property lookups
/// in selection-set order without mutating `parent_map`.
#[inline(never)]
#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_hybrid_borrowed_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut out: Vec<(String, Value)> = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    let mut pending = PendingObjectFields::None;
    let mut pending_detached: Option<PendingDetachedField<'a>> = None;

    for (idx, cf) in collected.iter().enumerate() {
        if ctx.is_cancelled() {
            return HybridStep::Ready(Err(NullBubble));
        }
        if let Some(resolver) = cf.resolver {
            let mut step_detached: Option<PendingDetachedField<'a>> = None;
            let slot = resolve_hybrid_custom_field(
                ctx,
                object_type,
                parent_val,
                cf,
                resolver,
                path,
                local,
                &mut step_detached,
                &mut bubbled,
            );
            let val = match slot {
                HybridSlot::Ready(FieldOutcome::Value(v)) => v,
                HybridSlot::Ready(FieldOutcome::Omit) => Value::Null,
                HybridSlot::Ready(FieldOutcome::NullBubble) => {
                    bubbled = true;
                    Value::Null
                }
                HybridSlot::PendingDetached => {
                    let pd = step_detached
                        .take()
                        .expect("PendingDetached always populates step_detached");
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_detached(ctx, slot_idx, pd, &mut pending_detached);
                    Value::Null
                }
                HybridSlot::PendingFuture(fut) => {
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                    Value::Null
                }
            };
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            out.push((key, val));
        } else if cf.is_introspection {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            let val = if bubbled {
                Value::Null
            } else {
                Value::String(object_type.name.clone())
            };
            out.push((key, val));
        } else {
            let entry_val = if let Some(slice) = active {
                find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
            } else {
                parent_map.get_str(cf.field_name)
            };
            if let Some(entry_val) = entry_val {
                if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                    let field_def = cf
                        .field_def
                        .expect("HybridCustomAndDefault guarantees field_def");
                    let child_input = shared_child_input(entry_val);
                    let step = path.with_field(cf.response_name, |field_path| {
                        let local_tree = RootFieldLocal::for_default_field(
                            ctx.root_field_local,
                            cf.field_name,
                            || field_path.field_depth(),
                        );
                        finish_resolved_value_step(
                            ctx,
                            object_type,
                            field_def,
                            cf,
                            field_path,
                            local,
                            InstStates::None,
                            Ok((child_input, local_tree)),
                        )
                    });
                    let val = match step {
                        StepResult::Ready(FieldOutcome::Value(val)) => val,
                        StepResult::Ready(FieldOutcome::Omit) => Value::Null,
                        StepResult::Ready(FieldOutcome::NullBubble) => {
                            bubbled = true;
                            Value::Null
                        }
                        StepResult::Pending(fut) => {
                            let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                            pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                            Value::Null
                        }
                    };
                    let key = if bubbled {
                        String::new()
                    } else {
                        cf.response_name.to_owned()
                    };
                    out.push((key, val));
                } else if is_valid_leaf_fast(cf.leaf_kind, entry_val) {
                    if bubbled {
                        out.push((String::new(), Value::Null));
                    } else {
                        out.push((cf.response_name.to_owned(), entry_val.clone()));
                    }
                } else {
                    let mut val = entry_val.clone();
                    if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                        bubbled = true;
                    }
                    let key = if bubbled {
                        String::new()
                    } else {
                        cf.response_name.to_owned()
                    };
                    out.push((key, val));
                }
            } else if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                let field_def = cf
                    .field_def
                    .expect("HybridCustomAndDefault guarantees field_def");
                let step = path.with_field(cf.response_name, |field_path| {
                    let local_tree = RootFieldLocal::for_default_field(
                        ctx.root_field_local,
                        cf.field_name,
                        || field_path.field_depth(),
                    );
                    finish_resolved_value_step(
                        ctx,
                        object_type,
                        field_def,
                        cf,
                        field_path,
                        local,
                        InstStates::None,
                        Ok((ValueInput::Borrowed(&NULL_VALUE), local_tree)),
                    )
                });
                let val = match step {
                    StepResult::Ready(FieldOutcome::Value(val)) => val,
                    StepResult::Ready(FieldOutcome::Omit) => Value::Null,
                    StepResult::Ready(FieldOutcome::NullBubble) => {
                        bubbled = true;
                        Value::Null
                    }
                    StepResult::Pending(fut) => {
                        let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                        pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                        Value::Null
                    }
                };
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, val));
            } else {
                if cf.non_null {
                    push_non_null_error_for_field(ctx, object_type, cf, path);
                    bubbled = true;
                }
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, Value::Null));
            }
        }
    }

    if matches!(pending, PendingObjectFields::None) {
        return HybridStep::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(OrderedMap::from_unique_entries(out)))
        });
    }
    let result_map = OrderedMap::from_unique_entries(out);
    if let PendingObjectFields::OneDetached(slot_idx) = pending {
        let pending = pending_detached.expect("OneDetached always populates pending_detached");
        return HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        };
    }
    match finalize_pending_object_results(ctx, result_map, bubbled, pending, pending_detached) {
        StepResult::Ready(r) => HybridStep::Ready(r),
        StepResult::Pending(fut) => HybridStep::Pending(fut),
    }
}

#[inline(never)]
#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_hybrid_shared_phase2<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    mut custom_results: HybridResults<'a>,
    mut single_detached: Option<PendingDetachedField<'a>>,
    phase1_bubbled: bool,
    mut phase1_errors: Phase1Errors,
) -> HybridStep<'a> {
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut out: Vec<(String, Value)> = Vec::with_capacity(collected.len());
    let mut bubbled = phase1_bubbled;
    let mut pending = PendingObjectFields::None;
    let mut pending_detached: Option<PendingDetachedField<'a>> = None;

    for (idx, cf) in collected.iter().enumerate() {
        if cf.resolver.is_some() {
            phase1_errors.flush_field(ctx, idx);
            let val = match custom_results.take(idx) {
                HybridSlot::Ready(FieldOutcome::Value(v)) => v,
                HybridSlot::Ready(FieldOutcome::Omit) => Value::Null,
                HybridSlot::Ready(FieldOutcome::NullBubble) => {
                    bubbled = true;
                    Value::Null
                }
                HybridSlot::PendingDetached => {
                    let pd = single_detached
                        .take()
                        .expect("PendingDetached always populates single_detached");
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_detached(ctx, slot_idx, pd, &mut pending_detached);
                    Value::Null
                }
                HybridSlot::PendingFuture(fut) => {
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                    Value::Null
                }
            };
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            out.push((key, val));
        } else if cf.is_introspection {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            let val = if bubbled {
                Value::Null
            } else {
                Value::String(object_type.name.clone())
            };
            out.push((key, val));
        } else {
            let entry_val = if let Some(slice) = active {
                find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
            } else {
                parent_map.get_str(cf.field_name)
            };
            if let Some(entry_val) = entry_val {
                if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                    let field_def = cf
                        .field_def
                        .expect("HybridCustomAndDefault guarantees field_def");
                    let child_input = shared_child_input(entry_val);
                    let step = path.with_field(cf.response_name, |field_path| {
                        let local_tree = RootFieldLocal::for_default_field(
                            ctx.root_field_local,
                            cf.field_name,
                            || field_path.field_depth(),
                        );
                        finish_resolved_value_step(
                            ctx,
                            object_type,
                            field_def,
                            cf,
                            field_path,
                            local,
                            InstStates::None,
                            Ok((child_input, local_tree)),
                        )
                    });
                    let val = match step {
                        StepResult::Ready(FieldOutcome::Value(val)) => val,
                        StepResult::Ready(FieldOutcome::Omit) => Value::Null,
                        StepResult::Ready(FieldOutcome::NullBubble) => {
                            bubbled = true;
                            Value::Null
                        }
                        StepResult::Pending(fut) => {
                            let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                            pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                            Value::Null
                        }
                    };
                    let key = if bubbled {
                        String::new()
                    } else {
                        cf.response_name.to_owned()
                    };
                    out.push((key, val));
                } else if is_valid_leaf_fast(cf.leaf_kind, entry_val) {
                    if bubbled {
                        out.push((String::new(), Value::Null));
                    } else {
                        out.push((cf.response_name.to_owned(), entry_val.clone()));
                    }
                } else {
                    let mut val = entry_val.clone();
                    if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                        bubbled = true;
                    }
                    let key = if bubbled {
                        String::new()
                    } else {
                        cf.response_name.to_owned()
                    };
                    out.push((key, val));
                }
            } else if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                let field_def = cf
                    .field_def
                    .expect("HybridCustomAndDefault guarantees field_def");
                let step = path.with_field(cf.response_name, |field_path| {
                    let local_tree = RootFieldLocal::for_default_field(
                        ctx.root_field_local,
                        cf.field_name,
                        || field_path.field_depth(),
                    );
                    finish_resolved_value_step(
                        ctx,
                        object_type,
                        field_def,
                        cf,
                        field_path,
                        local,
                        InstStates::None,
                        Ok((ValueInput::Borrowed(&NULL_VALUE), local_tree)),
                    )
                });
                let val = match step {
                    StepResult::Ready(FieldOutcome::Value(val)) => val,
                    StepResult::Ready(FieldOutcome::Omit) => Value::Null,
                    StepResult::Ready(FieldOutcome::NullBubble) => {
                        bubbled = true;
                        Value::Null
                    }
                    StepResult::Pending(fut) => {
                        let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                        pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                        Value::Null
                    }
                };
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, val));
            } else {
                if cf.non_null {
                    push_non_null_error_for_field(ctx, object_type, cf, path);
                    bubbled = true;
                }
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                out.push((key, Value::Null));
            }
        }
    }

    #[cfg(debug_assertions)]
    debug_assert!(phase1_errors.is_drained());

    if matches!(pending, PendingObjectFields::None) {
        return HybridStep::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(OrderedMap::from_unique_entries(out)))
        });
    }
    let result_map = OrderedMap::from_unique_entries(out);
    if let PendingObjectFields::OneDetached(slot_idx) = pending {
        let pending = pending_detached.expect("OneDetached always populates pending_detached");
        return HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        };
    }
    match finalize_pending_object_results(ctx, result_map, bubbled, pending, pending_detached) {
        StepResult::Ready(r) => HybridStep::Ready(r),
        StepResult::Pending(fut) => HybridStep::Pending(fut),
    }
}

pub(super) fn execute_compiled_fields_hybrid_phase1<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> Result<
    (
        HybridResults<'a>,
        Option<PendingDetachedField<'a>>,
        bool,
        Phase1Errors,
    ),
    NullBubble,
> {
    let mut custom_results = HybridResults::None;
    let mut single_detached: Option<PendingDetachedField<'a>> = None;
    let mut phase1_bubbled = false;
    let mut phase1_errors = Phase1Errors::default();

    // Phase 1: start custom resolvers while `parent_val` is intact. Any errors
    // pushed synchronously are extracted into `phase1_errors` so Phase 2 emits
    // them in document order alongside default-field errors.
    for (idx, cf) in collected.iter().enumerate() {
        let Some(resolver) = cf.resolver else {
            continue;
        };
        if ctx.is_cancelled() {
            phase1_errors.flush_remaining(ctx);
            return Err(NullBubble);
        }
        let err_mark = ctx.errors.count_fast();
        let slot = resolve_hybrid_custom_field(
            ctx,
            object_type,
            parent_val,
            cf,
            resolver,
            path,
            local,
            &mut single_detached,
            &mut phase1_bubbled,
        );
        phase1_errors.record_if_any(ctx, idx, err_mark);
        custom_results.push(idx, slot);
    }

    Ok((
        custom_results,
        single_detached,
        phase1_bubbled,
        phase1_errors,
    ))
}

#[inline(never)]
#[expect(clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_hybrid_owned_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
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
            ctx,
            object_type,
            &parent_val,
            parent_ref,
            collected,
            hints,
            path,
            local,
        );
    }

    let parent_val = Value::Object(parent_map);
    let Ok((mut custom_results, mut single_detached, phase1_bubbled, mut phase1_errors)) =
        execute_compiled_fields_hybrid_phase1(
            ctx,
            object_type,
            &parent_val,
            collected,
            path,
            local,
        )
    else {
        return HybridStep::Ready(Err(NullBubble));
    };

    // Phase 2: nothing borrows `parent_val` anymore; compact `parent_map` in place
    // (or clone only the selected default fields if an async resolver in Phase 1
    // cloned `parent_val` and turned it shared).
    let Value::Object(mut parent_map) = parent_val else {
        unreachable!("parent_val was constructed from Value::Object");
    };
    let n = collected.len();
    let last_default_idx = collected
        .iter()
        .rposition(|cf| cf.resolver.is_none() && !cf.is_introspection);

    if parent_map
        .as_shared_slice()
        .is_some_and(|(data, _, _)| Arc::strong_count(data) > 1 || Arc::weak_count(data) > 0)
    {
        return execute_compiled_fields_hybrid_shared_phase2(
            ctx,
            object_type,
            &parent_map,
            collected,
            hints,
            path,
            local,
            custom_results,
            single_detached,
            phase1_bubbled,
            phase1_errors,
        );
    }

    if let Some((slice, start, end)) = parent_map.try_unique_shared_mut() {
        let active = &mut slice[start as usize..*end as usize];
        let can_compact_in_place = n <= active.len()
            && collected.iter().enumerate().all(|(idx, cf)| {
                if cf.resolver.is_some() || cf.is_introspection {
                    last_default_idx.is_none_or(|last| idx > last)
                } else {
                    true
                }
            });
        if can_compact_in_place {
            let mut bubbled = phase1_bubbled;
            let mut pending = PendingObjectFields::None;
            let mut pending_detached: Option<PendingDetachedField<'a>> = None;
            let mut all_defaults_present = true;
            // Verify default fields exist before mutating custom slots.
            for cf in collected {
                if cf.resolver.is_none()
                    && !cf.is_introspection
                    && !active.iter().any(|(k, _)| fast_str_eq(k, cf.field_name))
                {
                    all_defaults_present = false;
                    break;
                }
            }
            if all_defaults_present {
                for (idx, cf) in collected.iter().enumerate() {
                    if cf.resolver.is_some() {
                        phase1_errors.flush_field(ctx, idx);
                        let val = match custom_results.take(idx) {
                            HybridSlot::Ready(FieldOutcome::Value(v)) => v,
                            HybridSlot::Ready(FieldOutcome::Omit) => Value::Null,
                            HybridSlot::Ready(FieldOutcome::NullBubble) => {
                                bubbled = true;
                                Value::Null
                            }
                            HybridSlot::PendingDetached => {
                                let pd = single_detached
                                    .take()
                                    .expect("PendingDetached always populates single_detached");
                                let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                                pending.push_detached(ctx, slot_idx, pd, &mut pending_detached);
                                Value::Null
                            }
                            HybridSlot::PendingFuture(fut) => {
                                let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                                pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                                Value::Null
                            }
                        };
                        if !bubbled {
                            reuse_spare_key_in_place(active, idx, cf.response_name);
                        }
                        active[idx].1 = val;
                    } else if cf.is_introspection {
                        if !bubbled {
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
                        if !bubbled && cf.is_aliased {
                            active[idx].0.clear();
                            active[idx].0.push_str(cf.response_name);
                        }
                        if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                            let field_def = cf
                                .field_def
                                .expect("HybridCustomAndDefault guarantees field_def");
                            let raw_val = std::mem::replace(&mut active[idx].1, Value::Null);
                            let step = path.with_field(cf.response_name, |field_path| {
                                let local_tree = RootFieldLocal::for_default_field(
                                    ctx.root_field_local,
                                    cf.field_name,
                                    || field_path.field_depth(),
                                );
                                finish_resolved_value_step(
                                    ctx,
                                    object_type,
                                    field_def,
                                    cf,
                                    field_path,
                                    local,
                                    InstStates::None,
                                    Ok((ValueInput::Owned(raw_val), local_tree)),
                                )
                            });
                            match step {
                                StepResult::Ready(FieldOutcome::Value(val)) => {
                                    active[idx].1 = val;
                                }
                                StepResult::Ready(FieldOutcome::Omit) => {}
                                StepResult::Ready(FieldOutcome::NullBubble) => {
                                    bubbled = true;
                                }
                                StepResult::Pending(fut) => {
                                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                                }
                            }
                        } else if !is_valid_leaf_fast(cf.leaf_kind, &active[idx].1)
                            && finish_leaf_slow(ctx, object_type, cf, path, &mut active[idx].1)
                        {
                            bubbled = true;
                        }
                    }
                }
                #[cfg(debug_assertions)]
                debug_assert!(phase1_errors.is_drained());
                for entry in &mut active[n..] {
                    entry.0 = String::new();
                    entry.1 = Value::Null;
                }
                #[expect(clippy::cast_possible_truncation)]
                {
                    *end = start + n as u32;
                }
                if matches!(pending, PendingObjectFields::None) {
                    return HybridStep::Ready(if bubbled {
                        Err(NullBubble)
                    } else {
                        Ok(Value::Object(parent_map))
                    });
                }
                if let PendingObjectFields::OneDetached(slot_idx) = pending {
                    let pending =
                        pending_detached.expect("OneDetached always populates pending_detached");
                    return HybridStep::OneDetached {
                        result_map: parent_map,
                        bubbled,
                        slot_idx,
                        pending,
                    };
                }
                return match finalize_pending_object_results(
                    ctx,
                    parent_map,
                    bubbled,
                    pending,
                    pending_detached,
                ) {
                    StepResult::Ready(r) => HybridStep::Ready(r),
                    StepResult::Pending(fut) => HybridStep::Pending(fut),
                };
            }
        }
    }

    let peak_cap = hybrid_owned_peak_capacity(&parent_map, collected, last_default_idx);
    let mut raw = parent_map.into_entries_moving(peak_cap, || Value::Null);

    let mut bubbled = phase1_bubbled;
    let mut pending = PendingObjectFields::None;
    let mut pending_detached: Option<PendingDetachedField<'a>> = None;

    for (idx, cf) in collected.iter().enumerate() {
        if cf.resolver.is_some() {
            phase1_errors.flush_field(ctx, idx);
            let val = match custom_results.take(idx) {
                HybridSlot::Ready(FieldOutcome::Value(v)) => v,
                HybridSlot::Ready(FieldOutcome::Omit) => Value::Null,
                HybridSlot::Ready(FieldOutcome::NullBubble) => {
                    bubbled = true;
                    Value::Null
                }
                HybridSlot::PendingDetached => {
                    let pd = single_detached
                        .take()
                        .expect("PendingDetached always populates single_detached");
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_detached(ctx, slot_idx, pd, &mut pending_detached);
                    Value::Null
                }
                HybridSlot::PendingFuture(fut) => {
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                    Value::Null
                }
            };
            if last_default_idx.is_none_or(|last| idx > last) && idx < raw.len() {
                if !bubbled {
                    reuse_spare_key_in_place(&mut raw, idx, cf.response_name);
                }
                raw[idx].1 = val;
            } else {
                let key = if bubbled {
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
                if !bubbled {
                    let keep = raw[idx].0 == "__typename"
                        && (matches!(&raw[idx].1, Value::String(s) if *s == object_type.name)
                            || matches!(&raw[idx].1, Value::SharedStr(s) if s.as_ref() == object_type.name));
                    reuse_spare_key_in_place(&mut raw, idx, cf.response_name);
                    if !keep {
                        raw[idx].1 = Value::String(object_type.name.clone());
                    }
                }
            } else {
                let key = if bubbled {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                let val = if bubbled {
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
                if !bubbled && cf.is_aliased {
                    raw[idx].0.clear();
                    raw[idx].0.push_str(cf.response_name);
                }
            } else {
                let key = if bubbled {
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

            if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                let field_def = cf
                    .field_def
                    .expect("HybridCustomAndDefault guarantees field_def");
                let raw_val = std::mem::replace(&mut raw[idx].1, Value::Null);
                let step = path.with_field(cf.response_name, |field_path| {
                    let local_tree = RootFieldLocal::for_default_field(
                        ctx.root_field_local,
                        cf.field_name,
                        || field_path.field_depth(),
                    );
                    finish_resolved_value_step(
                        ctx,
                        object_type,
                        field_def,
                        cf,
                        field_path,
                        local,
                        InstStates::None,
                        Ok((ValueInput::Owned(raw_val), local_tree)),
                    )
                });
                match step {
                    StepResult::Ready(FieldOutcome::Value(val)) => {
                        raw[idx].1 = val;
                    }
                    StepResult::Ready(FieldOutcome::Omit) => {}
                    StepResult::Ready(FieldOutcome::NullBubble) => {
                        bubbled = true;
                    }
                    StepResult::Pending(fut) => {
                        let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                        pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                    }
                }
            } else if !is_valid_leaf_fast(cf.leaf_kind, &raw[idx].1)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw[idx].1)
            {
                bubbled = true;
            }
        }
    }

    #[cfg(debug_assertions)]
    debug_assert!(phase1_errors.is_drained());

    if matches!(pending, PendingObjectFields::None) {
        return HybridStep::Ready(if bubbled {
            Err(NullBubble)
        } else {
            raw.truncate(n);
            Ok(Value::Object(OrderedMap::from_unique_entries(raw)))
        });
    }
    raw.truncate(n);
    let result_map = OrderedMap::from_unique_entries(raw);
    if let PendingObjectFields::OneDetached(slot_idx) = pending {
        let pending = pending_detached.expect("OneDetached always populates pending_detached");
        return HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        };
    }
    match finalize_pending_object_results(ctx, result_map, bubbled, pending, pending_detached) {
        StepResult::Ready(r) => HybridStep::Ready(r),
        StepResult::Pending(fut) => HybridStep::Pending(fut),
    }
}

#[inline]
pub(super) fn execute_compiled_fields_hybrid_typed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_arc: Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match execute_compiled_fields_hybrid_typed_raw(
        ctx,
        object_type,
        parent_arc,
        collected,
        path,
        local,
    ) {
        HybridStep::Ready(r) => StepResult::Ready(r),
        HybridStep::Pending(fut) => StepResult::Pending(fut),
        HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        } => finalize_pending_object_results(
            ctx,
            result_map,
            bubbled,
            PendingObjectFields::OneDetached(slot_idx),
            Some(pending),
        ),
    }
}

/// Hybrid execution path for owned [`Value::Typed`] parents mixing custom
/// resolvers with default-resolved struct fields.
///
/// Phase 1 dispatches all custom resolvers while `&parent_val` is intact (so
/// sync resolvers borrow `&T` directly and async resolvers clone `Arc<T>`).
/// Phase 2 builds the response map, moving fields via `take_field` when no
/// async resolver retained an `Arc` clone.
#[inline(never)]
#[expect(clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_hybrid_typed_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_arc: Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
    let parent_val = Value::Typed(parent_arc);
    let Ok((mut custom_results, mut single_detached, phase1_bubbled, mut phase1_errors)) =
        execute_compiled_fields_hybrid_phase1(
            ctx,
            object_type,
            &parent_val,
            collected,
            path,
            local,
        )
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
    let mut raw = Vec::with_capacity(collected.len());
    let mut bubbled = phase1_bubbled;
    let mut pending = PendingObjectFields::None;
    let mut pending_detached: Option<PendingDetachedField<'a>> = None;

    for (idx, cf) in collected.iter().enumerate() {
        if cf.resolver.is_some() {
            phase1_errors.flush_field(ctx, idx);
            let val = match custom_results.take(idx) {
                HybridSlot::Ready(FieldOutcome::Value(v)) => v,
                HybridSlot::Ready(FieldOutcome::Omit) => Value::Null,
                HybridSlot::Ready(FieldOutcome::NullBubble) => {
                    bubbled = true;
                    Value::Null
                }
                HybridSlot::PendingDetached => {
                    let pd = single_detached
                        .take()
                        .expect("PendingDetached always populates single_detached");
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_detached(ctx, slot_idx, pd, &mut pending_detached);
                    Value::Null
                }
                HybridSlot::PendingFuture(fut) => {
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                    Value::Null
                }
            };
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            raw.push((key, val));
        } else if cf.is_introspection {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            let val = if bubbled {
                Value::Null
            } else {
                Value::String(object_type.name.clone())
            };
            raw.push((key, val));
        } else if matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            let field_def = cf
                .field_def
                .expect("HybridCustomAndDefault guarantees field_def");
            let child_input = typed_access.read_input(cf.field_name);
            let step = path.with_field(cf.response_name, |field_path| {
                let local_tree =
                    RootFieldLocal::for_default_field(ctx.root_field_local, cf.field_name, || {
                        field_path.field_depth()
                    });
                finish_resolved_value_step(
                    ctx,
                    object_type,
                    field_def,
                    cf,
                    field_path,
                    local,
                    InstStates::None,
                    Ok((child_input, local_tree)),
                )
            });
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            match step {
                StepResult::Ready(FieldOutcome::Value(val)) => {
                    raw.push((key, val));
                }
                StepResult::Ready(FieldOutcome::Omit) => {
                    raw.push((key, Value::Null));
                }
                StepResult::Ready(FieldOutcome::NullBubble) => {
                    bubbled = true;
                    raw.push((String::new(), Value::Null));
                }
                StepResult::Pending(fut) => {
                    raw.push((key, Value::Null));
                    let slot_idx = if bubbled { DISCARDED_SLOT } else { idx };
                    pending.push_future(ctx, slot_idx, fut, &mut pending_detached);
                }
            }
        } else {
            let mut raw_val = typed_access.read(cf.field_name);
            if !is_valid_leaf_fast(cf.leaf_kind, &raw_val)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw_val)
            {
                bubbled = true;
            }
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            raw.push((key, raw_val));
        }
    }

    #[cfg(debug_assertions)]
    debug_assert!(phase1_errors.is_drained());

    if matches!(pending, PendingObjectFields::None) {
        return HybridStep::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(OrderedMap::from_unique_entries(raw)))
        });
    }
    let result_map = OrderedMap::from_unique_entries(raw);
    if let PendingObjectFields::OneDetached(slot_idx) = pending {
        let pending = pending_detached.expect("OneDetached always populates pending_detached");
        return HybridStep::OneDetached {
            result_map,
            bubbled,
            slot_idx,
            pending,
        };
    }
    match finalize_pending_object_results(ctx, result_map, bubbled, pending, pending_detached) {
        StepResult::Ready(r) => HybridStep::Ready(r),
        StepResult::Pending(fut) => HybridStep::Pending(fut),
    }
}

/// Write the joined outcomes of an object's pending fields into their slots.
///
/// The result map is only written when no field of the object bubbled a
/// null: once one has (`bubbled`, or a `NullBubble` among `results`), the
/// whole object is discarded, so nothing is written. This is what makes the
/// slot indices safe: a path that already knows the object bubbled stops
/// building its entries and registers later pending fields under
/// [`DISCARDED_SLOT`], which addresses nothing. The pending siblings are
/// still awaited (as on every other path) so their own errors are reported,
/// one per response position; their futures are dropped once joined.
pub(super) fn fill_pending_slots(
    mut result_map: OrderedMap<String, Value>,
    bubbled: bool,
    slots: Vec<usize>,
    results: impl IntoIterator<Item = FieldOutcome>,
) -> Result<Value, NullBubble> {
    if bubbled {
        return Err(NullBubble);
    }
    for (slot_idx, res) in slots.into_iter().zip(results) {
        match res {
            FieldOutcome::Value(val) => {
                debug_assert!(slot_idx < result_map.len(), "pending slot out of range");
                result_map.set_value_at(slot_idx, val);
            }
            FieldOutcome::Omit => {}
            FieldOutcome::NullBubble => return Err(NullBubble),
        }
    }
    Ok(Value::Object(result_map))
}

/// The slot of a pending field registered after its object already bubbled
/// a null: the object's entries are no longer built, and
/// [`fill_pending_slots`] never writes a slot once the object bubbled.
pub(super) const DISCARDED_SLOT: usize = usize::MAX;

#[inline(never)]
pub(super) fn finalize_pending_futures(
    mut result_map: OrderedMap<String, Value>,
    bubbled: bool,
    pending: PendingFutures<'_>,
) -> StepResult<'_, Result<Value, NullBubble>> {
    match pending {
        PendingFutures::None => StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(result_map))
        }),
        PendingFutures::One { slot_idx, fut } => StepResult::Pending(Box::pin(async move {
            match fut.await {
                FieldOutcome::Value(val) => {
                    if bubbled {
                        Err(NullBubble)
                    } else {
                        result_map.set_value_at(slot_idx, val);
                        Ok(Value::Object(result_map))
                    }
                }
                FieldOutcome::Omit => {
                    if bubbled {
                        Err(NullBubble)
                    } else {
                        Ok(Value::Object(result_map))
                    }
                }
                FieldOutcome::NullBubble => Err(NullBubble),
            }
        })),
        PendingFutures::Many { slots, futs } => StepResult::Pending(Box::pin(async move {
            let results = JoinAll::new(futs).await;
            fill_pending_slots(result_map, bubbled, slots, results)
        })),
    }
}

#[inline(never)]
pub(super) fn finalize_pending_object_results<'a>(
    ctx: &'a ExecCtx<'a>,
    mut result_map: OrderedMap<String, Value>,
    bubbled: bool,
    pending: PendingObjectFields<'a>,
    detached_holder: Option<PendingDetachedField<'a>>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match pending {
        PendingObjectFields::None => StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::Object(result_map))
        }),
        PendingObjectFields::OneDetached(slot_idx) => {
            let pd = detached_holder.expect("OneDetached always populates detached_holder");
            StepResult::Pending(Box::pin(async move {
                let resolved = pd.fut.await;
                match finish_resolved_saved_async(
                    ctx,
                    pd.parent_type,
                    pd.field_def,
                    pd.response_name,
                    &pd.field_def.name,
                    pd.field_nodes,
                    pd.named_return_type,
                    pd.child_selection.as_deref(),
                    pd.path,
                    &pd.local_context,
                    pd.inst_states,
                    resolved,
                )
                .await
                {
                    FieldOutcome::Value(val) => {
                        if bubbled {
                            Err(NullBubble)
                        } else {
                            result_map.set_value_at(slot_idx, val);
                            Ok(Value::Object(result_map))
                        }
                    }
                    FieldOutcome::Omit => {
                        if bubbled {
                            Err(NullBubble)
                        } else {
                            Ok(Value::Object(result_map))
                        }
                    }
                    FieldOutcome::NullBubble => Err(NullBubble),
                }
            }))
        }
        PendingObjectFields::OneFuture { slot_idx, fut } => {
            StepResult::Pending(Box::pin(async move {
                match fut.await {
                    FieldOutcome::Value(val) => {
                        if bubbled {
                            Err(NullBubble)
                        } else {
                            result_map.set_value_at(slot_idx, val);
                            Ok(Value::Object(result_map))
                        }
                    }
                    FieldOutcome::Omit => {
                        if bubbled {
                            Err(NullBubble)
                        } else {
                            Ok(Value::Object(result_map))
                        }
                    }
                    FieldOutcome::NullBubble => Err(NullBubble),
                }
            }))
        }
        PendingObjectFields::Many { slots, futs } => StepResult::Pending(Box::pin(async move {
            let results = JoinAll::new(futs).await;
            fill_pending_slots(result_map, bubbled, slots, results)
        })),
    }
}

#[expect(clippy::too_many_lines)]
pub(super) fn execute_field_step<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    parent_value: &Value,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    detached_out: &mut Option<PendingDetachedField<'a>>,
) -> FieldStep<'a> {
    let Some(field_def) = cf.field_def else {
        // Unvalidated query selecting unknown field: omit it from the response
        // (GraphQL spec Section 6.3 `ExecuteSelectionSet`).
        return FieldStep::Ready(FieldOutcome::Omit);
    };
    let field_node = cf.nodes.first();
    let field_name = cf.field_name;
    let response_name = cf.response_name;
    let has_inst = ctx.has_field_hooks;

    // Zero-allocation borrowed introspection fast path (when no instrumentation needs raw descriptors).
    if cf.is_introspection && !has_inst {
        if field_name == "__typename" {
            return FieldStep::Ready(FieldOutcome::Value(Value::String(parent_type.name.clone())));
        }
        if parent_type.name == ctx.schema.query_type_name() {
            if field_name == "__schema" {
                let Some(objs) = IntroSchemaObjs::from_schema(ctx.schema) else {
                    return FieldStep::Ready(FieldOutcome::Value(Value::Null));
                };
                let mut plan = IntrospectionPlan::new(objs);
                let root_set = with_sub_selection_sets(cf.nodes.as_slice(), |sub_sets| {
                    plan.compile(ctx, IntroObjKind::Schema, sub_sets)
                });
                let path_node = match path {
                    ExecPath::Lazy(node) => *node,
                    ExecPath::Active(buf) => PathNode::Saved(buf.as_borrowed_slice()),
                };
                let mut cache = TypeRefCache::default();
                let outcome = execute_introspection_plan_node(
                    ctx,
                    &plan,
                    &mut cache,
                    root_set,
                    IntrospectionTarget::Schema,
                    path_node,
                );
                return FieldStep::Ready(match outcome {
                    Ok(v) => FieldOutcome::Value(v),
                    Err(NullBubble) => FieldOutcome::NullBubble,
                });
            }
            if field_name == "__type" {
                return FieldStep::Ready(execute_root_type_introspection(ctx, field_def, cf, path));
            }
        }
    }

    // Coerce arguments (0 allocations when `field_def.arguments` is empty).
    let arguments = if field_def.arguments.is_empty() {
        OrderedMap::new()
    } else {
        match coerce_argument_values(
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
                return FieldStep::Ready(if field_def.ty.is_non_null() {
                    FieldOutcome::NullBubble
                } else {
                    FieldOutcome::Value(Value::Null)
                });
            }
        }
    };

    let has_custom_resolver = cf.resolver.is_some();

    // Field wrappers: run the full onion chain (on_field_start -> wrap_field -> on_field_end)
    // around custom resolvers, introspection, and default property lookups,
    // unless every active wrapper opted out for this field or parent via
    // `wraps_field` / `wraps_parent`.
    if ctx.has_field_wrappers
        && any_wrapper_wraps_field(
            ctx.instrumentations,
            ctx.request_states,
            ctx.field_mask,
            parent_type,
            field_def,
            has_custom_resolver,
            path.field_depth(),
            parent_value,
        )
    {
        return execute_field_wrapped(
            ctx,
            WrappedFieldCall {
                parent_type,
                parent_value,
                cf,
                field_def,
                arguments,
                path,
                local,
            },
        );
    }

    // Instrumentation: field start.
    let inst_states = if ctx.has_field_callbacks {
        let p = path.as_cow();
        let mut inst_ctx = FieldInstrumentationContext {
            execution_id: ctx.execution_id,
            parent_type,
            field_def,
            response_name,
            path: p.as_ref(),
            has_custom_resolver,
            data: ctx.data,
            local_context: local,
            extensions: ctx.extensions,
            request_state: None,
        };
        InstStates::start(
            ctx.instrumentations,
            ctx.field_cb_mask,
            ctx.request_states,
            &mut inst_ctx,
        )
    } else {
        InstStates::None
    };

    // 1. Introspection (when instrumentation is active).
    if cf.is_introspection
        && let Some(intro_val) = resolve_introspection_field(
            ctx.schema,
            &parent_type.name,
            field_name,
            parent_value,
            &arguments,
        )
    {
        return match finish_resolved_value_step(
            ctx,
            parent_type,
            field_def,
            cf,
            path,
            local,
            inst_states,
            Ok((ValueInput::Owned(intro_val), None)),
        ) {
            StepResult::Ready(o) => FieldStep::Ready(o),
            StepResult::Pending(f) => FieldStep::PendingFuture(f),
        };
    }

    // 2. Custom resolver (if registered).
    if let Some(resolver) = cf.resolver {
        let p_cow = path.as_cow();
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: parent_value,
            parent_type,
            field_def,
            field_node,
            field_nodes: cf.nodes.as_slice(),
            arguments: &arguments,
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

        match resolver.resolve_detached_borrowed(rctx) {
            Some(ResolveFuture::Ready(res)) => {
                return match finish_resolved_value_step(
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
                };
            }
            Some(ResolveFuture::Pending(fut)) => {
                *detached_out = Some(PendingDetachedField {
                    fut,
                    parent_type,
                    field_def,
                    response_name,
                    field_nodes: cf.nodes.clone_ref(),
                    named_return_type: cf.named_return_type,
                    child_selection: cf.child_selection.clone(),
                    path: path.to_saved(),
                    local_context: local.clone(),
                    inst_states,
                });
                return FieldStep::PendingDetached;
            }
            None => {
                // Out-of-line path for owned-context async resolvers (`resolve_owned`) and
                // custom `FieldResolver` implementations whose `resolve()` future may borrow
                // from `ResolveContext`. Kept out-of-line so neither `OwnedResolveContext`
                // nor the fallback `async move` state machine bloats `execute_field_step`'s
                // stack frame on deep recursive queries in debug builds.
                drop(p_cow);
                return execute_field_step_owned_or_borrowed_async(
                    ctx,
                    parent_value,
                    parent_type,
                    field_def,
                    cf,
                    path,
                    local,
                    resolver,
                    arguments,
                    inst_states,
                    detached_out,
                );
            }
        }
    }

    // 3. Default property resolver (zero-clone borrowed lookup!).
    let value_input = match parent_value {
        Value::Object(map) => ValueInput::Borrowed(map.get_str(field_name).unwrap_or(&NULL_VALUE)),
        Value::Typed(obj) => typed_default_field(obj.as_ref(), field_name),
        _ => ValueInput::Borrowed(&NULL_VALUE),
    };
    let local_tree =
        RootFieldLocal::for_default_field(ctx.root_field_local, field_name, || path.field_depth());
    match finish_resolved_value_step(
        ctx,
        parent_type,
        field_def,
        cf,
        path,
        local,
        inst_states,
        Ok((value_input, local_tree)),
    ) {
        StepResult::Ready(o) => FieldStep::Ready(o),
        StepResult::Pending(f) => FieldStep::PendingFuture(f),
    }
}

#[inline(never)]
pub(super) fn box_borrowed_async_fallback<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    resolver: &'a Arc<dyn FieldResolver>,
    owned: OwnedResolveContext<'a>,
    inst_states: InstStates,
) -> BoxFuture<'a, FieldOutcome> {
    let OwnedResolveContext {
        parent: owned_parent,
        field_nodes,
        arguments,
        parent_path,
        local_context: owned_local,
        ..
    } = owned;
    let arguments = arguments.map_or_else(OrderedMap::new, |b| *b);
    let owned_path = parent_path.to_vec_with_trailing_field(cf.response_name);
    let saved_path = parent_path.into_default_cap_with_field(cf.response_name);
    let owned_nodes = FieldNodes::from_owned_nodes(field_nodes);
    let named_return_type = cf.named_return_type;
    let child_selection = cf.child_selection.clone();
    let response_name = cf.response_name;
    let field_name = cf.field_name;
    Box::pin(async move {
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: &owned_parent,
            parent_type,
            field_def,
            field_node: owned_nodes.first(),
            field_nodes: owned_nodes.as_slice(),
            arguments: &EMPTY_ARGS,
            variables: ctx.variables,
            extensions: ctx.extensions,
            path: &owned_path,
            data: ctx.data,
            local_context: &owned_local,
            operation: ctx.operation,
            fragments: ctx.fragments,
            errors: &ctx.errors,
            response_headers: &ctx.response_headers,
        };
        let outcome = match resolver.resolve_taking_args(rctx, arguments) {
            Ok(ResolveFuture::Ready(res)) => res,
            Ok(ResolveFuture::Pending(fut)) => fut.await,
            Err(arguments) => {
                let rctx = ResolveContext {
                    schema: ctx.schema,
                    parent: &owned_parent,
                    parent_type,
                    field_def,
                    field_node: owned_nodes.first(),
                    field_nodes: owned_nodes.as_slice(),
                    arguments: &arguments,
                    variables: ctx.variables,
                    extensions: ctx.extensions,
                    path: &owned_path,
                    data: ctx.data,
                    local_context: &owned_local,
                    operation: ctx.operation,
                    fragments: ctx.fragments,
                    errors: &ctx.errors,
                    response_headers: &ctx.response_headers,
                };
                match resolver.resolve(rctx) {
                    ResolveFuture::Ready(res) => res,
                    ResolveFuture::Pending(fut) => fut.await,
                }
            }
        };
        finish_resolved_saved_async(
            ctx,
            parent_type,
            field_def,
            response_name,
            field_name,
            owned_nodes,
            named_return_type,
            child_selection.as_deref(),
            saved_path,
            &owned_local,
            inst_states,
            outcome,
        )
        .await
    })
}

#[expect(clippy::too_many_arguments)]
#[inline(never)]
pub(super) fn resolve_hybrid_owned_or_borrowed_async<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_val: &Value,
    object_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    field_path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    resolver: &'a Arc<dyn FieldResolver>,
    arguments: OrderedMap<String, Value>,
    single_detached: &mut Option<PendingDetachedField<'a>>,
    phase1_bubbled: &mut bool,
) -> HybridSlot<'a> {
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
    match resolver.resolve_owned(&mut owned_slot) {
        Some(ResolveFuture::Ready(res)) => match finish_resolved_value_step(
            ctx,
            object_type,
            field_def,
            cf,
            field_path,
            local,
            InstStates::None,
            res.map(|rv| (ValueInput::Owned(rv.value), rv.local_updates)),
        ) {
            StepResult::Ready(o) => {
                if matches!(o, FieldOutcome::NullBubble) {
                    *phase1_bubbled = true;
                }
                HybridSlot::Ready(o)
            }
            StepResult::Pending(f) => HybridSlot::PendingFuture(f),
        },
        Some(ResolveFuture::Pending(fut)) => {
            let pd = PendingDetachedField {
                fut,
                parent_type: object_type,
                field_def,
                response_name: cf.response_name,
                field_nodes: cf.nodes.clone_ref(),
                named_return_type: cf.named_return_type,
                child_selection: cf.child_selection.clone(),
                path: field_path.to_saved(),
                local_context: local.clone(),
                inst_states: InstStates::None,
            };
            if single_detached.is_none() {
                *single_detached = Some(pd);
                HybridSlot::PendingDetached
            } else {
                HybridSlot::PendingFuture(pd.into_boxed(ctx))
            }
        }
        None => HybridSlot::PendingFuture(box_borrowed_async_fallback(
            ctx,
            object_type,
            field_def,
            cf,
            resolver,
            owned_slot.expect("owned_slot populated when resolve_owned returns None"),
            InstStates::None,
        )),
    }
}

#[expect(clippy::too_many_arguments)]
#[inline(never)]
pub(super) fn execute_field_step_owned_or_borrowed_async<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_value: &Value,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    resolver: &'a Arc<dyn FieldResolver>,
    arguments: OrderedMap<String, Value>,
    inst_states: InstStates,
    detached_out: &mut Option<PendingDetachedField<'a>>,
) -> FieldStep<'a> {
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
    match resolver.resolve_owned(&mut owned_slot) {
        Some(ResolveFuture::Ready(res)) => match finish_resolved_value_step(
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
        Some(ResolveFuture::Pending(fut)) => {
            *detached_out = Some(PendingDetachedField {
                fut,
                parent_type,
                field_def,
                response_name: cf.response_name,
                field_nodes: cf.nodes.clone_ref(),
                named_return_type: cf.named_return_type,
                child_selection: cf.child_selection.clone(),
                path: path.to_saved(),
                local_context: local.clone(),
                inst_states,
            });
            FieldStep::PendingDetached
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

#[inline(never)]
pub(super) fn typed_default_field<'p>(
    obj: &'p dyn TypedObject,
    field_name: &str,
) -> ValueInput<'p> {
    match obj.field(field_name) {
        None | Some(ObjectField::Null) => ValueInput::Borrowed(&NULL_VALUE),
        Some(ObjectField::Value(v)) => ValueInput::Borrowed(v),
        Some(other) => ValueInput::Owned(other.into_value()),
    }
}

#[cfg(test)]
mod shared_leaf_callback_tests {
    use std::sync::{Arc, Mutex};

    use crate::error::{GraphQLError, PathSegment};
    use crate::instrumentation::{
        FieldInstrumentationContext, Instrumentation, InstrumentationPhases,
    };
    use crate::map::OrderedMap;
    use crate::{ExecutionRequest, FieldTimingInstrumentation, SchemaBuilder, Value, execute};

    struct RecordCallbacks(Arc<Mutex<Vec<(String, String, String)>>>);

    impl Instrumentation for RecordCallbacks {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::FIELD
        }

        fn on_field_end(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
            _state: Option<Box<dyn std::any::Any + Send>>,
            result: Result<&Value, &GraphQLError>,
        ) {
            let path = ctx
                .path
                .iter()
                .map(|s| match s {
                    PathSegment::Field(f) => f.clone(),
                    PathSegment::Index(i) => i.to_string(),
                })
                .collect::<Vec<_>>()
                .join(".");
            let val = match result {
                Ok(v) => v.to_json_string(),
                Err(e) => format!("ERR:{}", e.message),
            };
            self.0
                .lock()
                .unwrap()
                .push((path, ctx.field_def.name.clone(), val));
        }
    }

    #[tokio::test]
    async fn shared_slice_all_leaf_callbacks_cover_narrow_project_and_fallbacks() {
        let item0: Arc<[(String, Value)]> = Arc::from([
            ("a".to_owned(), Value::Int(1)),
            ("b".to_owned(), Value::from("x")),
            ("c".to_owned(), Value::Boolean(true)),
        ]);
        let item1: Arc<[(String, Value)]> = Arc::from([
            ("a".to_owned(), Value::Int(2)),
            ("b".to_owned(), Value::from("y")),
            ("c".to_owned(), Value::Boolean(false)),
        ]);
        let list_items = vec![
            Value::Object(OrderedMap::from_shared_slice(Arc::clone(&item0), 0, 3)),
            Value::Object(OrderedMap::from_shared_slice(Arc::clone(&item1), 0, 3)),
        ];
        let items_arc = Arc::new(list_items);

        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query { items: [Item!]! }
                type Item { a: Int! b: String! c: Boolean! }
                ",
            )
            .sync_resolver("Query", "items", move |_| {
                Ok(Value::List((*items_arc).clone()))
            })
            .build()
            .unwrap();

        // 1. Contiguous narrow (`b c`) + FieldTimingInstrumentation
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let timing = Arc::new(FieldTimingInstrumentation::new(false));
        let req = ExecutionRequest::new("{ items { b c } }")
            .instrumentation(Arc::new(RecordCallbacks(Arc::clone(&recorded))))
            .instrumentation(Arc::clone(&timing) as Arc<dyn Instrumentation>);
        let resp = execute(&schema, req).await;
        assert_eq!(resp.errors.len(), 0, "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"items":[{"b":"x","c":true},{"b":"y","c":false}]}}"#
        );
        let events = recorded.lock().unwrap().clone();
        assert_eq!(
            events,
            vec![
                (
                    "items".into(),
                    "items".into(),
                    r#"[{"a":1,"b":"x","c":true},{"a":2,"b":"y","c":false}]"#.into(),
                ),
                ("items.0.b".into(), "b".into(), "\"x\"".into()),
                ("items.0.c".into(), "c".into(), "true".into()),
                ("items.1.b".into(), "b".into(), "\"y\"".into()),
                ("items.1.c".into(), "c".into(), "false".into()),
            ]
        );
        assert_eq!(timing.timings().len(), 5);

        // 2. Non-contiguous projection (`c a`)
        recorded.lock().unwrap().clear();
        let req = ExecutionRequest::new("{ items { c a } }")
            .instrumentation(Arc::new(RecordCallbacks(Arc::clone(&recorded))));
        let resp = execute(&schema, req).await;
        assert_eq!(resp.errors.len(), 0, "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"items":[{"c":true,"a":1},{"c":false,"a":2}]}}"#
        );
        assert_eq!(recorded.lock().unwrap().len(), 5);

        // 3. Aliased fallback (`first: a`)
        recorded.lock().unwrap().clear();
        let req = ExecutionRequest::new("{ items { first: a } }")
            .instrumentation(Arc::new(RecordCallbacks(Arc::clone(&recorded))));
        let resp = execute(&schema, req).await;
        assert_eq!(resp.errors.len(), 0, "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"items":[{"first":1},{"first":2}]}}"#
        );
        let events = recorded.lock().unwrap().clone();
        assert_eq!(events[1].0, "items.0.first");
        assert_eq!(events[1].1, "a");
    }
}
