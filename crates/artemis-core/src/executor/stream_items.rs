//! Incremental delivery (`@defer` / `@stream`) delegation and item completion.

use artemis_parser as ast;

use super::compile::{
    CollectedField, OwnedParentMode, SlotHints, build_collected_field, classify_owned_parent_mode,
    collect_compiled_fields, has_any_custom_resolver, is_all_leaves, precompile_object_children,
    with_sub_selection_sets,
};
use super::complete::{
    DetachedBatchOutcome, DetachedDispatchStrategy, DetachedFutSlot, DetachedWorkShape,
    complete_value_step, detached_dispatch_strategy, merge_detached_and_pending_in_index_order,
    push_non_null_error, run_pure_detached_items, run_single_detached_item,
};
use super::fields::{
    FieldStep, HybridStep, PendingDetachedField, PendingListDetached,
    execute_compiled_fields_hybrid_owned_raw, execute_compiled_fields_hybrid_typed_raw,
    execute_compiled_fields_step, execute_field_step,
};
use super::path::{
    ActivePathBuf, ExecCtx, ExecPath, FieldOutcome, NullBubble, PathNode, StepResult, ValueInput,
};
use crate::coerce::serialize_leaf_value_owned;
use crate::dispatch::JoinAll;
use crate::error::{GraphQLError, PathSegment};
use crate::local_context::{LocalContext, LocalContextTree, ResolvedValue};
use crate::resolver::{BorrowedPathSeg, BoxFuture, SAVED_PATH_INLINE_CAP, SavedPath};
use crate::types::{ObjectType, TypeDef, TypeRef, is_introspection_type};
use crate::value::Value;

// ---------------------------------------------------------------------------
// Entry points for incremental delivery (`crate::incremental`)
// ---------------------------------------------------------------------------

/// Borrowed response path segments for an owned path (the field names are
/// borrowed from `path`).
pub(super) fn borrowed_segments(path: &[PathSegment]) -> Vec<BorrowedPathSeg<'_>> {
    path.iter()
        .map(|seg| match seg {
            PathSegment::Field(name) => BorrowedPathSeg::Field(name.as_str()),
            PathSegment::Index(idx) => BorrowedPathSeg::Index(*idx),
        })
        .collect()
}

/// Zero-allocation saved path for depths `<= SAVED_PATH_INLINE_CAP`, spilling
/// to the heap only for deeper paths.
pub(super) fn saved_segments(path: &[PathSegment]) -> SavedPath<'_> {
    if path.len() <= SAVED_PATH_INLINE_CAP {
        let mut segs = [BorrowedPathSeg::Index(0); SAVED_PATH_INLINE_CAP];
        for (slot, seg) in segs.iter_mut().zip(path) {
            *slot = match seg {
                PathSegment::Field(name) => BorrowedPathSeg::Field(name.as_str()),
                PathSegment::Index(idx) => BorrowedPathSeg::Index(*idx),
            };
        }
        #[expect(clippy::cast_possible_truncation)]
        SavedPath::Inline {
            len: path.len() as u8,
            segs,
        }
    } else {
        SavedPath::Heap(borrowed_segments(path))
    }
}

/// Pre-compiled item completion plan for a streamed list whose item subtrees
/// contain no active `@defer` / `@stream`. Built once when the stream is
/// created and reused across the initial items and every subsequent batch
/// (sharing `complete_list_step`'s compiled fields and owned-parent paths).
pub(crate) struct CompiledItemPlan<'a>(CompiledItemPlanInner<'a>);

pub(super) enum CompiledItemPlanInner<'a> {
    Object {
        item_non_null: bool,
        object_type: &'a ObjectType,
        collected: Vec<CollectedField<'a>>,
        mode: OwnedParentMode,
        all_leaves: bool,
        has_custom: bool,
    },
    Leaf {
        item_non_null: bool,
        type_def: &'a TypeDef,
    },
    General {
        pre_resolved: Option<&'a TypeDef>,
    },
}

impl<'a> CompiledItemPlan<'a> {
    pub(crate) fn new(
        ctx: &ExecCtx<'a>,
        item_type: &'a TypeRef,
        field_nodes: &[&'a ast::Field],
    ) -> Self {
        let item_non_null = item_type.is_non_null();
        let nullable = item_type.nullable_type();
        if let TypeRef::Named(type_name) = nullable
            && let Some(type_def) = ctx.schema.type_def(type_name)
        {
            return Self(match type_def {
                TypeDef::Object(object_type) => {
                    let mut collected = with_sub_selection_sets(field_nodes, |sub_sets| {
                        collect_compiled_fields(ctx, object_type, sub_sets)
                    });
                    precompile_object_children(ctx, &mut collected, 8);
                    let mode = classify_owned_parent_mode(&collected, ctx.has_field_hooks);
                    let all_leaves = is_all_leaves(&collected);
                    let has_custom = has_any_custom_resolver(&collected);
                    CompiledItemPlanInner::Object {
                        item_non_null,
                        object_type,
                        collected,
                        mode,
                        all_leaves,
                        has_custom,
                    }
                }
                TypeDef::Scalar(_) | TypeDef::Enum(_) => CompiledItemPlanInner::Leaf {
                    item_non_null,
                    type_def,
                },
                _ => CompiledItemPlanInner::General {
                    pre_resolved: Some(type_def),
                },
            });
        }
        Self(CompiledItemPlanInner::General { pre_resolved: None })
    }

    /// `true` when completing items with this plan is statically guaranteed
    /// never to suspend (no custom resolvers, abstract types, or nested lists).
    pub(crate) fn is_always_sync(&self) -> bool {
        match &self.0 {
            CompiledItemPlanInner::Leaf { .. } => true,
            CompiledItemPlanInner::Object { collected, .. } => fields_always_sync(collected),
            CompiledItemPlanInner::General { .. } => false,
        }
    }

    /// `true` when this plan completes leaf items directly without an `ExecCtx`.
    #[inline]
    pub(crate) const fn is_leaf(&self) -> bool {
        matches!(self.0, CompiledItemPlanInner::Leaf { .. })
    }

    /// Complete a batch of leaf items without constructing an `ExecCtx` or
    /// `ErrorSink` (zero mutex init/drop on the hot stream path).
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn complete_leaf_items(
        &self,
        source: Option<&str>,
        parent_type_name: &str,
        field_name: &str,
        span: ast::Span,
        path: &[PathSegment],
        start_index: usize,
        mut raw: Vec<Value>,
        errors: &mut Vec<GraphQLError>,
    ) -> StreamItemsCompleted {
        let CompiledItemPlanInner::Leaf {
            item_non_null,
            type_def,
        } = &self.0
        else {
            unreachable!("complete_leaf_items called on non-leaf plan");
        };
        if raw.is_empty() {
            return StreamItemsCompleted {
                items: raw,
                failed_at: None,
            };
        }
        let make_path = |abs_idx: usize| {
            let mut out = Vec::with_capacity(path.len() + 1);
            out.extend_from_slice(path);
            out.push(PathSegment::Index(abs_idx));
            out
        };
        // Every item is completed even after a non-null one failed, as the
        // general executor does (its errors are reported).
        let mut first_failed: Option<usize> = None;
        for (i, slot) in raw.iter_mut().enumerate() {
            let item = std::mem::replace(slot, Value::Null);
            let abs_idx = start_index + i;
            if item.is_null() {
                if *item_non_null {
                    let mut err = GraphQLError::new(format!(
                        "Cannot return null for non-nullable field {parent_type_name}.{field_name}."
                    ))
                    .with_path(make_path(abs_idx));
                    if let Some(src) = source {
                        err = err.with_location(crate::error::SourceLocation::from_span(src, span));
                    }
                    errors.push(err);
                    first_failed.get_or_insert(i);
                }
                continue;
            }
            match serialize_leaf_value_owned(type_def, item) {
                Ok(val) => *slot = val,
                Err(err) => {
                    let loc = source.map(|src| crate::error::SourceLocation::from_span(src, span));
                    errors.push(err.into_graphql_error(loc, make_path(abs_idx)));
                    if *item_non_null {
                        first_failed.get_or_insert(i);
                    }
                }
            }
        }
        if let Some(i) = first_failed {
            raw.truncate(i);
        }
        StreamItemsCompleted {
            items: raw,
            failed_at: first_failed.map(|i| start_index + i),
        }
    }
}

pub(super) fn fields_always_sync(collected: &[CollectedField<'_>]) -> bool {
    collected.iter().all(|cf| {
        if cf.resolver.is_some() {
            return false;
        }
        if cf.is_introspection {
            return cf.field_name == "__typename";
        }
        let Some(fd) = cf.field_def else {
            return true;
        };
        match fd.ty.nullable_type() {
            TypeRef::Named(_) => match cf.named_return_type {
                Some(TypeDef::Scalar(_) | TypeDef::Enum(_) | TypeDef::InputObject(_)) | None => {
                    true
                }
                Some(TypeDef::Object(_)) => cf
                    .child_selection
                    .as_deref()
                    .is_some_and(|c| fields_always_sync(&c.fields)),
                Some(TypeDef::Interface(_) | TypeDef::Union(_)) => false,
            },
            TypeRef::List(_) | TypeRef::NonNull(_) => false,
        }
    })
}

/// Completed items of one non-spine stream batch (or initial list prefix).
pub(crate) struct StreamItemsCompleted {
    pub(crate) items: Vec<Value>,
    /// Absolute list index of the first item that failed with a non-null error
    /// bubbling out of it (`items` holds every item before it).
    pub(crate) failed_at: Option<usize>,
}

pub(super) enum PendingStreamItems<'a> {
    None,
    One {
        slot: usize,
        fut: BoxFuture<'a, Result<Value, NullBubble>>,
    },
    OneDetached {
        fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
        meta: PendingListDetached<'a>,
    },
    ManyDetached {
        detached_futs: Vec<DetachedFutSlot<'a>>,
        detached_meta: Vec<PendingListDetached<'a>>,
        slots: Vec<usize>,
        futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>>,
    },
    Many {
        slots: Vec<usize>,
        futs: Vec<BoxFuture<'a, Result<Value, NullBubble>>>,
    },
}

impl<'a> PendingStreamItems<'a> {
    #[inline]
    pub(super) fn shape(&self) -> DetachedWorkShape {
        match self {
            Self::None => DetachedWorkShape::SyncOnly,
            Self::One { .. } | Self::Many { .. } => DetachedWorkShape::PendingOnly,
            Self::OneDetached { .. } => DetachedWorkShape::OneDetached,
            Self::ManyDetached { futs, .. } => {
                if futs.is_empty() {
                    DetachedWorkShape::ManyPureDetached
                } else {
                    DetachedWorkShape::Mixed
                }
            }
        }
    }

    #[inline]
    fn push(&mut self, slot: usize, fut: BoxFuture<'a, Result<Value, NullBubble>>) {
        match std::mem::replace(self, Self::None) {
            Self::None => *self = Self::One { slot, fut },
            Self::One { slot: s0, fut: f0 } => {
                *self = Self::Many {
                    slots: vec![s0, slot],
                    futs: vec![f0, fut],
                };
            }
            Self::OneDetached {
                fut: df0,
                meta: dm0,
            } => {
                *self = Self::ManyDetached {
                    detached_futs: vec![DetachedFutSlot::Stage1(df0)],
                    detached_meta: vec![dm0],
                    slots: vec![slot],
                    futs: vec![fut],
                };
            }
            Self::ManyDetached {
                detached_futs,
                detached_meta,
                mut slots,
                mut futs,
            } => {
                slots.push(slot);
                futs.push(fut);
                *self = Self::ManyDetached {
                    detached_futs,
                    detached_meta,
                    slots,
                    futs,
                };
            }
            Self::Many {
                mut slots,
                mut futs,
            } => {
                slots.push(slot);
                futs.push(fut);
                *self = Self::Many { slots, futs };
            }
        }
    }

    #[inline]
    fn push_detached(
        &mut self,
        dfut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
        dmeta: PendingListDetached<'a>,
        rem_hint: usize,
    ) {
        match std::mem::replace(self, Self::None) {
            Self::None => {
                *self = Self::OneDetached {
                    fut: dfut,
                    meta: dmeta,
                };
            }
            Self::OneDetached {
                fut: df0,
                meta: dm0,
            } => {
                let cap = (rem_hint + 1).max(2);
                let mut detached_futs = Vec::with_capacity(cap);
                let mut detached_meta = Vec::with_capacity(cap);
                detached_futs.push(DetachedFutSlot::Stage1(df0));
                detached_meta.push(dm0);
                detached_futs.push(DetachedFutSlot::Stage1(dfut));
                detached_meta.push(dmeta);
                *self = Self::ManyDetached {
                    detached_futs,
                    detached_meta,
                    slots: Vec::new(),
                    futs: Vec::new(),
                };
            }
            Self::One { slot, fut } => {
                let cap = rem_hint.max(2);
                let mut detached_futs = Vec::with_capacity(cap);
                let mut detached_meta = Vec::with_capacity(cap);
                detached_futs.push(DetachedFutSlot::Stage1(dfut));
                detached_meta.push(dmeta);
                *self = Self::ManyDetached {
                    detached_futs,
                    detached_meta,
                    slots: vec![slot],
                    futs: vec![fut],
                };
            }
            Self::Many { slots, futs } => {
                let cap = rem_hint.max(2);
                let mut detached_futs = Vec::with_capacity(cap);
                let mut detached_meta = Vec::with_capacity(cap);
                detached_futs.push(DetachedFutSlot::Stage1(dfut));
                detached_meta.push(dmeta);
                *self = Self::ManyDetached {
                    detached_futs,
                    detached_meta,
                    slots,
                    futs,
                };
            }
            Self::ManyDetached {
                mut detached_futs,
                mut detached_meta,
                slots,
                futs,
            } => {
                detached_futs.push(DetachedFutSlot::Stage1(dfut));
                detached_meta.push(dmeta);
                *self = Self::ManyDetached {
                    detached_futs,
                    detached_meta,
                    slots,
                    futs,
                };
            }
        }
    }
}

pub(super) struct StreamItemsPending<'a> {
    ctx: &'a ExecCtx<'a>,
    raw: Vec<Value>,
    start_index: usize,
    first_failed: Option<usize>,
    fail_on_bubble: bool,
    pending: PendingStreamItems<'a>,
}

#[expect(clippy::large_enum_variant)]
pub(super) enum StreamItemsStep<'a> {
    Ready(StreamItemsCompleted),
    Pending(StreamItemsPending<'a>),
}

/// Complete a batch of non-spine streamed list items starting at `start_index`,
/// returning either an immediately finished batch or the pending item future(s)
/// without allocating a wrapper `BoxFuture`.
#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn complete_stream_items_inner<'a>(
    ctx: &'a ExecCtx<'a>,
    plan: &'a CompiledItemPlan<'a>,
    item_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &'a [&'a ast::Field],
    path: &'a [PathSegment],
    local: &LocalContext,
    mut item_locals: Option<Vec<Option<LocalContextTree>>>,
    start_index: usize,
    mut raw: Vec<Value>,
) -> StreamItemsStep<'a> {
    if raw.is_empty() {
        return StreamItemsStep::Ready(StreamItemsCompleted {
            items: raw,
            failed_at: None,
        });
    }

    let saved = saved_segments(path);
    let mut active_buf = if ctx.has_field_hooks
        || (raw.len() > 1
            && matches!(
                plan.0,
                CompiledItemPlanInner::Object {
                    has_custom: true,
                    ..
                }
            )) {
        Some(ActivePathBuf::from_saved(&saved))
    } else {
        None
    };
    let mut loop_path = if let Some(buf) = active_buf.as_mut() {
        ExecPath::Active(buf)
    } else {
        ExecPath::Lazy(PathNode::Saved(saved.as_slice()))
    };

    match &plan.0 {
        CompiledItemPlanInner::Leaf {
            item_non_null,
            type_def,
        } => {
            // Every item is completed even after a non-null one failed, as
            // the general executor does (its errors are reported).
            let mut first_failed: Option<usize> = None;
            let has_cancel = ctx.cancellation.is_some();
            for (i, slot) in raw.iter_mut().enumerate() {
                if has_cancel && i.trailing_zeros() >= 6 && ctx.is_cancelled() {
                    return StreamItemsStep::Ready(StreamItemsCompleted {
                        items: Vec::new(),
                        failed_at: Some(start_index),
                    });
                }
                let item = std::mem::replace(slot, Value::Null);
                let abs_idx = start_index + i;
                if item.is_null() {
                    if *item_non_null {
                        loop_path.with_index(abs_idx, |item_path| {
                            push_non_null_error(
                                ctx,
                                parent_type_name,
                                field_name,
                                field_nodes[0].span,
                                item_path.to_vec(),
                            );
                        });
                        first_failed.get_or_insert(i);
                    }
                    continue;
                }
                match serialize_leaf_value_owned(type_def, item) {
                    Ok(val) => *slot = val,
                    Err(err) => {
                        loop_path.with_index(abs_idx, |item_path| {
                            ctx.push_error(err.into_graphql_error(
                                ctx.location(field_nodes[0].span),
                                item_path.to_vec(),
                            ));
                        });
                        if *item_non_null {
                            first_failed.get_or_insert(i);
                        }
                    }
                }
            }
            if let Some(i) = first_failed {
                raw.truncate(i);
            }
            StreamItemsStep::Ready(StreamItemsCompleted {
                items: raw,
                failed_at: first_failed.map(|i| start_index + i),
            })
        }
        CompiledItemPlanInner::Object {
            item_non_null,
            object_type,
            collected,
            mode,
            all_leaves,
            ..
        } => {
            let mut slot_hints = SlotHints::new(collected.len());
            let hints = slot_hints.as_mut_slice(collected.len());
            let mut first_failed: Option<usize> = None;
            let mut pending = PendingStreamItems::None;
            let use_flat_detached =
                matches!(mode, OwnedParentMode::HybridCustomAndDefault) && !ctx.has_field_hooks;
            let raw_len = raw.len();
            for (i, slot) in raw.iter_mut().enumerate() {
                if ctx.is_cancelled() {
                    return StreamItemsStep::Ready(StreamItemsCompleted {
                        items: Vec::new(),
                        failed_at: Some(start_index),
                    });
                }
                let item = std::mem::replace(slot, Value::Null);
                let item_local_owned = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(i))
                    .and_then(Option::take)
                    .map(|tree| tree.split_for_value(local).0);
                let item_local = item_local_owned.as_ref().unwrap_or(local);
                let abs_idx = start_index + i;
                if use_flat_detached && matches!(item, Value::Object(_) | Value::Typed(_)) {
                    let hybrid = loop_path.with_index(abs_idx, |item_path| match item {
                        Value::Object(parent_map) => execute_compiled_fields_hybrid_owned_raw(
                            ctx,
                            object_type,
                            parent_map,
                            collected,
                            hints,
                            item_path,
                            item_local,
                        ),
                        Value::Typed(parent_arc) => execute_compiled_fields_hybrid_typed_raw(
                            ctx,
                            object_type,
                            parent_arc,
                            collected,
                            item_path,
                            item_local,
                        ),
                        _ => unreachable!(),
                    });
                    match hybrid {
                        HybridStep::Ready(Ok(val)) => *slot = val,
                        HybridStep::Ready(Err(NullBubble)) => {
                            if *item_non_null {
                                first_failed.get_or_insert(i);
                            }
                        }
                        HybridStep::OneDetached {
                            result_map,
                            bubbled: item_bubbled,
                            slot_idx,
                            pending: pd,
                        } => {
                            let (dfut, dmeta) = PendingListDetached::from_parts(
                                i,
                                result_map,
                                item_bubbled,
                                slot_idx,
                                pd,
                            );
                            pending.push_detached(dfut, dmeta, raw_len - i);
                        }
                        HybridStep::Pending(fut) => pending.push(i, fut),
                    }
                    continue;
                }
                let step = loop_path.with_index(abs_idx, |item_path| {
                    if item.is_null() {
                        if *item_non_null {
                            push_non_null_error(
                                ctx,
                                parent_type_name,
                                field_name,
                                field_nodes[0].span,
                                item_path.to_vec(),
                            );
                            return StepResult::Ready(Err(NullBubble));
                        }
                        return StepResult::Ready(Ok(Value::Null));
                    }
                    execute_compiled_fields_step(
                        ctx,
                        object_type,
                        ValueInput::Owned(item),
                        collected,
                        *mode,
                        *all_leaves,
                        hints,
                        item_path,
                        item_local,
                        false,
                    )
                });
                match step {
                    StepResult::Ready(Ok(val)) => *slot = val,
                    StepResult::Ready(Err(NullBubble)) => {
                        if *item_non_null {
                            first_failed.get_or_insert(i);
                        }
                    }
                    StepResult::Pending(fut) => pending.push(i, fut),
                }
            }
            if matches!(pending, PendingStreamItems::None) {
                if let Some(fail_i) = first_failed {
                    raw.truncate(fail_i);
                }
                StreamItemsStep::Ready(StreamItemsCompleted {
                    items: raw,
                    failed_at: first_failed.map(|i| start_index + i),
                })
            } else {
                StreamItemsStep::Pending(StreamItemsPending {
                    ctx,
                    raw,
                    start_index,
                    first_failed,
                    fail_on_bubble: *item_non_null,
                    pending,
                })
            }
        }
        CompiledItemPlanInner::General { pre_resolved } => {
            let mut first_failed: Option<usize> = None;
            let mut pending = PendingStreamItems::None;
            for (i, slot) in raw.iter_mut().enumerate() {
                if ctx.is_cancelled() {
                    return StreamItemsStep::Ready(StreamItemsCompleted {
                        items: Vec::new(),
                        failed_at: Some(start_index),
                    });
                }
                let item = std::mem::replace(slot, Value::Null);
                let item_tree = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(i))
                    .and_then(Option::take)
                    .map(Box::new);
                let abs_idx = start_index + i;
                let step = loop_path.with_index(abs_idx, |item_path| {
                    complete_value_step(
                        ctx,
                        item_type,
                        parent_type_name,
                        field_name,
                        field_nodes,
                        *pre_resolved,
                        None,
                        item_path,
                        local,
                        item_tree,
                        ValueInput::Owned(item),
                    )
                });
                match step {
                    StepResult::Ready(Ok(val)) => *slot = val,
                    StepResult::Ready(Err(NullBubble)) => {
                        first_failed.get_or_insert(i);
                    }
                    StepResult::Pending(fut) => pending.push(i, fut),
                }
            }
            // `complete_value_step` already turns nullable item bubbles into `Ok(Value::Null)`.
            if matches!(pending, PendingStreamItems::None) {
                if let Some(fail_i) = first_failed {
                    raw.truncate(fail_i);
                }
                StreamItemsStep::Ready(StreamItemsCompleted {
                    items: raw,
                    failed_at: first_failed.map(|i| start_index + i),
                })
            } else {
                StreamItemsStep::Pending(StreamItemsPending {
                    ctx,
                    raw,
                    start_index,
                    first_failed,
                    fail_on_bubble: true,
                    pending,
                })
            }
        }
    }
}

#[expect(clippy::too_many_lines)]
pub(super) async fn await_stream_items_pending(
    pending: StreamItemsPending<'_>,
) -> StreamItemsCompleted {
    let StreamItemsPending {
        ctx,
        mut raw,
        start_index,
        first_failed,
        fail_on_bubble,
        pending,
    } = pending;
    let mut fail_rel = first_failed;
    let cancelled_completed = |start_index| StreamItemsCompleted {
        items: Vec::new(),
        failed_at: Some(start_index),
    };
    let apply_item = |raw: &mut [Value],
                      fail_rel: &mut Option<usize>,
                      slot_i: usize,
                      res: Result<Value, NullBubble>| match res {
        Ok(val) => raw[slot_i] = val,
        Err(NullBubble) => {
            if fail_on_bubble {
                *fail_rel = Some((*fail_rel).map_or(slot_i, |cur| cur.min(slot_i)));
            } else {
                raw[slot_i] = Value::Null;
            }
        }
    };

    match detached_dispatch_strategy(pending.shape()) {
        DetachedDispatchStrategy::Immediate => {}
        DetachedDispatchStrategy::AwaitPending => match pending {
            PendingStreamItems::One { slot, fut } => {
                let res = fut.await;
                if ctx.is_cancelled() {
                    return cancelled_completed(start_index);
                }
                apply_item(&mut raw, &mut fail_rel, slot, res);
            }
            PendingStreamItems::Many { slots, futs } => {
                let results = JoinAll::new(futs).await;
                if ctx.is_cancelled() {
                    return cancelled_completed(start_index);
                }
                for (slot_i, res) in slots.into_iter().zip(results) {
                    apply_item(&mut raw, &mut fail_rel, slot_i, res);
                }
            }
            PendingStreamItems::None
            | PendingStreamItems::OneDetached { .. }
            | PendingStreamItems::ManyDetached { .. } => {
                unreachable!("AwaitPending only matches One or Many");
            }
        },
        DetachedDispatchStrategy::TwoStageDetached => match pending {
            PendingStreamItems::OneDetached { fut, meta } => {
                let list_idx = meta.list_idx;
                let res = run_single_detached_item(ctx, meta, fut).await;
                if ctx.is_cancelled() {
                    return cancelled_completed(start_index);
                }
                apply_item(&mut raw, &mut fail_rel, list_idx, res);
            }
            PendingStreamItems::ManyDetached {
                detached_futs,
                detached_meta,
                ..
            } => {
                let outcome =
                    run_pure_detached_items(ctx, detached_futs, detached_meta, |list_idx, res| {
                        apply_item(&mut raw, &mut fail_rel, list_idx, res);
                    })
                    .await;
                if outcome == DetachedBatchOutcome::Cancelled {
                    return cancelled_completed(start_index);
                }
            }
            PendingStreamItems::None
            | PendingStreamItems::One { .. }
            | PendingStreamItems::Many { .. } => {
                unreachable!("TwoStageDetached only matches OneDetached or pure ManyDetached");
            }
        },
        DetachedDispatchStrategy::MergedIndexOrder => {
            let PendingStreamItems::ManyDetached {
                detached_futs,
                detached_meta,
                slots,
                futs,
            } = pending
            else {
                unreachable!("MergedIndexOrder only matches mixed ManyDetached");
            };
            let (merged_slots, merged_futs) = merge_detached_and_pending_in_index_order(
                ctx,
                detached_futs,
                detached_meta,
                slots,
                futs,
            );
            let results = merged_futs.await;
            if ctx.is_cancelled() {
                return cancelled_completed(start_index);
            }
            for (slot_i, res) in merged_slots.into_iter().zip(results) {
                apply_item(&mut raw, &mut fail_rel, slot_i, res);
            }
        }
    }

    if let Some(fail_i) = fail_rel {
        raw.truncate(fail_i);
        StreamItemsCompleted {
            items: raw,
            failed_at: Some(start_index + fail_i),
        }
    } else {
        StreamItemsCompleted {
            items: raw,
            failed_at: None,
        }
    }
}

/// Async entry point for completing streamed items without boxing an outer
/// `finalize_stream_items` wrapper future.
#[expect(clippy::too_many_arguments)]
pub(crate) async fn complete_stream_items_async<'a>(
    ctx: &'a ExecCtx<'a>,
    plan: &'a CompiledItemPlan<'a>,
    item_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &'a [&'a ast::Field],
    path: &'a [PathSegment],
    local: &LocalContext,
    item_locals: Option<Vec<Option<LocalContextTree>>>,
    start_index: usize,
    raw: Vec<Value>,
) -> StreamItemsCompleted {
    match complete_stream_items_inner(
        ctx,
        plan,
        item_type,
        parent_type_name,
        field_name,
        field_nodes,
        path,
        local,
        item_locals,
        start_index,
        raw,
    ) {
        StreamItemsStep::Ready(done) => done,
        StreamItemsStep::Pending(pending) => await_stream_items_pending(pending).await,
    }
}

/// Complete a batch of non-spine streamed list items starting at `start_index`,
/// reusing `plan` across items and batches and avoiding per-item future boxing
/// and path allocations when items complete synchronously.
#[expect(clippy::too_many_arguments)]
pub(crate) fn complete_stream_items_step<'a>(
    ctx: &'a ExecCtx<'a>,
    plan: &'a CompiledItemPlan<'a>,
    item_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    field_nodes: &'a [&'a ast::Field],
    path: &'a [PathSegment],
    local: &LocalContext,
    item_locals: Option<Vec<Option<LocalContextTree>>>,
    start_index: usize,
    raw: Vec<Value>,
) -> StepResult<'a, StreamItemsCompleted> {
    match complete_stream_items_inner(
        ctx,
        plan,
        item_type,
        parent_type_name,
        field_name,
        field_nodes,
        path,
        local,
        item_locals,
        start_index,
        raw,
    ) {
        StreamItemsStep::Ready(done) => StepResult::Ready(done),
        StreamItemsStep::Pending(pending) => {
            StepResult::Pending(Box::pin(await_stream_items_pending(pending)))
        }
    }
}

/// Synchronous-first counterpart of [`delegate_field`]: runs
/// `execute_field_step` for `response_name` at `[parent_path..., response_name]`
/// with zero path `Vec` allocation (for depths `<= 3`) and zero `BoxFuture`
/// allocation when the field completes synchronously.
pub(crate) fn delegate_field_step<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    parent_value: &'a Value,
    response_name: &'a str,
    nodes: &[&'a ast::Field],
    parent_path: &'a [PathSegment],
    local: &LocalContext,
) -> StepResult<'a, FieldOutcome> {
    let type_resolvers = ctx.get_type_resolvers(&parent_type.name);
    let is_intro_obj = is_introspection_type(&parent_type.name);
    let is_query_root = parent_type.name == ctx.schema.query_type_name();
    let mut cf = build_collected_field(
        ctx,
        parent_type,
        type_resolvers,
        is_intro_obj,
        is_query_root,
        response_name,
        nodes[0],
    );
    for node in &nodes[1..] {
        cf.nodes.push(node);
    }
    let saved = saved_segments(parent_path);
    let mut detached: Option<PendingDetachedField<'a>> = None;
    let step = if ctx.has_field_hooks {
        let mut active = ActivePathBuf::from_saved(&saved);
        active.push_field(response_name);
        let mut exec_path = ExecPath::Active(&mut active);
        execute_field_step(
            ctx,
            parent_type,
            parent_value,
            &cf,
            &mut exec_path,
            local,
            &mut detached,
        )
    } else {
        let parent_node = PathNode::Saved(saved.as_slice());
        let mut exec_path = ExecPath::Lazy(PathNode::Field(&parent_node, response_name));
        execute_field_step(
            ctx,
            parent_type,
            parent_value,
            &cf,
            &mut exec_path,
            local,
            &mut detached,
        )
    };
    match step {
        FieldStep::Ready(outcome) => StepResult::Ready(outcome),
        FieldStep::PendingDetached => StepResult::Pending(
            detached
                .take()
                .expect("PendingDetached always populates the slot")
                .into_boxed(ctx),
        ),
        FieldStep::PendingFuture(fut) => StepResult::Pending(fut),
    }
}

/// `CompleteValue` of `value` against `return_type` with the general
/// executor, at response `path` (a streamed or spine list item): the value
/// counterpart of [`delegate_field`].
#[expect(clippy::too_many_arguments)]
pub(crate) async fn delegate_complete_value<'a>(
    ctx: &'a ExecCtx<'a>,
    return_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    nodes: &[&'a ast::Field],
    path: &'a [PathSegment],
    local: &LocalContext,
    local_tree: Option<Box<LocalContextTree>>,
    value: Value,
) -> Result<Value, NullBubble> {
    match delegate_complete_value_step(
        ctx,
        return_type,
        parent_type_name,
        field_name,
        nodes,
        path,
        local,
        local_tree,
        value,
    ) {
        StepResult::Ready(result) => result,
        StepResult::Pending(fut) => fut.await,
    }
}

/// Synchronous-first [`delegate_complete_value`]: completes `value` as far
/// as it goes without waiting.
#[expect(clippy::too_many_arguments)]
pub(crate) fn delegate_complete_value_step<'a>(
    ctx: &'a ExecCtx<'a>,
    return_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    nodes: &[&'a ast::Field],
    path: &'a [PathSegment],
    local: &LocalContext,
    local_tree: Option<Box<LocalContextTree>>,
    value: Value,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let saved = saved_segments(path);
    if ctx.has_field_hooks {
        let mut active = ActivePathBuf::from_saved(&saved);
        let mut exec_path = ExecPath::Active(&mut active);
        complete_value_step(
            ctx,
            return_type,
            parent_type_name,
            field_name,
            nodes,
            None,
            None,
            &mut exec_path,
            local,
            local_tree,
            ValueInput::Owned(value),
        )
    } else {
        let mut exec_path = ExecPath::Lazy(PathNode::Saved(saved.as_slice()));
        complete_value_step(
            ctx,
            return_type,
            parent_type_name,
            field_name,
            nodes,
            None,
            None,
            &mut exec_path,
            local,
            local_tree,
            ValueInput::Owned(value),
        )
    }
}
