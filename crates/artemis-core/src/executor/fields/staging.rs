//! Object staging state machines: `ObjectBuilder`, `PendingObjectFields`, `HybridCustomQueue`, `HybridStaged`, and pending-slot finalization.

use std::sync::Arc;

use artemis_parser as ast;

use super::super::complete::finish_resolved_saved_async;
use super::super::path::{
    ExecCtx, ExecPath, FieldNodes, FieldOutcome, InstStates, NullBubble, StepResult,
};
use super::super::wrapped::{ObjectResult, ResultSlot};
use crate::dispatch::JoinAll;
use crate::error::{ErrorSink, GraphQLError};
use crate::executor::compile::{CollectedField, CompiledSelection, LazySharedKeys, LeafKind};
use crate::local_context::{LocalContext, ResolvedValue};
use crate::map::OrderedMap;
use crate::resolver::{BoxFuture, FieldResolver, OwnedFieldNodes, SavedPath};
use crate::types::{FieldDef, ObjectType, TypeDef};
use crate::value::Value;

use super::hybrid::HybridStep;
use super::{FieldExecArgs, coerce_argument_values};

// ---------------------------------------------------------------------------
// Selection set & field execution (sync fast-path + async fallback)
// ---------------------------------------------------------------------------

/// Response-object accumulator backed either by a shared `Arc<[String]>` key
/// slice ([`OrderedMap::from_shared_keys`], zero per-field `String`
/// allocations) or a `Vec<(String, Value)>` fallback.
///
/// Transitions monotonically `Keyed | Pairs -> Bubbled` (dropping any buffered
/// entries immediately) and converts into [`ObjectResult`] or
/// `Result<Value, NullBubble>`.
pub(in crate::executor) enum ObjectBuilder {
    Keyed {
        keys: Arc<[String]>,
        values: Vec<Value>,
    },
    Pairs(Vec<(String, Value)>),
    Bubbled,
}

impl ObjectBuilder {
    #[inline]
    pub(in crate::executor) fn new(
        collected: &[CollectedField<'_>],
        shared_keys: Option<&LazySharedKeys>,
    ) -> Self {
        match shared_keys.and_then(|s| s.get_or_init(collected)) {
            Some(keys) => Self::Keyed {
                keys: Arc::clone(keys),
                values: Vec::with_capacity(keys.len()),
            },
            None => Self::Pairs(Vec::with_capacity(collected.len())),
        }
    }

    #[cfg(test)]
    #[inline]
    pub(in crate::executor) fn with_capacity(cap: usize) -> Self {
        Self::Pairs(Vec::with_capacity(cap))
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    pub(in crate::executor) fn from_bubble_state(
        bubble: BubbleState,
        collected: &[CollectedField<'_>],
        shared_keys: Option<&LazySharedKeys>,
    ) -> Self {
        match bubble {
            BubbleState::Building => Self::new(collected, shared_keys),
            BubbleState::Bubbled => Self::Bubbled,
        }
    }

    #[inline]
    pub(in crate::executor) const fn is_building(&self) -> bool {
        !matches!(self, Self::Bubbled)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    pub(in crate::executor) fn push_value(&mut self, name: &str, val: Value) {
        match self {
            Self::Keyed { values, .. } => values.push(val),
            Self::Pairs(entries) => entries.push((name.to_owned(), val)),
            Self::Bubbled => {}
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    pub(in crate::executor) fn reserve_slot(&mut self, name: &str) -> ResultSlot {
        match self {
            Self::Keyed { values, .. } => {
                let idx = values.len();
                values.push(Value::Null);
                ResultSlot::Active(idx)
            }
            Self::Pairs(entries) => {
                let idx = entries.len();
                entries.push((name.to_owned(), Value::Null));
                ResultSlot::Active(idx)
            }
            Self::Bubbled => ResultSlot::Discarded,
        }
    }

    #[inline]
    pub(in crate::executor) fn bubble(&mut self) {
        *self = Self::Bubbled;
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    pub(in crate::executor) fn into_object_result(self) -> ObjectResult {
        match self {
            Self::Keyed { keys, values } => ObjectResult::BuildingKeyed { keys, values },
            Self::Pairs(entries) => {
                ObjectResult::Building(OrderedMap::from_unique_entries(entries))
            }
            Self::Bubbled => ObjectResult::Bubbled,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    pub(in crate::executor) fn into_result(self) -> Result<Value, NullBubble> {
        match self {
            Self::Keyed { keys, values } => {
                Ok(Value::Object(OrderedMap::from_shared_keys(keys, values)))
            }
            Self::Pairs(entries) => Ok(Value::Object(OrderedMap::from_unique_entries(entries))),
            Self::Bubbled => Err(NullBubble),
        }
    }
}

/// Coerced field arguments: borrowed directly from [`CollectedField::pre_coerced_args`]
/// (or [`EMPTY_STATIC_ARGS`]) with zero allocations across list items, or owned when
/// coerced on demand for a single object field so `resolve_taking_args` can
/// move them without cloning.
pub(in crate::executor) enum FieldArgs<'a> {
    Borrowed(&'a OrderedMap<String, Value>),
    Owned(OrderedMap<String, Value>),
}

impl FieldArgs<'_> {
    #[inline]
    pub(in crate::executor) fn as_ref(&self) -> &OrderedMap<String, Value> {
        match self {
            Self::Borrowed(m) => m,
            Self::Owned(m) => m,
        }
    }

    #[inline]
    pub(in crate::executor) fn into_owned(self) -> OrderedMap<String, Value> {
        match self {
            Self::Borrowed(m) => m.clone(),
            Self::Owned(m) => m,
        }
    }
}

static EMPTY_STATIC_ARGS: OrderedMap<String, Value> = OrderedMap::new();

/// Resolve field arguments for `cf`, borrowing pre-coerced arguments when
/// compiled for a list or coercing on demand otherwise. On coercion error,
/// stamps the current item's path and location identically to the GraphQL spec.
#[inline]
pub(in crate::executor) fn resolve_field_args<'a, 'c>(
    ctx: &'a ExecCtx<'a>,
    field_def: &'a FieldDef,
    cf: &'c CollectedField<'a>,
    path: &ExecPath<'_, '_, 'a>,
) -> Result<FieldArgs<'c>, FieldOutcome> {
    if field_def.arguments.is_empty() {
        return Ok(FieldArgs::Borrowed(&EMPTY_STATIC_ARGS));
    }
    let field_node = cf.nodes.first();
    if let Some(pre) = &cf.pre_coerced_args {
        return match pre {
            Ok(args) => Ok(FieldArgs::Borrowed(args)),
            Err(err_template) => {
                let mut err = (**err_template).clone();
                err.path = path.to_vec();
                if err.locations.is_empty()
                    && let Some(loc) = ctx.location(field_node.span)
                {
                    err.locations.push(loc);
                }
                ctx.push_error(err);
                Err(if field_def.ty.is_non_null() {
                    FieldOutcome::NullBubble
                } else {
                    FieldOutcome::Value(Value::Null)
                })
            }
        };
    }
    match coerce_argument_values(
        ctx.schema,
        &field_def.arguments,
        &field_node.arguments,
        ctx.variables,
        ctx.source,
    ) {
        Ok(args) => Ok(FieldArgs::Owned(args)),
        Err(mut err) => {
            err.path = path.to_vec();
            if err.locations.is_empty()
                && let Some(loc) = ctx.location(field_node.span)
            {
                err.locations.push(loc);
            }
            ctx.push_error(*err);
            Err(if field_def.ty.is_non_null() {
                FieldOutcome::NullBubble
            } else {
                FieldOutcome::Value(Value::Null)
            })
        }
    }
}

/// Return value for [`execute_field_step`].
///
/// Embeds [`PendingDetachedField`] directly on [`Self::PendingDetached`] so
/// callers never couple enum variants with out-of-band `Option` slots or
/// `.expect()` unwraps, while keeping detached async resolution allocation-free
/// for the continuation metadata itself.
pub(in crate::executor) enum FieldStep<'a> {
    Ready(FieldOutcome),
    /// A detached async resolver suspended; owns its continuation metadata
    /// directly without extra heap boxing.
    PendingDetached(PendingDetachedField<'a>),
    /// Already-boxed pending field (nested async selection/list or borrowing
    /// `resolve()` fallback).
    PendingFuture(BoxFuture<'a, FieldOutcome>),
}

/// Reconstruct the response name from the first merged AST field node (avoids
/// storing a redundant 16-byte `&str` on [`PendingDetachedField`] and
/// [`PendingListDetached`]).
#[inline]
pub(in crate::executor) fn field_response_name<'a>(nodes: &OwnedFieldNodes<'a>) -> &'a str {
    let first = nodes.first();
    first
        .alias
        .as_ref()
        .map_or_else(|| first.name.as_str(), ast::Name::as_str)
}

/// Unboxed continuation state for an uninstrumented detached async resolver
/// future.
///
/// Omits redundant `response_name` (reconstructed from `field_nodes.first()`),
/// `inst_states` (instrumented detached fields box directly via
/// [`box_detached_with_inst`]), uses compact [`OwnedFieldNodes`], and stores
/// `parent_path: SavedPath<'a, 2>` (preserving depth `<= 3` zero-allocation
/// coverage while saving 72 bytes vs storing full path + metadata).
pub(in crate::executor) struct PendingDetachedField<'a> {
    pub(in crate::executor) fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
    pub(in crate::executor) parent_type: &'a ObjectType,
    pub(in crate::executor) field_def: &'a FieldDef,
    pub(in crate::executor) field_nodes: OwnedFieldNodes<'a>,
    pub(in crate::executor) named_return_type: Option<&'a TypeDef>,
    pub(in crate::executor) child_selection: Option<Arc<CompiledSelection<'a>>>,
    pub(in crate::executor) parent_path: SavedPath<'a, 2>,
    pub(in crate::executor) local_context: LocalContext,
}

impl<'a> PendingDetachedField<'a> {
    #[cold]
    #[inline(never)]
    pub(in crate::executor) fn into_boxed(
        self,
        ctx: &'a ExecCtx<'a>,
    ) -> BoxFuture<'a, FieldOutcome> {
        let response_name = field_response_name(&self.field_nodes);
        let path = self.parent_path.into_default_cap_with_field(response_name);
        let field_nodes = FieldNodes::from_owned_nodes(self.field_nodes);
        Box::pin(async move {
            let resolved = self.fut.await;
            // `finish_resolved_saved_async` observes cancellation itself, after
            // pairing `on_field_start` with `on_field_end`.
            finish_resolved_saved_async(
                ctx,
                self.parent_type,
                self.field_def,
                response_name,
                &self.field_def.name,
                field_nodes,
                self.named_return_type,
                self.child_selection.as_deref(),
                path,
                &self.local_context,
                InstStates::None,
                resolved,
            )
            .await
        })
    }
}

#[cold]
#[inline(never)]
pub(in crate::executor) fn box_detached_with_inst<'a>(
    field: FieldExecArgs<'a, '_>,
    fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
    path: &ExecPath<'_, '_, 'a>,
    inst_states: InstStates,
) -> BoxFuture<'a, FieldOutcome> {
    let FieldExecArgs {
        ctx,
        parent_type,
        field_def,
        cf,
        local,
    } = field;
    let response_name = cf.response_name;
    let field_nodes = cf.nodes.clone_ref();
    let named_return_type = cf.named_return_type;
    let child_selection = cf.child_selection.clone();
    let saved_path = path.to_saved();
    let local_context = local.clone();
    Box::pin(async move {
        let resolved = fut.await;
        // `finish_resolved_saved_async` observes cancellation itself, after
        // pairing `on_field_start` with `on_field_end`.
        finish_resolved_saved_async(
            ctx,
            parent_type,
            field_def,
            response_name,
            &field_def.name,
            field_nodes,
            named_return_type,
            child_selection.as_deref(),
            saved_path,
            &local_context,
            inst_states,
            resolved,
        )
        .await
    })
}

/// Explicit monotonic bubble status for in-place compaction loops that must
/// continue scanning remaining entries of `parent_map` even after a non-null
/// error bubbles, before producing an [`ObjectResult`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::executor) enum BubbleState {
    Building,
    Bubbled,
}

impl BubbleState {
    #[inline]
    pub(in crate::executor) const fn is_bubbled(self) -> bool {
        matches!(self, Self::Bubbled)
    }

    #[inline]
    pub(in crate::executor) fn bubble(&mut self) {
        *self = Self::Bubbled;
    }

    #[inline]
    pub(in crate::executor) const fn slot(self, idx: usize) -> ResultSlot {
        match self {
            Self::Building => ResultSlot::Active(idx),
            Self::Bubbled => ResultSlot::Discarded,
        }
    }

    #[inline]
    pub(in crate::executor) fn into_object_result(
        self,
        map: OrderedMap<String, Value>,
    ) -> ObjectResult {
        match self {
            Self::Building => ObjectResult::Building(map),
            Self::Bubbled => ObjectResult::Bubbled,
        }
    }
}

/// Compact 48-byte pending-field tracker for `AllDefault` selection sets
/// (never has detached custom resolvers).
pub(in crate::executor) enum PendingFutures<'a> {
    None,
    One {
        slot: ResultSlot,
        fut: BoxFuture<'a, FieldOutcome>,
    },
    Many {
        slots: Vec<ResultSlot>,
        futs: Vec<BoxFuture<'a, FieldOutcome>>,
    },
}

impl<'a> PendingFutures<'a> {
    #[inline]
    pub(in crate::executor) const fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    pub(in crate::executor) fn push(&mut self, slot: ResultSlot, fut: BoxFuture<'a, FieldOutcome>) {
        match std::mem::replace(self, Self::None) {
            Self::None => *self = Self::One { slot, fut },
            Self::One {
                slot: first_slot,
                fut: first_fut,
            } => {
                *self = Self::Many {
                    slots: vec![first_slot, slot],
                    futs: vec![first_fut, fut],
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
}

/// Explicit shape phase of [`PendingObjectFields`], pinned to
/// `PendingFieldsTransition` in `spec/ObjectFieldStaging.tla`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PendingFieldsPhase {
    None,
    OneDetached,
    OneFuture,
    Many,
}

/// Event driving [`pending_fields_transition`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PendingFieldsEvent {
    PushDetached,
    PushFuture,
}

/// Action returned by [`pending_fields_transition`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PendingFieldsAction {
    StoreOneDetached,
    StoreOneFuture,
    PromoteDetachedAndDetached,
    PromoteDetachedAndFuture,
    PromoteFutureAndDetached,
    PromoteFutureAndFuture,
    AppendDetachedToMany,
    AppendFutureToMany,
}

/// Pure 8-row transition table of [`PendingObjectFields`]
/// (`spec/ObjectFieldStaging.tla`).
#[deny(clippy::wildcard_enum_match_arm)]
#[inline]
pub(crate) const fn pending_fields_transition(
    phase: PendingFieldsPhase,
    event: PendingFieldsEvent,
) -> (PendingFieldsPhase, PendingFieldsAction) {
    use PendingFieldsAction as A;
    use PendingFieldsEvent as E;
    use PendingFieldsPhase as P;
    match phase {
        P::None => match event {
            E::PushDetached => (P::OneDetached, A::StoreOneDetached),
            E::PushFuture => (P::OneFuture, A::StoreOneFuture),
        },
        P::OneDetached => match event {
            E::PushDetached => (P::Many, A::PromoteDetachedAndDetached),
            E::PushFuture => (P::Many, A::PromoteDetachedAndFuture),
        },
        P::OneFuture => match event {
            E::PushDetached => (P::Many, A::PromoteFutureAndDetached),
            E::PushFuture => (P::Many, A::PromoteFutureAndFuture),
        },
        P::Many => match event {
            E::PushDetached => (P::Many, A::AppendDetachedToMany),
            E::PushFuture => (P::Many, A::AppendFutureToMany),
        },
    }
}

/// Self-contained pending-field tracker for selection sets that may include
/// detached custom resolvers: embeds [`PendingDetachedField`] directly on
/// [`Self::OneDetached`] so no external `Option` slot or `.expect()` exists.
pub(in crate::executor) enum PendingObjectFields<'a> {
    None,
    OneDetached {
        slot: ResultSlot,
        pending: PendingDetachedField<'a>,
    },
    OneFuture {
        slot: ResultSlot,
        fut: BoxFuture<'a, FieldOutcome>,
    },
    Many {
        slots: Vec<ResultSlot>,
        futs: Vec<BoxFuture<'a, FieldOutcome>>,
    },
}

impl<'a> PendingObjectFields<'a> {
    #[inline]
    pub(in crate::executor) const fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    #[inline]
    pub(crate) const fn phase(&self) -> PendingFieldsPhase {
        match self {
            Self::None => PendingFieldsPhase::None,
            Self::OneDetached { .. } => PendingFieldsPhase::OneDetached,
            Self::OneFuture { .. } => PendingFieldsPhase::OneFuture,
            Self::Many { .. } => PendingFieldsPhase::Many,
        }
    }

    #[cold]
    #[inline(never)]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(in crate::executor) fn push_detached(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        slot: ResultSlot,
        pd: PendingDetachedField<'a>,
    ) {
        let (expected_phase, action) =
            pending_fields_transition(self.phase(), PendingFieldsEvent::PushDetached);
        match action {
            PendingFieldsAction::AppendDetachedToMany => {
                let Self::Many { slots, futs } = self else {
                    unreachable!("AppendDetachedToMany only fires on Many")
                };
                slots.push(slot);
                futs.push(pd.into_boxed(ctx));
            }
            PendingFieldsAction::StoreOneDetached => {
                *self = Self::OneDetached { slot, pending: pd };
            }
            PendingFieldsAction::PromoteDetachedAndDetached => {
                let Self::OneDetached {
                    slot: first_slot,
                    pending: first_pd,
                } = std::mem::replace(self, Self::None)
                else {
                    unreachable!("PromoteDetachedAndDetached only fires on OneDetached")
                };
                *self = Self::Many {
                    slots: vec![first_slot, slot],
                    futs: vec![first_pd.into_boxed(ctx), pd.into_boxed(ctx)],
                };
            }
            PendingFieldsAction::PromoteFutureAndDetached => {
                let Self::OneFuture {
                    slot: first_slot,
                    fut: first_fut,
                } = std::mem::replace(self, Self::None)
                else {
                    unreachable!("PromoteFutureAndDetached only fires on OneFuture")
                };
                *self = Self::Many {
                    slots: vec![first_slot, slot],
                    futs: vec![first_fut, pd.into_boxed(ctx)],
                };
            }
            PendingFieldsAction::StoreOneFuture
            | PendingFieldsAction::PromoteDetachedAndFuture
            | PendingFieldsAction::PromoteFutureAndFuture
            | PendingFieldsAction::AppendFutureToMany => {
                unreachable!("PushDetached never produces a PushFuture action");
            }
        }
        debug_assert_eq!(self.phase(), expected_phase);
    }

    #[cold]
    #[inline(never)]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(in crate::executor) fn push_future(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        slot: ResultSlot,
        fut: BoxFuture<'a, FieldOutcome>,
    ) {
        let (expected_phase, action) =
            pending_fields_transition(self.phase(), PendingFieldsEvent::PushFuture);
        match action {
            PendingFieldsAction::AppendFutureToMany => {
                let Self::Many { slots, futs } = self else {
                    unreachable!("AppendFutureToMany only fires on Many")
                };
                slots.push(slot);
                futs.push(fut);
            }
            PendingFieldsAction::StoreOneFuture => {
                *self = Self::OneFuture { slot, fut };
            }
            PendingFieldsAction::PromoteDetachedAndFuture => {
                let Self::OneDetached {
                    slot: first_slot,
                    pending: first_pd,
                } = std::mem::replace(self, Self::None)
                else {
                    unreachable!("PromoteDetachedAndFuture only fires on OneDetached")
                };
                *self = Self::Many {
                    slots: vec![first_slot, slot],
                    futs: vec![first_pd.into_boxed(ctx), fut],
                };
            }
            PendingFieldsAction::PromoteFutureAndFuture => {
                let Self::OneFuture {
                    slot: first_slot,
                    fut: first_fut,
                } = std::mem::replace(self, Self::None)
                else {
                    unreachable!("PromoteFutureAndFuture only fires on OneFuture")
                };
                *self = Self::Many {
                    slots: vec![first_slot, slot],
                    futs: vec![first_fut, fut],
                };
            }
            PendingFieldsAction::StoreOneDetached
            | PendingFieldsAction::PromoteDetachedAndDetached
            | PendingFieldsAction::PromoteFutureAndDetached
            | PendingFieldsAction::AppendDetachedToMany => {
                unreachable!("PushFuture never produces a PushDetached action");
            }
        }
        debug_assert_eq!(self.phase(), expected_phase);
    }

    /// Convert finished object scan state into a [`HybridStep`], preserving the
    /// unboxed `OneDetached` fast path for list/stream callers while keeping
    /// the synchronous `None` path inline without moving `PendingDetachedField`.
    #[inline]
    pub(in crate::executor) fn into_hybrid_step(
        self,
        ctx: &'a ExecCtx<'a>,
        object: ObjectResult,
    ) -> HybridStep<'a> {
        if self.is_none() {
            HybridStep::Ready(object.into_object_result())
        } else {
            self.into_hybrid_step_pending(ctx, object)
        }
    }

    #[cold]
    #[inline(never)]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(in crate::executor) fn into_hybrid_step_pending(
        self,
        ctx: &'a ExecCtx<'a>,
        object: ObjectResult,
    ) -> HybridStep<'a> {
        match self {
            Self::None => HybridStep::Ready(object.into_object_result()),
            Self::OneDetached { slot, pending } => HybridStep::OneDetached {
                object,
                slot,
                pending,
            },
            Self::OneFuture { .. } | Self::Many { .. } => {
                match finalize_pending_object_results(ctx, object, self) {
                    StepResult::Ready(r) => HybridStep::Ready(r),
                    StepResult::Pending(fut) => HybridStep::Pending(fut),
                }
            }
        }
    }
}

/// Compact 32-byte per-field outcome for multi-custom-field hybrid staging
/// (`HybridCustomQueue::OneCompact` / `ManyFutures` / `ManyWithDetached`).
pub(in crate::executor) enum HybridCompactSlot<'a> {
    Ready(FieldOutcome),
    PendingFuture(BoxFuture<'a, FieldOutcome>),
}

/// Inline-first buffer for multi-custom-field compact Phase-1 outcomes: stores
/// up to 3 entries inline inside the footprint already paid by
/// [`HybridCustomQueue::OneDetached`] (zero heap allocations for 2–3 custom
/// fields, spilling to an exact-capacity `Vec` for 4+).
pub(in crate::executor) enum CompactEntries<'a> {
    Inline {
        len: u8,
        slots: [(usize, HybridCompactSlot<'a>); 3],
    },
    Heap(Vec<(usize, HybridCompactSlot<'a>)>),
}

impl<'a> CompactEntries<'a> {
    #[inline]
    pub(in crate::executor) fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Heap(v) => v.len(),
        }
    }

    #[inline]
    pub(in crate::executor) fn get_idx(&self, cursor: usize) -> Option<usize> {
        match self {
            Self::Inline { len, slots } => (cursor < usize::from(*len)).then(|| slots[cursor].0),
            Self::Heap(v) => v.get(cursor).map(|(i, _)| *i),
        }
    }

    #[inline]
    pub(in crate::executor) fn push(
        &mut self,
        idx: usize,
        slot: HybridCompactSlot<'a>,
        rest: &[CollectedField<'a>],
    ) {
        match self {
            Self::Inline { len, slots } if usize::from(*len) < slots.len() => {
                let i = usize::from(*len);
                slots[i] = (idx, slot);
                *len += 1;
            }
            Self::Inline { .. } => self.spill_to_heap(idx, slot, rest),
            Self::Heap(v) => v.push((idx, slot)),
        }
    }

    #[cold]
    #[inline(never)]
    pub(in crate::executor) fn spill_to_heap(
        &mut self,
        idx: usize,
        slot: HybridCompactSlot<'a>,
        rest: &[CollectedField<'a>],
    ) {
        let Self::Inline { len, slots } = self else {
            unreachable!("only full Inline entries spill")
        };
        let staged = usize::from(*len);
        let remaining = rest.iter().filter(|cf| cf.resolver.is_some()).count();
        let mut vec = Vec::with_capacity(staged + 1 + remaining);
        for entry in slots.iter_mut().take(staged) {
            let entry_idx = entry.0;
            let entry_slot =
                std::mem::replace(&mut entry.1, HybridCompactSlot::Ready(FieldOutcome::Omit));
            vec.push((entry_idx, entry_slot));
        }
        vec.push((idx, slot));
        *self = Self::Heap(vec);
    }

    #[inline]
    pub(in crate::executor) fn take_at(&mut self, cursor: usize) -> HybridCompactSlot<'a> {
        match self {
            Self::Inline { slots, .. } => std::mem::replace(
                &mut slots[cursor].1,
                HybridCompactSlot::Ready(FieldOutcome::Omit),
            ),
            Self::Heap(v) => std::mem::replace(
                &mut v[cursor].1,
                HybridCompactSlot::Ready(FieldOutcome::Omit),
            ),
        }
    }

    #[cold]
    #[inline(never)]
    pub(in crate::executor) fn into_vec(self) -> Vec<(usize, HybridCompactSlot<'a>)> {
        match self {
            Self::Heap(v) => v,
            Self::Inline { len, mut slots } => {
                let n = usize::from(len);
                let mut v = Vec::with_capacity(n);
                for entry in slots.iter_mut().take(n) {
                    let entry_idx = entry.0;
                    let entry_slot = std::mem::replace(
                        &mut entry.1,
                        HybridCompactSlot::Ready(FieldOutcome::Omit),
                    );
                    v.push((entry_idx, entry_slot));
                }
                v
            }
        }
    }
}

/// Target for reserving a [`ResultSlot`] only when a staged custom field is
/// actually pending, avoiding closure monomorphization on the cold detached
/// path.
pub(in crate::executor) enum SlotTarget<'a> {
    Builder(&'a mut ObjectBuilder, &'a str),
    InPlace(BubbleState, usize),
}

impl SlotTarget<'_> {
    #[inline]
    pub(in crate::executor) fn reserve(self) -> ResultSlot {
        match self {
            Self::Builder(entries, name) => entries.reserve_slot(name),
            Self::InPlace(bubble, idx) => bubble.slot(idx),
        }
    }
}

/// Compact 32-byte outcome of consuming one staged Phase-1 custom field in
/// Phase 2: synchronous outcomes return inline; pending futures and detached
/// continuations are routed directly into [`PendingObjectFields`].
pub(in crate::executor) enum TakenCustom {
    Ready(FieldOutcome),
    QueuedPending,
}

/// Explicit shape phase of [`HybridCustomQueue`], pinned to
/// `HybridQueueTransition` in `spec/ObjectFieldStaging.tla`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HybridQueuePhase {
    Empty,
    OneCompact,
    OneDetached,
    ManyFutures,
    ManyWithDetached,
}

/// Event driving [`hybrid_queue_transition`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HybridQueueEvent {
    PushCompact,
    PushDetached,
    TakeCompactMore,
    TakeCompactLast,
    TakeDetachedMore,
    TakeDetachedLast,
}

/// Action returned by [`hybrid_queue_transition`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HybridQueueAction {
    StoreOne,
    PromoteToManyFutures,
    PromoteToManyWithDetached,
    PromoteDetachedAndBoxIncoming,
    AppendCompact,
    AttachDetached,
    BoxAndAppendIncoming,
    PopOne,
    PopEntry,
    PopDetached,
    Invalid,
}

/// Pure 30-row transition table of [`HybridCustomQueue`]
/// (`spec/ObjectFieldStaging.tla`).
#[deny(clippy::wildcard_enum_match_arm)]
#[inline]
pub(crate) const fn hybrid_queue_transition(
    phase: HybridQueuePhase,
    event: HybridQueueEvent,
) -> (HybridQueuePhase, HybridQueueAction) {
    use HybridQueueAction as A;
    use HybridQueueEvent as E;
    use HybridQueuePhase as P;
    match phase {
        P::Empty => match event {
            E::PushCompact => (P::OneCompact, A::StoreOne),
            E::PushDetached => (P::OneDetached, A::StoreOne),
            E::TakeCompactMore | E::TakeCompactLast | E::TakeDetachedMore | E::TakeDetachedLast => {
                (P::Empty, A::Invalid)
            }
        },
        P::OneCompact => match event {
            E::PushCompact => (P::ManyFutures, A::PromoteToManyFutures),
            E::PushDetached => (P::ManyWithDetached, A::PromoteToManyWithDetached),
            E::TakeCompactLast => (P::Empty, A::PopOne),
            E::TakeCompactMore | E::TakeDetachedMore | E::TakeDetachedLast => {
                (P::OneCompact, A::Invalid)
            }
        },
        P::OneDetached => match event {
            E::PushCompact => (P::ManyWithDetached, A::PromoteToManyWithDetached),
            E::PushDetached => (P::ManyWithDetached, A::PromoteDetachedAndBoxIncoming),
            E::TakeDetachedLast => (P::Empty, A::PopOne),
            E::TakeCompactMore | E::TakeCompactLast | E::TakeDetachedMore => {
                (P::OneDetached, A::Invalid)
            }
        },
        P::ManyFutures => match event {
            E::PushCompact => (P::ManyFutures, A::AppendCompact),
            E::PushDetached => (P::ManyWithDetached, A::AttachDetached),
            E::TakeCompactMore => (P::ManyFutures, A::PopEntry),
            E::TakeCompactLast => (P::Empty, A::PopEntry),
            E::TakeDetachedMore | E::TakeDetachedLast => (P::ManyFutures, A::Invalid),
        },
        P::ManyWithDetached => match event {
            E::PushCompact => (P::ManyWithDetached, A::AppendCompact),
            E::PushDetached => (P::ManyWithDetached, A::BoxAndAppendIncoming),
            E::TakeCompactMore => (P::ManyWithDetached, A::PopEntry),
            E::TakeDetachedMore => (P::ManyFutures, A::PopDetached),
            E::TakeDetachedLast => (P::Empty, A::PopDetached),
            E::TakeCompactLast => (P::ManyWithDetached, A::Invalid),
        },
    }
}

/// Self-contained Phase-1 custom-resolver staging queue consumed in strictly
/// increasing field-index order during Phase 2.
///
/// Embeds a single unboxed [`PendingDetachedField`] on [`Self::OneDetached`]
/// (zero heap allocations for 1-custom-field async lists), boxes the detached
/// continuation only on the cold multi-custom [`Self::ManyWithDetached`]
/// variant, and stores up to 3 compact outcomes inline on [`Self::ManyFutures`]
/// inside the same footprint.
pub(in crate::executor) enum HybridCustomQueue<'a> {
    Empty,
    OneCompact {
        idx: usize,
        slot: HybridCompactSlot<'a>,
    },
    OneDetached {
        idx: usize,
        pending: PendingDetachedField<'a>,
    },
    ManyFutures {
        cursor: usize,
        entries: CompactEntries<'a>,
    },
    ManyWithDetached {
        cursor: usize,
        entries: Vec<(usize, HybridCompactSlot<'a>)>,
        detached_idx: usize,
        detached: Box<PendingDetachedField<'a>>,
    },
}

impl<'a> HybridCustomQueue<'a> {
    #[inline]
    pub(in crate::executor) const fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    #[inline]
    pub(crate) const fn phase(&self) -> HybridQueuePhase {
        match self {
            Self::Empty => HybridQueuePhase::Empty,
            Self::OneCompact { .. } => HybridQueuePhase::OneCompact,
            Self::OneDetached { .. } => HybridQueuePhase::OneDetached,
            Self::ManyFutures { .. } => HybridQueuePhase::ManyFutures,
            Self::ManyWithDetached { .. } => HybridQueuePhase::ManyWithDetached,
        }
    }

    /// Fast-path compact push (`Ready` / `PendingFuture`): handles `Empty`,
    /// `OneCompact`, and `ManyFutures` inline without touching
    /// [`PendingDetachedField`], outlining `OneDetached` / `ManyWithDetached`
    /// transitions. `rest` is the selection after `idx`; it only sizes the heap
    /// spill.
    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    pub(in crate::executor) fn push_compact(
        &mut self,
        idx: usize,
        slot: HybridCompactSlot<'a>,
        rest: &[CollectedField<'a>],
    ) {
        let (expected_phase, action) =
            hybrid_queue_transition(self.phase(), HybridQueueEvent::PushCompact);
        match action {
            HybridQueueAction::StoreOne => {
                *self = Self::OneCompact { idx, slot };
            }
            HybridQueueAction::PromoteToManyFutures => {
                self.promote_one_compact_to_many(idx, slot);
            }
            HybridQueueAction::AppendCompact => match self {
                Self::ManyFutures { entries, .. } => entries.push(idx, slot, rest),
                Self::ManyWithDetached { entries, .. } => entries.push((idx, slot)),
                Self::Empty | Self::OneCompact { .. } | Self::OneDetached { .. } => {
                    unreachable!("AppendCompact only fires on Many states")
                }
            },
            HybridQueueAction::PromoteToManyWithDetached => {
                self.promote_one_detached_with_compact(idx, slot);
            }
            HybridQueueAction::PromoteDetachedAndBoxIncoming
            | HybridQueueAction::AttachDetached
            | HybridQueueAction::BoxAndAppendIncoming
            | HybridQueueAction::PopOne
            | HybridQueueAction::PopEntry
            | HybridQueueAction::PopDetached
            | HybridQueueAction::Invalid => {
                unreachable!("PushCompact never produces detached/pop/invalid action");
            }
        }
        debug_assert_eq!(self.phase(), expected_phase);
    }

    #[inline(never)]
    pub(in crate::executor) fn promote_one_compact_to_many(
        &mut self,
        idx: usize,
        slot: HybridCompactSlot<'a>,
    ) {
        let Self::OneCompact {
            idx: first_idx,
            slot: first_slot_ref,
        } = self
        else {
            unreachable!("PromoteToManyFutures only fires on OneCompact")
        };
        let first_idx = *first_idx;
        let first_slot =
            std::mem::replace(first_slot_ref, HybridCompactSlot::Ready(FieldOutcome::Omit));
        *self = Self::ManyFutures {
            cursor: 0,
            entries: CompactEntries::Inline {
                len: 2,
                slots: [
                    (first_idx, first_slot),
                    (idx, slot),
                    (0, HybridCompactSlot::Ready(FieldOutcome::Omit)),
                ],
            },
        };
    }

    #[cold]
    #[inline(never)]
    pub(in crate::executor) fn promote_one_detached_with_compact(
        &mut self,
        idx: usize,
        slot: HybridCompactSlot<'a>,
    ) {
        let Self::OneDetached {
            idx: first_idx,
            pending: detached,
        } = std::mem::replace(self, Self::Empty)
        else {
            unreachable!("compact PromoteToManyWithDetached only fires on OneDetached")
        };
        *self = Self::ManyWithDetached {
            cursor: 0,
            entries: vec![(idx, slot)],
            detached_idx: first_idx,
            detached: Box::new(detached),
        };
    }

    /// Cold detached push: writes `Empty -> OneDetached` directly in place and
    /// outlines multi-custom promotion/boxing into [`Self::push_detached_non_empty`].
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(in crate::executor) fn push_detached(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        idx: usize,
        pd: PendingDetachedField<'a>,
    ) {
        if matches!(self, Self::Empty) {
            let (expected_phase, action) =
                hybrid_queue_transition(HybridQueuePhase::Empty, HybridQueueEvent::PushDetached);
            debug_assert_eq!(action, HybridQueueAction::StoreOne);
            *self = Self::OneDetached { idx, pending: pd };
            debug_assert_eq!(self.phase(), expected_phase);
            return;
        }
        self.push_detached_non_empty(ctx, idx, pd);
    }

    #[cold]
    #[inline(never)]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(in crate::executor) fn push_detached_non_empty(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        idx: usize,
        pd: PendingDetachedField<'a>,
    ) {
        let (expected_phase, action) =
            hybrid_queue_transition(self.phase(), HybridQueueEvent::PushDetached);
        match action {
            HybridQueueAction::StoreOne => {
                *self = Self::OneDetached { idx, pending: pd };
            }
            HybridQueueAction::PromoteToManyWithDetached => {
                let Self::OneCompact {
                    idx: first_idx,
                    slot: first_slot,
                } = std::mem::replace(self, Self::Empty)
                else {
                    unreachable!("detached PromoteToManyWithDetached only fires on OneCompact")
                };
                *self = Self::ManyWithDetached {
                    cursor: 0,
                    entries: vec![(first_idx, first_slot)],
                    detached_idx: idx,
                    detached: Box::new(pd),
                };
            }
            HybridQueueAction::PromoteDetachedAndBoxIncoming => {
                let Self::OneDetached {
                    idx: first_idx,
                    pending: first_pd,
                } = std::mem::replace(self, Self::Empty)
                else {
                    unreachable!("PromoteDetachedAndBoxIncoming only fires on OneDetached")
                };
                *self = Self::ManyWithDetached {
                    cursor: 0,
                    entries: vec![(idx, HybridCompactSlot::PendingFuture(pd.into_boxed(ctx)))],
                    detached_idx: first_idx,
                    detached: Box::new(first_pd),
                };
            }
            HybridQueueAction::AttachDetached => {
                let Self::ManyFutures { cursor, entries } = std::mem::replace(self, Self::Empty)
                else {
                    unreachable!("AttachDetached only fires on ManyFutures")
                };
                *self = Self::ManyWithDetached {
                    cursor,
                    entries: entries.into_vec(),
                    detached_idx: idx,
                    detached: Box::new(pd),
                };
            }
            HybridQueueAction::BoxAndAppendIncoming => {
                let Self::ManyWithDetached { entries, .. } = self else {
                    unreachable!("BoxAndAppendIncoming only fires on ManyWithDetached")
                };
                entries.push((idx, HybridCompactSlot::PendingFuture(pd.into_boxed(ctx))));
            }
            HybridQueueAction::PromoteToManyFutures
            | HybridQueueAction::AppendCompact
            | HybridQueueAction::PopOne
            | HybridQueueAction::PopEntry
            | HybridQueueAction::PopDetached
            | HybridQueueAction::Invalid => {
                unreachable!("PushDetached never produces compact/pop/invalid action");
            }
        }
        debug_assert_eq!(self.phase(), expected_phase);
    }

    /// Consume the next staged custom-field outcome at `target_idx`, returning
    /// compact outcomes inline in 32 bytes and routing pending/detached fields
    /// directly into `pending`.
    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    pub(in crate::executor) fn take_into(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        target_idx: usize,
        pending: &mut PendingObjectFields<'a>,
        target: SlotTarget<'_>,
    ) -> Option<TakenCustom> {
        match self {
            Self::Empty => None,
            Self::OneCompact { idx, slot } => {
                if *idx != target_idx {
                    return None;
                }
                let (expected_phase, action) = hybrid_queue_transition(
                    HybridQueuePhase::OneCompact,
                    HybridQueueEvent::TakeCompactLast,
                );
                debug_assert_eq!(action, HybridQueueAction::PopOne);
                let taken = std::mem::replace(slot, HybridCompactSlot::Ready(FieldOutcome::Omit));
                *self = Self::Empty;
                debug_assert_eq!(self.phase(), expected_phase);
                Some(match taken {
                    HybridCompactSlot::Ready(o) => TakenCustom::Ready(o),
                    HybridCompactSlot::PendingFuture(f) => {
                        pending.push_future(ctx, target.reserve(), f);
                        TakenCustom::QueuedPending
                    }
                })
            }
            Self::ManyFutures { cursor, entries } => {
                if entries.get_idx(*cursor) != Some(target_idx) {
                    return None;
                }
                let is_last = *cursor + 1 == entries.len();
                let ev = if is_last {
                    HybridQueueEvent::TakeCompactLast
                } else {
                    HybridQueueEvent::TakeCompactMore
                };
                let (expected_phase, action) =
                    hybrid_queue_transition(HybridQueuePhase::ManyFutures, ev);
                debug_assert_eq!(action, HybridQueueAction::PopEntry);
                let taken = entries.take_at(*cursor);
                *cursor += 1;
                if is_last {
                    *self = Self::Empty;
                }
                debug_assert_eq!(self.phase(), expected_phase);
                Some(match taken {
                    HybridCompactSlot::Ready(o) => TakenCustom::Ready(o),
                    HybridCompactSlot::PendingFuture(f) => {
                        pending.push_future(ctx, target.reserve(), f);
                        TakenCustom::QueuedPending
                    }
                })
            }
            Self::OneDetached { .. } | Self::ManyWithDetached { .. } => {
                self.take_detached_into(ctx, target_idx, pending, target)
            }
        }
    }

    #[cold]
    #[inline(never)]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(in crate::executor) fn take_detached_into(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        target_idx: usize,
        pending: &mut PendingObjectFields<'a>,
        target: SlotTarget<'_>,
    ) -> Option<TakenCustom> {
        let ev = self.next_take_event(target_idx)?;
        let (expected_phase, action) = hybrid_queue_transition(self.phase(), ev);
        let out = match action {
            HybridQueueAction::PopOne => match std::mem::replace(self, Self::Empty) {
                Self::OneDetached { pending: pd, .. } => {
                    let slot = target.reserve();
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
                    Some(TakenCustom::QueuedPending)
                }
                Self::Empty
                | Self::OneCompact { .. }
                | Self::ManyFutures { .. }
                | Self::ManyWithDetached { .. } => {
                    unreachable!("cold PopOne only fires on OneDetached")
                }
            },
            HybridQueueAction::PopEntry => {
                let slot = match self {
                    Self::ManyWithDetached {
                        cursor, entries, ..
                    } => {
                        let slot = std::mem::replace(
                            &mut entries[*cursor].1,
                            HybridCompactSlot::Ready(FieldOutcome::Omit),
                        );
                        *cursor += 1;
                        slot
                    }
                    Self::Empty
                    | Self::OneCompact { .. }
                    | Self::OneDetached { .. }
                    | Self::ManyFutures { .. } => {
                        unreachable!("cold PopEntry only fires on ManyWithDetached")
                    }
                };
                Some(match slot {
                    HybridCompactSlot::Ready(o) => TakenCustom::Ready(o),
                    HybridCompactSlot::PendingFuture(f) => {
                        pending.push_future(ctx, target.reserve(), f);
                        TakenCustom::QueuedPending
                    }
                })
            }
            HybridQueueAction::PopDetached => match std::mem::replace(self, Self::Empty) {
                Self::ManyWithDetached {
                    cursor,
                    entries,
                    detached,
                    ..
                } => {
                    if cursor < entries.len() {
                        *self = Self::ManyFutures {
                            cursor,
                            entries: CompactEntries::Heap(entries),
                        };
                    }
                    pending.push_detached(ctx, target.reserve(), *detached);
                    Some(TakenCustom::QueuedPending)
                }
                Self::Empty
                | Self::OneCompact { .. }
                | Self::OneDetached { .. }
                | Self::ManyFutures { .. } => {
                    unreachable!("PopDetached only fires on ManyWithDetached")
                }
            },
            HybridQueueAction::StoreOne
            | HybridQueueAction::PromoteToManyFutures
            | HybridQueueAction::PromoteToManyWithDetached
            | HybridQueueAction::PromoteDetachedAndBoxIncoming
            | HybridQueueAction::AppendCompact
            | HybridQueueAction::AttachDetached
            | HybridQueueAction::BoxAndAppendIncoming
            | HybridQueueAction::Invalid => {
                unreachable!("validated take event never produces push/invalid action")
            }
        };
        debug_assert_eq!(self.phase(), expected_phase);
        out
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    pub(in crate::executor) fn next_take_event(
        &self,
        target_idx: usize,
    ) -> Option<HybridQueueEvent> {
        match self {
            Self::Empty => None,
            Self::OneCompact { idx, .. } => {
                (*idx == target_idx).then_some(HybridQueueEvent::TakeCompactLast)
            }
            Self::OneDetached { idx, .. } => {
                (*idx == target_idx).then_some(HybridQueueEvent::TakeDetachedLast)
            }
            Self::ManyFutures { cursor, entries } => {
                if entries.get_idx(*cursor) != Some(target_idx) {
                    return None;
                }
                Some(if *cursor + 1 == entries.len() {
                    HybridQueueEvent::TakeCompactLast
                } else {
                    HybridQueueEvent::TakeCompactMore
                })
            }
            Self::ManyWithDetached {
                cursor,
                entries,
                detached_idx,
                ..
            } => {
                if *detached_idx == target_idx {
                    Some(if *cursor < entries.len() {
                        HybridQueueEvent::TakeDetachedMore
                    } else {
                        HybridQueueEvent::TakeDetachedLast
                    })
                } else {
                    let entry = entries.get(*cursor)?;
                    if entry.0 != target_idx {
                        return None;
                    }
                    Some(HybridQueueEvent::TakeCompactMore)
                }
            }
        }
    }
}

/// Explicit lifecycle phase of hybrid owned/typed object execution, pinned to
/// `HybridExecTransition` in `spec/ObjectFieldStaging.tla`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HybridExecPhase {
    Phase1,
    Phase2,
    Finalizing,
    Done,
    Cancelled,
}

/// Event driving [`hybrid_exec_transition`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HybridExecEvent {
    Cancel,
    Phase1FieldDone,
    Phase1Exhausted,
    Phase2FieldDone,
    Phase2AllSync,
    Phase2HasPending,
    PendingSettled,
}

/// Action returned by [`hybrid_exec_transition`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HybridExecAction {
    ContinuePhase1,
    EnterPhase2,
    ContinuePhase2,
    FinalizeSync,
    AwaitPending,
    CompleteObject,
    FlushAndAbortCancelled,
    Invalid,
}

/// Pure 35-row transition table of hybrid object execution
/// (`spec/ObjectFieldStaging.tla`).
#[deny(clippy::wildcard_enum_match_arm)]
#[inline]
pub(crate) const fn hybrid_exec_transition(
    phase: HybridExecPhase,
    event: HybridExecEvent,
) -> (HybridExecPhase, HybridExecAction) {
    use HybridExecAction as A;
    use HybridExecEvent as E;
    use HybridExecPhase as P;
    match phase {
        P::Phase1 => match event {
            E::Cancel => (P::Cancelled, A::FlushAndAbortCancelled),
            E::Phase1FieldDone => (P::Phase1, A::ContinuePhase1),
            E::Phase1Exhausted => (P::Phase2, A::EnterPhase2),
            E::Phase2FieldDone | E::Phase2AllSync | E::Phase2HasPending | E::PendingSettled => {
                (P::Phase1, A::Invalid)
            }
        },
        P::Phase2 => match event {
            E::Cancel => (P::Cancelled, A::FlushAndAbortCancelled),
            E::Phase2FieldDone => (P::Phase2, A::ContinuePhase2),
            E::Phase2AllSync => (P::Done, A::FinalizeSync),
            E::Phase2HasPending => (P::Finalizing, A::AwaitPending),
            E::Phase1FieldDone | E::Phase1Exhausted | E::PendingSettled => (P::Phase2, A::Invalid),
        },
        P::Finalizing => match event {
            E::Cancel => (P::Cancelled, A::FlushAndAbortCancelled),
            E::PendingSettled => (P::Done, A::CompleteObject),
            E::Phase1FieldDone
            | E::Phase1Exhausted
            | E::Phase2FieldDone
            | E::Phase2AllSync
            | E::Phase2HasPending => (P::Finalizing, A::Invalid),
        },
        P::Done => match event {
            E::Cancel
            | E::Phase1FieldDone
            | E::Phase1Exhausted
            | E::Phase2FieldDone
            | E::Phase2AllSync
            | E::Phase2HasPending
            | E::PendingSettled => (P::Done, A::Invalid),
        },
        P::Cancelled => match event {
            E::Cancel
            | E::Phase1FieldDone
            | E::Phase1Exhausted
            | E::Phase2FieldDone
            | E::Phase2AllSync
            | E::Phase2HasPending
            | E::PendingSettled => (P::Cancelled, A::Invalid),
        },
    }
}

pub(in crate::executor) struct Phase1ErrorsInner<'a> {
    errors: &'a ErrorSink<'a>,
    cursor: usize,
    entries: Vec<(usize, Vec<GraphQLError>)>,
}

/// Errors emitted synchronously by custom resolvers during hybrid Phase 1,
/// buffered out-of-line so Phase 2 can re-emit them in document order alongside
/// default-field errors. Zero allocations and zero mutex locks when no errors
/// occur.
///
/// Implements [`Drop`] so early return, cooperative cancellation, or panic
/// unwind in Phase 1 or Phase 2 can never silently drop buffered Phase-1 errors.
pub(in crate::executor) struct Phase1Errors<'a>(Option<Box<Phase1ErrorsInner<'a>>>);

impl<'a> Phase1Errors<'a> {
    #[inline]
    pub(in crate::executor) const fn new() -> Self {
        Self(None)
    }

    #[inline]
    pub(in crate::executor) fn record_if_any(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        field_idx: usize,
        err_mark: usize,
    ) {
        if ctx.errors.count_fast() > err_mark {
            self.record_cold(&ctx.errors, field_idx, err_mark);
        }
    }

    #[cold]
    #[inline(never)]
    pub(in crate::executor) fn record_cold(
        &mut self,
        errors: &'a ErrorSink<'a>,
        field_idx: usize,
        err_mark: usize,
    ) {
        let drained = errors.truncate_and_drain(err_mark);
        if drained.is_empty() {
            return;
        }
        let inner = self.0.get_or_insert_with(|| {
            Box::new(Phase1ErrorsInner {
                errors,
                cursor: 0,
                entries: Vec::new(),
            })
        });
        inner.entries.push((field_idx, drained));
    }

    #[inline]
    pub(in crate::executor) fn flush_field(&mut self, field_idx: usize) {
        if self.0.is_some() {
            self.flush_field_cold(field_idx);
        }
    }

    #[cold]
    #[inline(never)]
    pub(in crate::executor) fn flush_field_cold(&mut self, field_idx: usize) {
        let Some(inner) = self.0.as_mut() else {
            return;
        };
        if let Some((idx, errs)) = inner.entries.get_mut(inner.cursor)
            && *idx == field_idx
        {
            inner.errors.extend(std::mem::take(errs));
            inner.cursor += 1;
            if inner.cursor == inner.entries.len() {
                self.0 = None;
            }
        }
    }

    #[inline]
    pub(in crate::executor) fn flush_remaining(&mut self) {
        if self.0.is_some() {
            self.flush_remaining_cold();
        }
    }

    #[cold]
    #[inline(never)]
    pub(in crate::executor) fn flush_remaining_cold(&mut self) {
        let Some(mut inner) = self.0.take() else {
            return;
        };
        for (_, errs) in inner.entries.drain(inner.cursor..) {
            inner.errors.extend(errs);
        }
    }

    #[cfg(debug_assertions)]
    pub(in crate::executor) fn is_drained(&self) -> bool {
        self.0
            .as_ref()
            .is_none_or(|inner| inner.cursor == inner.entries.len())
    }
}

impl Drop for Phase1Errors<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.0.is_some() {
            self.flush_remaining_cold();
        }
    }
}

/// Storage for the state carried across the hybrid Phase-1 -> Phase-2 handoff.
///
/// It stays put in the executing frame and is only reachable through the
/// pointer-sized [`HybridPhase1`] / [`HybridPhase2`] typestates borrowing it, so
/// consuming a phase never moves the (large) staging queue.
pub(in crate::executor) struct HybridStaged<'a> {
    queue: HybridCustomQueue<'a>,
    bubble: BubbleState,
    errors: Phase1Errors<'a>,
}

impl<'a> HybridStaged<'a> {
    #[inline]
    pub(in crate::executor) const fn new() -> Self {
        Self {
            queue: HybridCustomQueue::Empty,
            bubble: BubbleState::Building,
            errors: Phase1Errors::new(),
        }
    }

    #[inline]
    pub(in crate::executor) const fn begin_phase1(&mut self) -> HybridPhase1<'_, 'a> {
        HybridPhase1(self)
    }

    /// Cooperative cancellation from `phase`: drop the staged outcomes and flush
    /// every buffered Phase-1 error.
    #[cold]
    #[inline(never)]
    pub(in crate::executor) fn abort(&mut self, phase: HybridExecPhase) {
        debug_assert_eq!(
            hybrid_exec_transition(phase, HybridExecEvent::Cancel).1,
            HybridExecAction::FlushAndAbortCancelled
        );
        self.queue = HybridCustomQueue::Empty;
        self.errors.flush_remaining();
    }
}

/// Phase 1 of hybrid owned/typed object execution: custom resolvers start while
/// the parent value is intact and their outcomes are staged.
///
/// [`Self::enter_phase2`] and [`Self::abort`] consume it, so staging after the
/// handoff, taking a staged field before it, or entering Phase 2 after an abort
/// does not compile.
pub(in crate::executor) struct HybridPhase1<'s, 'a>(&'s mut HybridStaged<'a>);

/// Phase 2 of hybrid owned/typed object execution: staged outcomes are taken in
/// document order while default fields complete. Only
/// [`HybridPhase1::enter_phase2`] creates it; [`Self::finish`] and
/// [`Self::abort`] consume it.
pub(in crate::executor) struct HybridPhase2<'s, 'a>(&'s mut HybridStaged<'a>);

impl<'s, 'a> HybridPhase1<'s, 'a> {
    #[inline]
    pub(in crate::executor) fn record_compact_step(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        idx: usize,
        err_mark: usize,
        slot: HybridCompactSlot<'a>,
        rest: &[CollectedField<'a>],
    ) {
        debug_assert_eq!(
            hybrid_exec_transition(HybridExecPhase::Phase1, HybridExecEvent::Phase1FieldDone).1,
            HybridExecAction::ContinuePhase1
        );
        self.0.errors.record_if_any(ctx, idx, err_mark);
        if matches!(slot, HybridCompactSlot::Ready(FieldOutcome::NullBubble)) {
            self.0.bubble.bubble();
        }
        self.0.queue.push_compact(idx, slot, rest);
    }

    #[inline]
    pub(in crate::executor) fn record_detached_step(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        idx: usize,
        err_mark: usize,
        pd: PendingDetachedField<'a>,
    ) {
        debug_assert_eq!(
            hybrid_exec_transition(HybridExecPhase::Phase1, HybridExecEvent::Phase1FieldDone).1,
            HybridExecAction::ContinuePhase1
        );
        self.0.errors.record_if_any(ctx, idx, err_mark);
        self.0.queue.push_detached(ctx, idx, pd);
    }

    #[inline]
    pub(in crate::executor) fn enter_phase2(self) -> HybridPhase2<'s, 'a> {
        debug_assert_eq!(
            hybrid_exec_transition(HybridExecPhase::Phase1, HybridExecEvent::Phase1Exhausted).1,
            HybridExecAction::EnterPhase2
        );
        HybridPhase2(self.0)
    }

    #[inline]
    pub(in crate::executor) fn abort(self) {
        self.0.abort(HybridExecPhase::Phase1);
    }
}

impl<'a> HybridPhase2<'_, 'a> {
    /// Whether any Phase-1 custom field already bubbled a non-null error.
    #[inline]
    pub(in crate::executor) const fn bubble(&self) -> BubbleState {
        self.0.bubble
    }

    #[inline]
    pub(in crate::executor) fn take_custom_into(
        &mut self,
        ctx: &'a ExecCtx<'a>,
        idx: usize,
        pending: &mut PendingObjectFields<'a>,
        target: SlotTarget<'_>,
    ) -> Option<TakenCustom> {
        debug_assert_eq!(
            hybrid_exec_transition(HybridExecPhase::Phase2, HybridExecEvent::Phase2FieldDone).1,
            HybridExecAction::ContinuePhase2
        );
        self.0.errors.flush_field(idx);
        self.0.queue.take_into(ctx, idx, pending, target)
    }

    #[inline]
    pub(in crate::executor) fn abort(self) {
        self.0.abort(HybridExecPhase::Phase2);
    }

    #[inline]
    pub(in crate::executor) fn finish(self, has_pending: bool) {
        let (event, expected) = if has_pending {
            (
                HybridExecEvent::Phase2HasPending,
                HybridExecAction::AwaitPending,
            )
        } else {
            (
                HybridExecEvent::Phase2AllSync,
                HybridExecAction::FinalizeSync,
            )
        };
        debug_assert_eq!(
            hybrid_exec_transition(HybridExecPhase::Phase2, event).1,
            expected
        );
        debug_assert!(
            self.0.queue.is_empty(),
            "unconsumed HybridCustomQueue entries"
        );
        #[cfg(debug_assertions)]
        debug_assert!(self.0.errors.is_drained(), "undrained Phase1Errors entries");
        self.0.errors.flush_remaining();
    }
}

pub(in crate::executor) struct OwnedCollectedField<'a> {
    pub(in crate::executor) response_name: &'a str,
    pub(in crate::executor) field_name: &'a str,
    nodes: FieldNodes<'a>,
    pub(in crate::executor) field_def: Option<&'a FieldDef>,
    pub(in crate::executor) resolver: Option<&'a Arc<dyn FieldResolver>>,
    named_return_type: Option<&'a TypeDef>,
    pub(in crate::executor) leaf_kind: LeafKind<'a>,
    pub(in crate::executor) non_null: bool,
    pub(in crate::executor) is_aliased: bool,
    pub(in crate::executor) is_introspection: bool,
    pub(in crate::executor) child_selection: Option<Arc<CompiledSelection<'a>>>,
}

impl<'a> OwnedCollectedField<'a> {
    pub(in crate::executor) fn from_ref(cf: &CollectedField<'a>) -> Self {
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

    pub(in crate::executor) fn as_collected(&self) -> CollectedField<'a> {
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
            pre_coerced_args: None,
        }
    }
}

/// Write the joined outcomes of an object's pending fields into their slots.
///
/// [`ObjectResult::Bubbled`] and [`ResultSlot::Discarded`] make out-of-bounds
/// slot writes unrepresentable: once any field of the object bubbled a null,
/// the object stays `Bubbled` and all pending outcomes are ignored after their
/// futures settle (preserving sibling error reporting).
#[deny(clippy::wildcard_enum_match_arm)]
pub(in crate::executor) fn fill_pending_slots(
    mut object: ObjectResult,
    slots: Vec<ResultSlot>,
    results: impl IntoIterator<Item = FieldOutcome>,
) -> Result<Value, NullBubble> {
    if object.is_bubbled() {
        return Err(NullBubble);
    }
    for (slot, res) in slots.into_iter().zip(results) {
        match res {
            FieldOutcome::Value(val) => object.set_slot(slot, val),
            FieldOutcome::Omit => {}
            FieldOutcome::NullBubble => {
                object.bubble();
                return Err(NullBubble);
            }
        }
    }
    object.into_object_result()
}

#[inline(never)]
#[deny(clippy::wildcard_enum_match_arm)]
pub(in crate::executor) fn finalize_pending_futures(
    mut object: ObjectResult,
    pending: PendingFutures<'_>,
) -> StepResult<'_, Result<Value, NullBubble>> {
    match pending {
        PendingFutures::None => StepResult::Ready(object.into_object_result()),
        PendingFutures::One { slot, fut } => StepResult::Pending(Box::pin(async move {
            match fut.await {
                FieldOutcome::Value(val) => {
                    object.set_slot(slot, val);
                    object.into_object_result()
                }
                FieldOutcome::Omit => object.into_object_result(),
                FieldOutcome::NullBubble => Err(NullBubble),
            }
        })),
        PendingFutures::Many { slots, futs } => StepResult::Pending(Box::pin(async move {
            let results = JoinAll::new(futs).await;
            fill_pending_slots(object, slots, results)
        })),
    }
}

#[inline]
#[deny(clippy::wildcard_enum_match_arm)]
pub(in crate::executor) fn settle_finalizing(ctx: &ExecCtx<'_>) -> Result<(), NullBubble> {
    let ev = if ctx.is_cancelled() {
        HybridExecEvent::Cancel
    } else {
        HybridExecEvent::PendingSettled
    };
    let (_next, action) = hybrid_exec_transition(HybridExecPhase::Finalizing, ev);
    match action {
        HybridExecAction::CompleteObject => Ok(()),
        HybridExecAction::FlushAndAbortCancelled => Err(NullBubble),
        HybridExecAction::ContinuePhase1
        | HybridExecAction::EnterPhase2
        | HybridExecAction::ContinuePhase2
        | HybridExecAction::FinalizeSync
        | HybridExecAction::AwaitPending
        | HybridExecAction::Invalid => {
            unreachable!("Finalizing only yields CompleteObject or FlushAndAbortCancelled")
        }
    }
}

#[inline(never)]
#[deny(clippy::wildcard_enum_match_arm)]
pub(in crate::executor) fn finalize_pending_object_results<'a>(
    ctx: &'a ExecCtx<'a>,
    mut object: ObjectResult,
    pending: PendingObjectFields<'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    match pending {
        PendingObjectFields::None => StepResult::Ready(object.into_object_result()),
        PendingObjectFields::OneDetached { slot, pending: pd } => {
            let response_name = field_response_name(&pd.field_nodes);
            let path = pd.parent_path.into_default_cap_with_field(response_name);
            let field_nodes = FieldNodes::from_owned_nodes(pd.field_nodes);
            StepResult::Pending(Box::pin(async move {
                let resolved = pd.fut.await;
                // `finish_resolved_saved_async` observes cancellation itself, after
                // pairing `on_field_start` with `on_field_end`.
                match finish_resolved_saved_async(
                    ctx,
                    pd.parent_type,
                    pd.field_def,
                    response_name,
                    &pd.field_def.name,
                    field_nodes,
                    pd.named_return_type,
                    pd.child_selection.as_deref(),
                    path,
                    &pd.local_context,
                    InstStates::None,
                    resolved,
                )
                .await
                {
                    FieldOutcome::Value(val) => {
                        settle_finalizing(ctx)?;
                        object.set_slot(slot, val);
                        object.into_object_result()
                    }
                    FieldOutcome::Omit => {
                        settle_finalizing(ctx)?;
                        object.into_object_result()
                    }
                    FieldOutcome::NullBubble => Err(NullBubble),
                }
            }))
        }
        PendingObjectFields::OneFuture { slot, fut } => StepResult::Pending(Box::pin(async move {
            match fut.await {
                FieldOutcome::Value(val) => {
                    settle_finalizing(ctx)?;
                    object.set_slot(slot, val);
                    object.into_object_result()
                }
                FieldOutcome::Omit => {
                    settle_finalizing(ctx)?;
                    object.into_object_result()
                }
                FieldOutcome::NullBubble => Err(NullBubble),
            }
        })),
        PendingObjectFields::Many { slots, futs } => StepResult::Pending(Box::pin(async move {
            let results = JoinAll::new(futs).await;
            settle_finalizing(ctx)?;
            fill_pending_slots(object, slots, results)
        })),
    }
}

#[cfg(test)]
mod staging_state_tests {
    use std::mem::size_of;

    use super::super::borrowed_checks_cancellation;
    use super::super::hybrid::{
        PendingListDetached, hybrid_borrowed_checks_cancellation, phase2_checks_cancellation,
    };
    use super::{
        BubbleState, FieldStep, HybridCompactSlot, HybridCustomQueue, HybridStep, ObjectBuilder,
        ObjectResult, PendingDetachedField, PendingFutures, PendingObjectFields, Phase1Errors,
        ResultSlot, fill_pending_slots,
    };
    use crate::error::{ErrorSink, GraphQLError};
    use crate::executor::path::{FieldOutcome, NullBubble};
    use crate::map::OrderedMap;
    use crate::value::Value;

    /// Performance gate: keep hot staging enum sizes strictly bounded (zero
    /// bloat on `ObjectResult`, `ObjectBuilder`, `Phase1Errors`, `PendingFutures`,
    /// `HybridCompactSlot`, and detached staging containers).
    #[test]
    fn hot_staging_type_sizes_stay_bounded() {
        assert_eq!(size_of::<BubbleState>(), 1);
        assert!(
            size_of::<ObjectResult>() <= 48,
            "ObjectResult ({}) must stay <= 48B (BuildingKeyed Arc<[String]> + Vec<Value> + tag)",
            size_of::<ObjectResult>()
        );
        assert!(
            size_of::<ObjectBuilder>() <= 48,
            "ObjectBuilder ({}) must stay <= 48B (Keyed Arc<[String]> + Vec<Value> + tag)",
            size_of::<ObjectBuilder>()
        );
        assert_eq!(size_of::<ResultSlot>(), 16);
        assert_eq!(size_of::<Phase1Errors<'_>>(), 8);
        assert_eq!(size_of::<PendingFutures<'_>>(), 48);
        assert!(
            size_of::<HybridCompactSlot<'_>>() <= 32,
            "HybridCompactSlot must stay <= 32B (got {})",
            size_of::<HybridCompactSlot<'_>>()
        );
        let pd_size = size_of::<PendingDetachedField<'_>>();
        assert!(
            pd_size <= 112,
            "PendingDetachedField ({pd_size}) must stay <= 112B (compact OwnedFieldNodes + SavedPath<2>, no inst_states/response_name)"
        );
        assert!(
            size_of::<FieldStep<'_>>() <= pd_size + 8,
            "FieldStep ({}) must not exceed PendingDetachedField ({pd_size}) + 8B tag",
            size_of::<FieldStep<'_>>()
        );
        assert!(
            size_of::<PendingObjectFields<'_>>() <= pd_size + 24,
            "PendingObjectFields ({}) must stay compact relative to PendingDetachedField ({pd_size})",
            size_of::<PendingObjectFields<'_>>()
        );
        assert!(
            size_of::<HybridCustomQueue<'_>>() <= pd_size + 24,
            "HybridCustomQueue ({}) must stay <= PendingDetachedField ({pd_size}) + 24B (3 inline compact slots)",
            size_of::<HybridCustomQueue<'_>>()
        );
        assert!(
            size_of::<HybridStep<'_>>() <= pd_size + size_of::<ObjectResult>() + 24,
            "HybridStep ({}) grew unexpectedly",
            size_of::<HybridStep<'_>>()
        );
        assert!(
            size_of::<PendingListDetached<'_>>() <= pd_size + size_of::<ObjectResult>() + 16,
            "PendingListDetached ({}) grew unexpectedly",
            size_of::<PendingListDetached<'_>>()
        );
    }

    /// Hostile sequences on `ObjectResult`, `ObjectBuilder`, and `fill_pending_slots`:
    /// `Discarded` slots never index out of bounds, `Bubbled` is monotonic, and
    /// a `NullBubble` outcome during `fill_pending_slots` discards the object.
    #[test]
    fn object_result_and_fill_pending_slots_reject_hostile_combinations() {
        let mut entries = ObjectBuilder::with_capacity(2);
        let s0 = entries.reserve_slot("a");
        assert_eq!(s0, ResultSlot::Active(0));
        entries.bubble();
        // Repeated bubble & post-bubble operations are no-ops returning Discarded.
        entries.bubble();
        entries.push_value("b", Value::Int(1));
        assert_eq!(entries.reserve_slot("c"), ResultSlot::Discarded);
        let bubbled_obj = entries.into_object_result();
        assert!(bubbled_obj.is_bubbled());
        assert!(matches!(
            fill_pending_slots(
                bubbled_obj,
                vec![s0, ResultSlot::Discarded],
                [
                    FieldOutcome::Value(Value::Int(42)),
                    FieldOutcome::Value(Value::Int(99)),
                ],
            ),
            Err(NullBubble)
        ));

        // Keyed ObjectBuilder: active slots fill cleanly, Discarded slots are ignored,
        // and bubbling transitions monotonically to Bubbled.
        let keys: std::sync::Arc<[String]> =
            std::sync::Arc::from(["k0".to_owned(), "k1".to_owned()]);
        let mut keyed = ObjectBuilder::Keyed {
            keys: std::sync::Arc::clone(&keys),
            values: Vec::with_capacity(2),
        };
        let ks0 = keyed.reserve_slot("k0");
        assert_eq!(ks0, ResultSlot::Active(0));
        keyed.push_value("k1", Value::Int(2));
        let built_keyed = fill_pending_slots(
            keyed.into_object_result(),
            vec![ks0, ResultSlot::Discarded],
            [
                FieldOutcome::Value(Value::Int(1)),
                FieldOutcome::Value(Value::Int(99)),
            ],
        );
        let Ok(val) = built_keyed else {
            panic!("expected Ok(Object) for keyed builder when no field bubbled");
        };
        assert_eq!(val.to_json_string(), r#"{"k0":1,"k1":2}"#);

        let mut keyed_bubbled = ObjectBuilder::Keyed {
            keys,
            values: Vec::with_capacity(2),
        };
        let _ = keyed_bubbled.reserve_slot("k0");
        keyed_bubbled.bubble();
        assert_eq!(keyed_bubbled.reserve_slot("k1"), ResultSlot::Discarded);
        assert!(keyed_bubbled.into_object_result().is_bubbled());

        // Hostile: Building object with a Discarded slot ignores the write cleanly.
        let mut obj = ObjectResult::with_capacity(1);
        let active = obj.reserve_slot("ok");
        let built = fill_pending_slots(
            obj,
            vec![active, ResultSlot::Discarded],
            [
                FieldOutcome::Value(Value::from("kept")),
                FieldOutcome::Value(Value::from("ignored")),
            ],
        );
        let Ok(val) = built else {
            panic!("expected Ok(Object) when no field bubbled");
        };
        assert_eq!(val.to_json_string(), r#"{"ok":"kept"}"#);

        // Pending NullBubble bubbles an otherwise active object.
        let mut obj2 = ObjectResult::with_capacity(2);
        let a0 = obj2.reserve_slot("x");
        let a1 = obj2.reserve_slot("y");
        assert!(matches!(
            fill_pending_slots(
                obj2,
                vec![a0, a1],
                [FieldOutcome::Value(Value::Int(1)), FieldOutcome::NullBubble],
            ),
            Err(NullBubble)
        ));
    }

    /// Hostile sequences on `Phase1Errors`: dropping before full drain (early
    /// return, cancellation, or panic unwind) flushes all undrained errors back
    /// into `ErrorSink` in exact order.
    #[test]
    fn phase1_errors_drop_flushes_undrained_errors_in_order() {
        let sink = ErrorSink::new(None);
        {
            let mut p1 = Phase1Errors::new();
            let m0 = sink.count_fast();
            sink.push(GraphQLError::new("err-field-1"));
            p1.record_cold(&sink, 1, m0);

            let m1 = sink.count_fast();
            sink.push(GraphQLError::new("err-field-3a"));
            sink.push(GraphQLError::new("err-field-3b"));
            p1.record_cold(&sink, 3, m1);

            assert!(sink.is_empty(), "errors must be buffered out of sink");
            // Flushing an unmatched field index is a no-op.
            p1.flush_field(0);
            assert!(sink.is_empty());

            // Flush field 1, then drop early (simulating Phase 2 cancel/unwind)
            // before field 3 is reached.
            p1.flush_field(1);
            assert_eq!(sink.len(), 1);
        }
        let msgs: Vec<String> = sink.into_errors().into_iter().map(|e| e.message).collect();
        assert_eq!(msgs, vec!["err-field-1", "err-field-3a", "err-field-3b"]);
    }

    /// Hostile sequences on the production drain `HybridCustomQueue::take_into`:
    /// out-of-order, duplicate, and empty takes return `None`, leave the queue
    /// untouched, and reserve no slot; inline (2–3), heap-spilled (4+), and
    /// detached-carrying queues preserve strict FIFO order.
    #[test]
    #[expect(clippy::too_many_lines)]
    fn hybrid_custom_queue_handles_hostile_takes_without_panicking() {
        use std::collections::HashMap;

        use artemis_parser::{self as ast, parse};

        use super::super::*;

        use crate::SchemaBuilder;
        use crate::executor::path::{EMPTY_REQUEST_STATES, ExecCtx};
        use crate::headers::ResponseHeaderSink;
        use crate::instrumentation::ExecutionId;
        use crate::local_context::{LocalContext, ResolvedValue};
        use crate::resolver::{OwnedFieldNodes, RequestData, SavedPath};

        fn take<'a>(
            q: &mut HybridCustomQueue<'a>,
            ctx: &'a ExecCtx<'a>,
            idx: usize,
            pending: &mut PendingObjectFields<'a>,
            entries: &mut ObjectBuilder,
        ) -> Option<TakenCustom> {
            q.take_into(ctx, idx, pending, SlotTarget::Builder(entries, "f"))
        }
        fn ready<'a>(v: i64) -> HybridCompactSlot<'a> {
            HybridCompactSlot::Ready(FieldOutcome::Value(Value::Int(v)))
        }
        fn is_ready(taken: Option<&TakenCustom>, want: i64) -> bool {
            matches!(
                taken,
                Some(TakenCustom::Ready(FieldOutcome::Value(Value::Int(v)))) if *v == want
            )
        }

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { s: String }")
            .build()
            .expect("valid schema");
        let doc = parse("{ s }").into_result().expect("valid doc");
        let ast::Definition::Operation(operation) = &doc.definitions[0] else {
            panic!("expected operation");
        };
        let ast::Selection::Field(node) = &operation.selection_set.selections[0] else {
            panic!("expected field");
        };
        let parent_type = schema.query_type();
        let field_def = schema
            .get_object_field_def(parent_type, "s")
            .expect("field s");
        let fragments = HashMap::new();
        let variables = OrderedMap::new();
        let extensions = OrderedMap::new();
        let data = RequestData::default();
        let ctx = ExecCtx {
            schema: &schema,
            source: None,
            operation,
            fragments: &fragments,
            variables: &variables,
            data: &data,
            root_field_local: None,
            extensions: &extensions,
            request_resolvers: None,
            instrumentations: &[],
            request_states: &EMPTY_REQUEST_STATES,
            field_mask: 0,
            field_cb_mask: 0,
            has_field_callbacks: false,
            has_field_wrappers: false,
            execution_id: ExecutionId::NONE,
            errors: ErrorSink::new(None),
            response_headers: ResponseHeaderSink::new(),
            cancellation: None,
        };
        let detached = || PendingDetachedField {
            fut: Box::pin(async { Ok(ResolvedValue::from(Value::from("d"))) }),
            parent_type,
            field_def,
            field_nodes: OwnedFieldNodes::One(node),
            named_return_type: None,
            child_selection: None,
            parent_path: SavedPath::from_borrowed_slice(&[]),
            local_context: LocalContext::default(),
        };

        let mut entries = ObjectBuilder::with_capacity(8);
        let mut pending = PendingObjectFields::None;
        let mut q: HybridCustomQueue<'_> = HybridCustomQueue::Empty;
        assert!(take(&mut q, &ctx, 0, &mut pending, &mut entries).is_none());

        // OneCompact: a wrong index leaves the queue intact; the matching index
        // consumes it exactly once.
        q.push_compact(2, ready(7), &[]);
        assert!(take(&mut q, &ctx, 0, &mut pending, &mut entries).is_none());
        assert_eq!(q.phase(), HybridQueuePhase::OneCompact);
        let taken = take(&mut q, &ctx, 2, &mut pending, &mut entries);
        assert!(is_ready(taken.as_ref(), 7));
        assert!(q.is_empty());
        assert!(take(&mut q, &ctx, 2, &mut pending, &mut entries).is_none());

        // Inline (2, 3) -> heap spill (4, 5): only the fourth push spills, and
        // out-of-order or repeated takes never advance the cursor.
        let fields = [1usize, 3, 4, 7, 9];
        for (i, field_idx) in fields.into_iter().enumerate() {
            q.push_compact(field_idx, ready(i64::try_from(i).expect("small")), &[]);
            assert_eq!(
                matches!(
                    &q,
                    HybridCustomQueue::ManyFutures {
                        entries: CompactEntries::Heap(_),
                        ..
                    }
                ),
                i >= 3
            );
        }
        assert_eq!(q.phase(), HybridQueuePhase::ManyFutures);
        assert!(take(&mut q, &ctx, 0, &mut pending, &mut entries).is_none());
        assert!(take(&mut q, &ctx, 9, &mut pending, &mut entries).is_none());
        for (i, field_idx) in fields.into_iter().enumerate() {
            let taken = take(&mut q, &ctx, field_idx, &mut pending, &mut entries);
            assert!(is_ready(taken.as_ref(), i64::try_from(i).expect("small")));
            assert!(take(&mut q, &ctx, field_idx, &mut pending, &mut entries).is_none());
        }
        assert!(q.is_empty());

        // OneDetached: a rejected take must not queue the future or reserve a slot.
        q.push_detached(&ctx, 1, detached());
        assert!(take(&mut q, &ctx, 0, &mut pending, &mut entries).is_none());
        assert_eq!(q.phase(), HybridQueuePhase::OneDetached);
        assert_eq!(pending.phase(), PendingFieldsPhase::None);
        assert!(matches!(
            take(&mut q, &ctx, 1, &mut pending, &mut entries),
            Some(TakenCustom::QueuedPending)
        ));
        assert!(q.is_empty());
        assert!(matches!(
            &pending,
            PendingObjectFields::OneDetached {
                slot: ResultSlot::Active(0),
                ..
            }
        ));
        assert!(take(&mut q, &ctx, 1, &mut pending, &mut entries).is_none());
        assert_eq!(pending.phase(), PendingFieldsPhase::OneDetached);

        // ManyWithDetached with the detached field between compact ones, plus a
        // second detached field that is boxed into the compact entries.
        q.push_compact(0, ready(0), &[]);
        q.push_compact(2, ready(2), &[]);
        q.push_detached(&ctx, 3, detached());
        q.push_detached(&ctx, 5, detached());
        q.push_compact(6, ready(6), &[]);
        assert_eq!(q.phase(), HybridQueuePhase::ManyWithDetached);
        assert!(take(&mut q, &ctx, 2, &mut pending, &mut entries).is_none());
        let taken = take(&mut q, &ctx, 0, &mut pending, &mut entries);
        assert!(is_ready(taken.as_ref(), 0));
        assert!(take(&mut q, &ctx, 0, &mut pending, &mut entries).is_none());
        let taken = take(&mut q, &ctx, 2, &mut pending, &mut entries);
        assert!(is_ready(taken.as_ref(), 2));
        assert_eq!(q.phase(), HybridQueuePhase::ManyWithDetached);
        for field_idx in [3usize, 5] {
            assert!(matches!(
                take(&mut q, &ctx, field_idx, &mut pending, &mut entries),
                Some(TakenCustom::QueuedPending)
            ));
            assert_eq!(q.phase(), HybridQueuePhase::ManyFutures);
            assert!(take(&mut q, &ctx, field_idx, &mut pending, &mut entries).is_none());
        }
        let taken = take(&mut q, &ctx, 6, &mut pending, &mut entries);
        assert!(is_ready(taken.as_ref(), 6));
        assert!(q.is_empty());

        // Three accepted detached takes reserved exactly three slots, in order.
        let PendingObjectFields::Many { slots, futs } = &pending else {
            panic!("expected three queued futures");
        };
        assert_eq!(futs.len(), 3);
        assert_eq!(
            slots.as_slice(),
            [
                ResultSlot::Active(0),
                ResultSlot::Active(1),
                ResultSlot::Active(2)
            ]
        );
    }

    /// Covers uniquely-owned and shared `SharedSlice` hybrid Phase 2 paths
    /// (`try_unique_shared_mut` and `execute_compiled_fields_hybrid_shared_phase2`)
    /// for document-order error flushing and cooperative cancellation.
    #[tokio::test]
    #[expect(clippy::too_many_lines)]
    async fn shared_slice_hybrid_phase2_preserves_error_order_and_cancellation() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        use crate::error::FieldError;
        use crate::types::ScalarCoercer;
        use crate::{ExecutionRequest, SchemaBuilder, execute, is_timeout_response};

        struct CountScalar(Arc<AtomicUsize>);
        impl ScalarCoercer for CountScalar {
            fn serialize(&self, v: &Value) -> Result<Value, FieldError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(v.clone())
            }
            fn parse_value(&self, v: &Value) -> Result<Value, FieldError> {
                Ok(v.clone())
            }
        }

        let shared_backing: Arc<[(String, Value)]> = Arc::from([
            ("id".to_owned(), Value::from("s1")),
            ("label".to_owned(), Value::Null),
            ("tag".to_owned(), Value::from("t")),
        ]);
        let shared_ref = Arc::clone(&shared_backing);
        let scalar_calls = Arc::new(AtomicUsize::new(0));
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                scalar Tracked
                type Query {
                    uniqueSlice: Item
                    sharedSlice: Item
                    cloningSlice: Item
                }
                type Item {
                    id: String!
                    label: String!
                    tag: Tracked!
                    syncErr: String
                    cancelTrigger: String!
                    cloneParent: String!
                }
                ",
            )
            .scalar_coercer("Tracked", CountScalar(Arc::clone(&scalar_calls)))
            .sync_resolver("Query", "uniqueSlice", |_| {
                let unique: Arc<[(String, Value)]> = Arc::from([
                    ("id".to_owned(), Value::from("u1")),
                    ("label".to_owned(), Value::Null),
                    ("tag".to_owned(), Value::from("t")),
                ]);
                Ok(Value::Object(OrderedMap::from_shared_slice(unique, 0, 3)))
            })
            .sync_resolver("Query", "sharedSlice", move |_| {
                Ok(Value::Object(OrderedMap::from_shared_slice(
                    Arc::clone(&shared_ref),
                    0,
                    3,
                )))
            })
            .sync_resolver("Query", "cloningSlice", |_| {
                let unique: Arc<[(String, Value)]> = Arc::from([
                    ("id".to_owned(), Value::from("c1")),
                    ("label".to_owned(), Value::Null),
                    ("tag".to_owned(), Value::from("t")),
                ]);
                Ok(Value::Object(OrderedMap::from_shared_slice(unique, 0, 3)))
            })
            .sync_resolver("Item", "syncErr", |_| Err(FieldError::new("p1-err")))
            .sync_resolver("Item", "cancelTrigger", |ctx| {
                if let Some(deadline) = ctx.deadline() {
                    while let Some(rem) = deadline.checked_duration_since(std::time::Instant::now())
                    {
                        std::thread::sleep(rem.saturating_add(Duration::from_millis(1)));
                    }
                }
                assert!(ctx.is_cancelled());
                Err(FieldError::new("p1-cancel"))
            })
            .async_resolver("Item", "cloneParent", |ctx| {
                // Cloning `parent` in Phase 1 bumps `SharedSlice` strong_count
                // above 1, routing Phase 2 into `hybrid_shared_phase2`.
                let cloned = ctx.parent.clone();
                async move {
                    tokio::task::yield_now().await;
                    let id = cloned
                        .as_object()
                        .and_then(|o| o.get("id"))
                        .cloned()
                        .unwrap_or(Value::Null);
                    Ok(id)
                }
            })
            .build()
            .expect("valid schema");

        // 1. Document-order Phase 1 + Phase 2 errors on uniqueSlice, sharedSlice,
        //    and cloningSlice (hybrid_shared_phase2).
        for (root, extra) in [
            ("uniqueSlice", ""),
            ("sharedSlice", ""),
            ("cloningSlice", " cloneParent"),
        ] {
            let q = format!("{{ {root} {{ id label syncErr{extra} }} }}");
            let resp = execute(&schema, ExecutionRequest::new(q)).await;
            assert_eq!(resp.data, Some(Value::object([(root, Value::Null)])));
            let paths: Vec<String> = resp
                .errors
                .iter()
                .map(|e| {
                    e.path
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(".")
                })
                .collect();
            assert_eq!(
                paths,
                vec![format!("{root}.label"), format!("{root}.syncErr")],
                "root={root}: {:?}",
                resp.errors
            );
        }

        // 2. Cooperative cancellation before Phase 2 on uniqueSlice + cloningSlice.
        for (root, query) in [
            ("uniqueSlice", "{ uniqueSlice { tag cancelTrigger } }"),
            (
                "cloningSlice",
                "{ cloningSlice { tag cloneParent cancelTrigger } }",
            ),
        ] {
            scalar_calls.store(0, Ordering::SeqCst);
            let resp = execute(
                &schema,
                ExecutionRequest::new(query).timeout(Some(Duration::from_millis(100))),
            )
            .await;
            assert!(is_timeout_response(&resp), "root={root}: {resp:?}");
            assert_eq!(
                scalar_calls.load(Ordering::SeqCst),
                0,
                "root={root}: Phase 2 must abort before running Tracked scalar coercer"
            );
        }
    }

    /// Pins `borrowed_checks_cancellation`, `hybrid_borrowed_checks_cancellation`,
    /// and `phase2_checks_cancellation` across index 0, field hooks, resolvers,
    /// introspection (`__typename` vs `__schema`/`__type`/introspection objects),
    /// unknown fields, argumented fields, and every `LeafKind` variant.
    #[test]
    #[expect(clippy::too_many_lines)]
    fn cancellation_gating_predicates_cover_every_field_kind() {
        use std::sync::Arc;

        use artemis_parser::{self as ast, parse};

        use crate::executor::compile::{CollectedField, LeafKind};
        use crate::executor::path::FieldNodes;
        use crate::resolver::{FieldResolver, ResolveContext, ResolveFuture};
        use crate::{Schema, SchemaBuilder, Value};

        struct DummyResolver;
        impl FieldResolver for DummyResolver {
            fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                ResolveFuture::ready(Ok(Value::Null))
            }
        }

        let schema: Schema = SchemaBuilder::new()
            .add_sdl(
                r"
                scalar Custom
                enum Color { RED }
                type Query {
                    s: String
                    id: ID
                    i: Int
                    f: Float
                    b: Boolean
                    e: Color
                    c: Custom
                    obj: Query
                    withArg(x: Int): String
                }
                ",
            )
            .build()
            .expect("valid schema");
        let doc = parse("{ s }").into_result().expect("valid doc");
        let ast::Definition::Operation(op) = &doc.definitions[0] else {
            panic!("expected op");
        };
        let ast::Selection::Field(dummy_node) = &op.selection_set.selections[0] else {
            panic!("expected field");
        };
        let q = schema.query_type();
        let resolver: Arc<dyn FieldResolver> = Arc::new(DummyResolver);

        let make_cf = |field_name: &'static str,
                       has_resolver: bool,
                       is_introspection: bool,
                       leaf_kind,
                       with_def: bool| CollectedField {
            response_name: field_name,
            field_name,
            nodes: FieldNodes::One(dummy_node),
            field_def: with_def
                .then(|| schema.get_object_field_def(q, field_name))
                .flatten(),
            resolver: has_resolver.then_some(&resolver),
            named_return_type: None,
            leaf_kind,
            non_null: false,
            is_aliased: false,
            is_introspection,
            child_selection: None,
            pre_coerced_args: None,
        };

        let Some(crate::types::TypeDef::Scalar(custom_scalar)) = schema.type_def("Custom") else {
            panic!("missing Custom scalar");
        };
        let Some(crate::types::TypeDef::Enum(color_enum)) = schema.type_def("Color") else {
            panic!("missing Color enum");
        };

        // Built-in argument-free leaves: check at idx 0 or when hooks active; skip at idx > 0.
        for (name, kind) in [
            ("s", LeafKind::String),
            ("id", LeafKind::Id),
            ("i", LeafKind::Int),
            ("f", LeafKind::Float),
            ("b", LeafKind::Boolean),
            ("e", LeafKind::Enum(color_enum)),
        ] {
            let cf = make_cf(name, false, false, kind, true);
            assert!(borrowed_checks_cancellation(0, false, &cf));
            assert!(!borrowed_checks_cancellation(1, false, &cf));
            assert!(borrowed_checks_cancellation(1, true, &cf));
            assert!(hybrid_borrowed_checks_cancellation(0, &cf));
            assert!(!hybrid_borrowed_checks_cancellation(1, &cf));
            assert!(phase2_checks_cancellation(0, &cf));
            assert!(!phase2_checks_cancellation(1, &cf));
        }

        // Custom scalar & non-leaf: always check even at idx > 0.
        for (name, kind) in [
            ("c", LeafKind::CustomScalar(custom_scalar)),
            ("obj", LeafKind::NotLeaf),
        ] {
            let cf = make_cf(name, false, false, kind, true);
            assert!(borrowed_checks_cancellation(1, false, &cf));
            assert!(hybrid_borrowed_checks_cancellation(1, &cf));
            assert!(phase2_checks_cancellation(1, &cf));
        }

        // Custom resolver: checked in single-pass borrowed/hybrid_borrowed, skipped in Phase 2 (already staged).
        let custom_cf = make_cf("s", true, false, LeafKind::String, true);
        assert!(borrowed_checks_cancellation(1, false, &custom_cf));
        assert!(hybrid_borrowed_checks_cancellation(1, &custom_cf));
        assert!(phase2_checks_cancellation(0, &custom_cf));
        assert!(!phase2_checks_cancellation(1, &custom_cf));

        // Argumented default leaf: must check in borrowed (argument coercion can invoke custom scalars).
        let arg_cf = make_cf("withArg", false, false, LeafKind::String, true);
        assert!(borrowed_checks_cancellation(1, false, &arg_cf));

        // `__typename` skips when uninstrumented; other introspection checks.
        let typename_cf = make_cf("__typename", false, true, LeafKind::String, false);
        assert!(borrowed_checks_cancellation(0, false, &typename_cf));
        assert!(!borrowed_checks_cancellation(1, false, &typename_cf));
        assert!(borrowed_checks_cancellation(1, true, &typename_cf));
        assert!(!hybrid_borrowed_checks_cancellation(1, &typename_cf));
        assert!(!phase2_checks_cancellation(1, &typename_cf));

        let schema_intro_cf = make_cf("__schema", false, true, LeafKind::NotLeaf, false);
        assert!(borrowed_checks_cancellation(1, false, &schema_intro_cf));
        let intro_leaf_cf = make_cf("name", false, true, LeafKind::String, false);
        assert!(borrowed_checks_cancellation(1, false, &intro_leaf_cf));

        // Unknown omitted field (`field_def: None`): skips when uninstrumented at idx > 0.
        let unknown_cf = make_cf("s", false, false, LeafKind::NotLeaf, false);
        assert!(borrowed_checks_cancellation(0, false, &unknown_cf));
        assert!(!borrowed_checks_cancellation(1, false, &unknown_cf));
        assert!(borrowed_checks_cancellation(1, true, &unknown_cf));
    }
}
