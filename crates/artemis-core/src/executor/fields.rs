//! Core selection-set and field execution across borrowed, owned, shared,
//! typed, and hybrid fast paths.

use std::sync::{Arc, OnceLock};

use artemis_parser as ast;

use super::compile::{
    CollectedField, CompiledSelection, LazySharedKeys, LeafKind, OwnedParentMode,
    build_collected_field, classify_owned_parent_mode, collect_compiled_fields,
    does_fragment_type_apply, is_all_leaves, with_sub_selection_sets,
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
use super::wrapped::{
    ObjectResult, ResultSlot, WrappedFieldCall, execute_compiled_fields_wrapped,
    execute_field_wrapped,
};
use super::{EMPTY_ARGS, NULL_VALUE};
use crate::coerce::{coerce_argument_values, serialize_leaf_value_owned};
use crate::dispatch::JoinAll;
use crate::error::{ErrorSink, GraphQLError};
use crate::instrumentation::FieldInstrumentationContext;
use crate::introspection::{
    IntroObjKind, IntroSchemaObjs, IntrospectionTarget, resolve_introspection_field,
};
use crate::local_context::{LocalContext, ResolvedValue};
use crate::map::{OrderedMap, fast_str_eq};
use crate::resolver::{
    BoxFuture, FieldResolver, OwnedFieldNodes, OwnedResolveContext, ResolveContext, ResolveFuture,
    ResolveStep, SavedPath,
};
use crate::types::{EnumType, FieldDef, ObjectType, TypeDef, is_introspection_type};
use crate::value::{ObjectField, TypedObject, Value};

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
pub(super) enum ObjectBuilder {
    Keyed {
        keys: Arc<[String]>,
        values: Vec<Value>,
    },
    Pairs(Vec<(String, Value)>),
    Bubbled,
}

impl ObjectBuilder {
    #[inline]
    pub(super) fn new(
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
    fn with_capacity(cap: usize) -> Self {
        Self::Pairs(Vec::with_capacity(cap))
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    fn from_bubble_state(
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
    const fn is_building(&self) -> bool {
        !matches!(self, Self::Bubbled)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    pub(super) fn push_value(&mut self, name: &str, val: Value) {
        match self {
            Self::Keyed { values, .. } => values.push(val),
            Self::Pairs(entries) => entries.push((name.to_owned(), val)),
            Self::Bubbled => {}
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    fn reserve_slot(&mut self, name: &str) -> ResultSlot {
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
    fn bubble(&mut self) {
        *self = Self::Bubbled;
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    fn into_object_result(self) -> ObjectResult {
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
    pub(super) fn into_result(self) -> Result<Value, NullBubble> {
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
enum FieldArgs<'a> {
    Borrowed(&'a OrderedMap<String, Value>),
    Owned(OrderedMap<String, Value>),
}

impl FieldArgs<'_> {
    #[inline]
    fn as_ref(&self) -> &OrderedMap<String, Value> {
        match self {
            Self::Borrowed(m) => m,
            Self::Owned(m) => m,
        }
    }

    #[inline]
    fn into_owned(self) -> OrderedMap<String, Value> {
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
fn resolve_field_args<'a, 'c>(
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
pub(super) enum FieldStep<'a> {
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
fn field_response_name<'a>(nodes: &OwnedFieldNodes<'a>) -> &'a str {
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
pub(super) struct PendingDetachedField<'a> {
    pub(super) fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
    pub(super) parent_type: &'a ObjectType,
    pub(super) field_def: &'a FieldDef,
    pub(super) field_nodes: OwnedFieldNodes<'a>,
    pub(super) named_return_type: Option<&'a TypeDef>,
    pub(super) child_selection: Option<Arc<CompiledSelection<'a>>>,
    pub(super) parent_path: SavedPath<'a, 2>,
    pub(super) local_context: LocalContext,
}

impl<'a> PendingDetachedField<'a> {
    #[cold]
    #[inline(never)]
    pub(super) fn into_boxed(self, ctx: &'a ExecCtx<'a>) -> BoxFuture<'a, FieldOutcome> {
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
#[expect(clippy::too_many_arguments)]
fn box_detached_with_inst<'a>(
    ctx: &'a ExecCtx<'a>,
    fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    path: &ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    inst_states: InstStates,
) -> BoxFuture<'a, FieldOutcome> {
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
pub(super) enum BubbleState {
    Building,
    Bubbled,
}

impl BubbleState {
    #[inline]
    pub(super) const fn is_bubbled(self) -> bool {
        matches!(self, Self::Bubbled)
    }

    #[inline]
    pub(super) fn bubble(&mut self) {
        *self = Self::Bubbled;
    }

    #[inline]
    pub(super) const fn slot(self, idx: usize) -> ResultSlot {
        match self {
            Self::Building => ResultSlot::Active(idx),
            Self::Bubbled => ResultSlot::Discarded,
        }
    }

    #[inline]
    pub(super) fn into_object_result(self, map: OrderedMap<String, Value>) -> ObjectResult {
        match self {
            Self::Building => ObjectResult::Building(map),
            Self::Bubbled => ObjectResult::Bubbled,
        }
    }
}

/// Compact 48-byte pending-field tracker for `AllDefault` selection sets
/// (never has detached custom resolvers).
pub(super) enum PendingFutures<'a> {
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
    const fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    fn push(&mut self, slot: ResultSlot, fut: BoxFuture<'a, FieldOutcome>) {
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
pub(super) enum PendingObjectFields<'a> {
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
    const fn is_none(&self) -> bool {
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
    pub(super) fn push_detached(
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
    pub(super) fn push_future(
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
    pub(super) fn into_hybrid_step(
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
    fn into_hybrid_step_pending(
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
pub(super) enum HybridCompactSlot<'a> {
    Ready(FieldOutcome),
    PendingFuture(BoxFuture<'a, FieldOutcome>),
}

/// Inline-first buffer for multi-custom-field compact Phase-1 outcomes: stores
/// up to 3 entries inline inside the footprint already paid by
/// [`HybridCustomQueue::OneDetached`] (zero heap allocations for 2–3 custom
/// fields, spilling to an exact-capacity `Vec` for 4+).
pub(super) enum CompactEntries<'a> {
    Inline {
        len: u8,
        slots: [(usize, HybridCompactSlot<'a>); 3],
    },
    Heap(Vec<(usize, HybridCompactSlot<'a>)>),
}

impl<'a> CompactEntries<'a> {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Heap(v) => v.len(),
        }
    }

    #[inline]
    fn get_idx(&self, cursor: usize) -> Option<usize> {
        match self {
            Self::Inline { len, slots } => (cursor < usize::from(*len)).then(|| slots[cursor].0),
            Self::Heap(v) => v.get(cursor).map(|(i, _)| *i),
        }
    }

    #[inline]
    fn push(&mut self, idx: usize, slot: HybridCompactSlot<'a>, rest: &[CollectedField<'a>]) {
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
    fn spill_to_heap(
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
    fn take_at(&mut self, cursor: usize) -> HybridCompactSlot<'a> {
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
    fn into_vec(self) -> Vec<(usize, HybridCompactSlot<'a>)> {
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
enum SlotTarget<'a> {
    Builder(&'a mut ObjectBuilder, &'a str),
    InPlace(BubbleState, usize),
}

impl SlotTarget<'_> {
    #[inline]
    fn reserve(self) -> ResultSlot {
        match self {
            Self::Builder(entries, name) => entries.reserve_slot(name),
            Self::InPlace(bubble, idx) => bubble.slot(idx),
        }
    }
}

/// Compact 32-byte outcome of consuming one staged Phase-1 custom field in
/// Phase 2: synchronous outcomes return inline; pending futures and detached
/// continuations are routed directly into [`PendingObjectFields`].
enum TakenCustom {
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
pub(super) enum HybridCustomQueue<'a> {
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
    pub(super) const fn is_empty(&self) -> bool {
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
    pub(super) fn push_compact(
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
    fn promote_one_compact_to_many(&mut self, idx: usize, slot: HybridCompactSlot<'a>) {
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
    fn promote_one_detached_with_compact(&mut self, idx: usize, slot: HybridCompactSlot<'a>) {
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
    pub(super) fn push_detached(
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
    fn push_detached_non_empty(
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
    fn take_into(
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
    fn take_detached_into(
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
    fn next_take_event(&self, target_idx: usize) -> Option<HybridQueueEvent> {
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

pub(super) struct Phase1ErrorsInner<'a> {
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
pub(super) struct Phase1Errors<'a>(Option<Box<Phase1ErrorsInner<'a>>>);

impl<'a> Phase1Errors<'a> {
    #[inline]
    pub(super) const fn new() -> Self {
        Self(None)
    }

    #[inline]
    pub(super) fn record_if_any(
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
    pub(super) fn record_cold(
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
    pub(super) fn flush_field(&mut self, field_idx: usize) {
        if self.0.is_some() {
            self.flush_field_cold(field_idx);
        }
    }

    #[cold]
    #[inline(never)]
    pub(super) fn flush_field_cold(&mut self, field_idx: usize) {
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
    pub(super) fn flush_remaining(&mut self) {
        if self.0.is_some() {
            self.flush_remaining_cold();
        }
    }

    #[cold]
    #[inline(never)]
    fn flush_remaining_cold(&mut self) {
        let Some(mut inner) = self.0.take() else {
            return;
        };
        for (_, errs) in inner.entries.drain(inner.cursor..) {
            inner.errors.extend(errs);
        }
    }

    #[cfg(debug_assertions)]
    pub(super) fn is_drained(&self) -> bool {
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
pub(super) struct HybridStaged<'a> {
    queue: HybridCustomQueue<'a>,
    bubble: BubbleState,
    errors: Phase1Errors<'a>,
}

impl<'a> HybridStaged<'a> {
    #[inline]
    const fn new() -> Self {
        Self {
            queue: HybridCustomQueue::Empty,
            bubble: BubbleState::Building,
            errors: Phase1Errors::new(),
        }
    }

    #[inline]
    const fn begin_phase1(&mut self) -> HybridPhase1<'_, 'a> {
        HybridPhase1(self)
    }

    /// Cooperative cancellation from `phase`: drop the staged outcomes and flush
    /// every buffered Phase-1 error.
    #[cold]
    #[inline(never)]
    fn abort(&mut self, phase: HybridExecPhase) {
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
pub(super) struct HybridPhase1<'s, 'a>(&'s mut HybridStaged<'a>);

/// Phase 2 of hybrid owned/typed object execution: staged outcomes are taken in
/// document order while default fields complete. Only
/// [`HybridPhase1::enter_phase2`] creates it; [`Self::finish`] and
/// [`Self::abort`] consume it.
pub(super) struct HybridPhase2<'s, 'a>(&'s mut HybridStaged<'a>);

impl<'s, 'a> HybridPhase1<'s, 'a> {
    #[inline]
    fn record_compact_step(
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
    fn record_detached_step(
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
    fn enter_phase2(self) -> HybridPhase2<'s, 'a> {
        debug_assert_eq!(
            hybrid_exec_transition(HybridExecPhase::Phase1, HybridExecEvent::Phase1Exhausted).1,
            HybridExecAction::EnterPhase2
        );
        HybridPhase2(self.0)
    }

    #[inline]
    fn abort(self) {
        self.0.abort(HybridExecPhase::Phase1);
    }
}

impl<'a> HybridPhase2<'_, 'a> {
    /// Whether any Phase-1 custom field already bubbled a non-null error.
    #[inline]
    const fn bubble(&self) -> BubbleState {
        self.0.bubble
    }

    #[inline]
    fn take_custom_into(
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
    fn abort(self) {
        self.0.abort(HybridExecPhase::Phase2);
    }

    #[inline]
    fn finish(self, has_pending: bool) {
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
        None,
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
        None,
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
        None,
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
        None,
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
    shared_keys: Option<&LazySharedKeys>,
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
                    shared_keys,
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
                shared_keys,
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
                shared_keys,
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
                                    shared_keys,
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
                        shared_keys,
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
                        shared_keys,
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
                        shared_keys,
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
                        shared_keys,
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
                shared_keys,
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
        shared_keys,
        path,
        local,
        serial,
    )
}

#[cold]
#[inline(never)]
fn finish_last_serial_detached<'a>(
    ctx: &'a ExecCtx<'a>,
    mut result_map: OrderedMap<String, Value>,
    response_name: &'a str,
    pd: PendingDetachedField<'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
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
                result_map.push_unique(response_name.to_owned(), val);
                Ok(Value::Object(result_map))
            }
            FieldOutcome::Omit => Ok(Value::Object(result_map)),
            FieldOutcome::NullBubble => Err(NullBubble),
        }
    }))
}

#[cold]
#[inline(never)]
fn finish_last_serial_future<'a>(
    mut result_map: OrderedMap<String, Value>,
    response_name: &'a str,
    fut: BoxFuture<'a, FieldOutcome>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    StepResult::Pending(Box::pin(async move {
        match fut.await {
            FieldOutcome::Value(val) => {
                result_map.push_unique(response_name.to_owned(), val);
                Ok(Value::Object(result_map))
            }
            FieldOutcome::Omit => Ok(Value::Object(result_map)),
            FieldOutcome::NullBubble => Err(NullBubble),
        }
    }))
}

/// Whether a borrowed field loop (`execute_compiled_fields_borrowed` or
/// `execute_compiled_fields_borrowed_parallel_raw`) must observe cancellation
/// before field `idx`: once on entry, whenever field instrumentation hooks are
/// active, and before every field that can run user code (a custom resolver,
/// argument coercion, or custom scalar coercer), non-`__typename`
/// introspection, or a child selection.
///
/// Built-in default leaves without hooks or arguments, uninstrumented
/// `__typename`, and unknown omitted fields only read or clone values, while
/// [`ExecCtx::is_cancelled`] reads the clock whenever the request has a
/// deadline, so those fields skip the check. That includes built-in leaves read
/// through [`TypedObject::field`], which the executor treats as a plain field
/// read here and in hybrid Phase 2 even though a hand-written impl is user code.
#[deny(clippy::wildcard_enum_match_arm)]
#[inline]
pub(super) fn borrowed_checks_cancellation(
    idx: usize,
    has_field_hooks: bool,
    cf: &CollectedField<'_>,
) -> bool {
    if idx == 0 || has_field_hooks || cf.resolver.is_some() {
        return true;
    }
    if cf.is_introspection {
        return cf.field_name != "__typename";
    }
    let Some(fd) = cf.field_def else {
        return false;
    };
    if !fd.arguments.is_empty() {
        return true;
    }
    match cf.leaf_kind {
        LeafKind::NotLeaf | LeafKind::CustomScalar(_) => true,
        LeafKind::String
        | LeafKind::Id
        | LeafKind::Int
        | LeafKind::Float
        | LeafKind::Boolean
        | LeafKind::Enum(_) => false,
    }
}

#[expect(clippy::too_many_arguments)]
pub(super) fn execute_compiled_fields_borrowed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: &Value,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let has_field_hooks = ctx.has_field_hooks;
    if serial || collected.len() <= 1 {
        let mut result_map = OrderedMap::with_capacity(collected.len());
        for (idx, cf) in collected.iter().enumerate() {
            if borrowed_checks_cancellation(idx, has_field_hooks, cf) && ctx.is_cancelled() {
                return StepResult::Ready(Err(NullBubble));
            }
            let step = path.with_field(cf.response_name, |field_path| {
                execute_field_step(ctx, object_type, parent_value, cf, field_path, local)
            });
            match step {
                FieldStep::Ready(FieldOutcome::Value(val)) => {
                    result_map.push_unique(cf.response_name.to_owned(), val);
                }
                FieldStep::Ready(FieldOutcome::Omit) => {}
                FieldStep::Ready(FieldOutcome::NullBubble) => {
                    return StepResult::Ready(Err(NullBubble));
                }
                FieldStep::PendingDetached(pd) => {
                    let response_name = cf.response_name;
                    if idx + 1 >= collected.len() {
                        return finish_last_serial_detached(ctx, result_map, response_name, pd);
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
                    if idx + 1 >= collected.len() {
                        return finish_last_serial_future(result_map, response_name, fut);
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
    let mut builder = ObjectBuilder::new(collected, shared_keys);
    let mut pending = PendingObjectFields::None;

    for (idx, cf) in collected.iter().enumerate() {
        if borrowed_checks_cancellation(idx, has_field_hooks, cf) && ctx.is_cancelled() {
            return StepResult::Ready(Err(NullBubble));
        }
        let step = path.with_field(cf.response_name, |field_path| {
            execute_field_step(ctx, object_type, parent_value, cf, field_path, local)
        });
        match step {
            FieldStep::Ready(FieldOutcome::Value(val)) => {
                builder.push_value(cf.response_name, val);
            }
            FieldStep::Ready(FieldOutcome::Omit) => {}
            FieldStep::Ready(FieldOutcome::NullBubble) => {
                builder.bubble();
            }
            FieldStep::PendingDetached(pd) => {
                let slot = builder.reserve_slot(cf.response_name);
                pending.push_detached(ctx, slot, pd);
            }
            FieldStep::PendingFuture(fut) => {
                let slot = builder.reserve_slot(cf.response_name);
                pending.push_future(ctx, slot, fut);
            }
        }
    }

    if pending.is_none() {
        return StepResult::Ready(builder.into_result());
    }
    finalize_pending_object_results(ctx, builder.into_object_result(), pending)
}

#[inline(never)]
pub(super) fn execute_compiled_fields_borrowed_parallel_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: &Value,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
    let has_field_hooks = ctx.has_field_hooks;
    let mut builder = ObjectBuilder::new(collected, shared_keys);
    let mut pending = PendingObjectFields::None;

    for (idx, cf) in collected.iter().enumerate() {
        if borrowed_checks_cancellation(idx, has_field_hooks, cf) && ctx.is_cancelled() {
            return HybridStep::Ready(Err(NullBubble));
        }
        let step = path.with_field(cf.response_name, |field_path| {
            execute_field_step(ctx, object_type, parent_value, cf, field_path, local)
        });
        match step {
            FieldStep::Ready(FieldOutcome::Value(val)) => {
                builder.push_value(cf.response_name, val);
            }
            FieldStep::Ready(FieldOutcome::Omit) => {}
            FieldStep::Ready(FieldOutcome::NullBubble) => {
                builder.bubble();
            }
            FieldStep::PendingDetached(pd) => {
                let slot = builder.reserve_slot(cf.response_name);
                pending.push_detached(ctx, slot, pd);
            }
            FieldStep::PendingFuture(fut) => {
                let slot = builder.reserve_slot(cf.response_name);
                pending.push_future(ctx, slot, fut);
            }
        }
    }

    if pending.is_none() {
        return HybridStep::Ready(builder.into_result());
    }
    pending.into_hybrid_step_pending(ctx, builder.into_object_result())
}

#[cold]
#[inline(never)]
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
            let next_step = {
                let mut p = ExecPath::Lazy(PathNode::Saved(saved_path.as_slice()));
                p.with_field(rem_cf.response_name, |fp| {
                    execute_field_step(ctx, object_type, &owned_parent, &rem_cf, fp, &owned_local)
                })
            };
            let outcome = match next_step {
                FieldStep::Ready(o) => o,
                FieldStep::PendingDetached(pd) => {
                    let resp_name = field_response_name(&pd.field_nodes);
                    let pd_path = pd.parent_path.into_default_cap_with_field(resp_name);
                    let pd_nodes = FieldNodes::from_owned_nodes(pd.field_nodes);
                    let resolved = pd.fut.await;
                    // `finish_resolved_saved_async` observes cancellation itself, after
                    // pairing `on_field_start` with `on_field_end`.
                    finish_resolved_saved_async(
                        ctx,
                        pd.parent_type,
                        pd.field_def,
                        resp_name,
                        &pd.field_def.name,
                        pd_nodes,
                        pd.named_return_type,
                        pd.child_selection.as_deref(),
                        pd_path,
                        &pd.local_context,
                        InstStates::None,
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
            pre_coerced_args: None,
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
#[expect(clippy::too_many_arguments)]
pub(super) fn execute_all_leaf_fields_borrowed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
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
    execute_all_leaf_borrowed_slow(
        ctx,
        object_type,
        parent_map,
        collected,
        shared_keys,
        hints,
        path,
    )
}

#[inline(never)]
pub(super) fn execute_all_leaf_borrowed_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Result<Value, NullBubble> {
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut out = ObjectBuilder::new(collected, shared_keys);
    for (idx, cf) in collected.iter().enumerate() {
        let entry_val = if let Some(slice) = active {
            find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
        } else {
            parent_map.get_str(cf.field_name)
        };
        if let Some(raw_val) = entry_val {
            if is_valid_leaf_fast(cf.leaf_kind, raw_val) {
                if out.is_building() {
                    out.push_value(cf.response_name, raw_val.clone());
                }
            } else {
                let mut val = raw_val.clone();
                if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                    out.bubble();
                }
                out.push_value(cf.response_name, val);
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                out.bubble();
            }
            out.push_value(cf.response_name, Value::Null);
        }
    }
    out.into_result()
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
    shared_keys: Option<&LazySharedKeys>,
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
                        shared_keys,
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
                shared_keys,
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
            shared_keys,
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
                shared_keys,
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
                shared_keys,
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
    shared_keys: Option<&LazySharedKeys>,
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
                    shared_keys,
                    path,
                ));
            }
            execute_compiled_fields_typed::<false>(
                ctx,
                object_type,
                parent_arc,
                collected,
                shared_keys,
                path,
                local,
            )
        }
        OwnedParentMode::AllDefaultWithTypename => execute_compiled_fields_typed::<true>(
            ctx,
            object_type,
            parent_arc,
            collected,
            shared_keys,
            path,
            local,
        ),
        OwnedParentMode::HybridCustomAndDefault if !ctx.has_field_hooks => {
            execute_compiled_fields_hybrid_typed(
                ctx,
                object_type,
                parent_arc,
                collected,
                shared_keys,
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
                shared_keys,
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
    shared_keys: Option<&LazySharedKeys>,
    path: &mut ExecPath<'_, '_, 'a>,
) -> Result<Value, NullBubble> {
    let mut raw = ObjectBuilder::new(collected, shared_keys);
    let unique = Arc::get_mut(parent_arc);

    if let Some(obj) = unique {
        for cf in collected {
            match obj.take_field(cf.field_name) {
                Some(mut val) => {
                    if !is_valid_leaf_fast(cf.leaf_kind, &val)
                        && finish_leaf_slow(ctx, object_type, cf, path, &mut val)
                    {
                        raw.bubble();
                    }
                    raw.push_value(cf.response_name, val);
                }
                None => {
                    if cf.non_null {
                        push_non_null_error_for_field(ctx, object_type, cf, path);
                        raw.bubble();
                    } else {
                        raw.push_value(cf.response_name, Value::Null);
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
                        raw.bubble();
                    }
                    raw.push_value(cf.response_name, val);
                }
                None => {
                    if cf.non_null {
                        push_non_null_error_for_field(ctx, object_type, cf, path);
                        raw.bubble();
                    } else {
                        raw.push_value(cf.response_name, Value::Null);
                    }
                }
            }
        }
    }

    raw.into_result()
}

/// Fast path for owned [`Value::Typed`] objects when all collected fields are
/// unique, argument-free, default-resolved fields (possibly with nested objects,
/// lists, `__typename`, or field instrumentation).
#[inline(never)]
pub(super) fn execute_compiled_fields_typed<'a, const HAS_TYPENAME: bool>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_arc: Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let has_inst = ctx.has_field_callbacks;
    let mut entries = ObjectBuilder::new(collected, shared_keys);
    let mut pending = PendingFutures::None;
    let mut typed_access = match Arc::get_mut(&mut parent_arc) {
        Some(obj) => TypedAccess::Unique(obj),
        None => TypedAccess::Shared(parent_arc.as_ref()),
    };

    for cf in collected {
        if HAS_TYPENAME && cf.is_introspection {
            if entries.is_building() {
                entries.push_value(cf.response_name, Value::String(object_type.name.clone()));
            }
            continue;
        }

        if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            let mut raw_val = typed_access.read(cf.field_name);
            if !is_valid_leaf_fast(cf.leaf_kind, &raw_val)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw_val)
            {
                entries.bubble();
            }
            entries.push_value(cf.response_name, raw_val);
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
                pending.push(slot, fut);
            }
        }
    }

    if pending.is_none() {
        return StepResult::Ready(entries.into_result());
    }
    finalize_pending_futures(entries.into_object_result(), pending)
}

/// Fast execution path for shared/borrowed `Value::Object` parents when all
/// collected fields are unique, argument-free, default-resolved fields (with
/// nested objects, lists, `__typename`, or field instrumentation).
///
/// Clones only the selected leaf entries using `hints` and `is_valid_leaf_fast`
/// and passes O(1)-cloned shared child objects / borrowed child lists downstream.
#[inline(never)]
#[expect(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) fn execute_compiled_fields_shared<'a, const HAS_TYPENAME: bool>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let has_inst = ctx.has_field_callbacks;
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut entries = ObjectBuilder::new(collected, shared_keys);
    let mut pending = PendingFutures::None;

    for (idx, cf) in collected.iter().enumerate() {
        if HAS_TYPENAME && cf.is_introspection {
            if entries.is_building() {
                entries.push_value(cf.response_name, Value::String(object_type.name.clone()));
            }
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
                    if entries.is_building() {
                        entries.push_value(cf.response_name, raw_val.clone());
                    }
                } else {
                    let mut val = raw_val.clone();
                    if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                        entries.bubble();
                    }
                    entries.push_value(cf.response_name, val);
                }
            } else {
                if cf.non_null {
                    push_non_null_error_for_field(ctx, object_type, cf, path);
                    entries.bubble();
                }
                entries.push_value(cf.response_name, Value::Null);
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
                pending.push(slot, fut);
            }
        }
    }

    if pending.is_none() {
        return StepResult::Ready(entries.into_result());
    }
    finalize_pending_futures(entries.into_object_result(), pending)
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
#[expect(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) fn execute_compiled_fields_owned<'a, const HAS_TYPENAME: bool>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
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
            shared_keys,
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
            let mut bubble = BubbleState::Building;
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
                        bubble.bubble();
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
                        bubble.bubble();
                    }
                    StepResult::Pending(fut) => {
                        pending.push(bubble.slot(idx), fut);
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
            let object = bubble.into_object_result(parent_map);
            if pending.is_none() {
                return StepResult::Ready(object.into_object_result());
            }
            return finalize_pending_futures(object, pending);
        }
    }

    let n = collected.len();
    let peak_cap = owned_peak_capacity::<HAS_TYPENAME>(&parent_map, collected);
    let mut raw = parent_map.into_entries_moving(peak_cap, || Value::Null);
    let mut bubble = BubbleState::Building;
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
                let key = if bubble.is_bubbled() {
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

        if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            if !is_valid_leaf_fast(cf.leaf_kind, &raw[idx].1)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw[idx].1)
            {
                bubble.bubble();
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
                bubble.bubble();
            }
            StepResult::Pending(fut) => {
                pending.push(bubble.slot(idx), fut);
            }
        }
    }

    let object = match bubble {
        BubbleState::Building => {
            raw.truncate(n);
            ObjectResult::Building(OrderedMap::from_unique_entries(raw))
        }
        BubbleState::Bubbled => ObjectResult::Bubbled,
    };
    if pending.is_none() {
        return StepResult::Ready(object.into_object_result());
    }
    finalize_pending_futures(object, pending)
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
        object: ObjectResult,
        slot: ResultSlot,
        pending: PendingDetachedField<'a>,
    },
    Pending(BoxFuture<'a, Result<Value, NullBubble>>),
}

pub(super) struct PendingListDetached<'a> {
    pub(super) list_idx: usize,
    pub(super) object: ObjectResult,
    pub(super) slot: ResultSlot,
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
    pub(super) fn from_parts(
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
    pub(super) fn take_object(&mut self) -> ObjectResult {
        std::mem::replace(&mut self.object, ObjectResult::Bubbled)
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
#[expect(clippy::too_many_arguments)]
pub(super) fn execute_compiled_fields_hybrid_owned<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    finish_hybrid_step(
        ctx,
        execute_compiled_fields_hybrid_owned_raw(
            ctx,
            object_type,
            parent_map,
            collected,
            shared_keys,
            hints,
            path,
            local,
        ),
    )
}

#[inline(never)]
#[expect(clippy::too_many_arguments)]
pub(super) fn execute_compiled_fields_hybrid_borrowed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    finish_hybrid_step(
        ctx,
        execute_compiled_fields_hybrid_borrowed_raw(
            ctx,
            object_type,
            parent_val,
            parent_map,
            collected,
            shared_keys,
            hints,
            path,
            local,
        ),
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
    fn push_compact(self, ctx: &'a ExecCtx<'a>, slot: HybridCompactSlot<'a>) {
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
    fn push_detached(self, ctx: &'a ExecCtx<'a>, pd: PendingDetachedField<'a>) {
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
#[expect(clippy::too_many_arguments)]
fn push_detached_hybrid_custom<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    field_path: &ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
    sink: HybridCustomSink<'a, '_, '_>,
) {
    sink.push_detached(
        ctx,
        PendingDetachedField {
            fut,
            parent_type: object_type,
            field_def,
            field_nodes: cf.nodes.to_owned_nodes(),
            named_return_type: cf.named_return_type,
            child_selection: cf.child_selection.clone(),
            parent_path: field_path.to_saved_parent_cap(cf.response_name),
            local_context: local.clone(),
        },
    );
}

#[inline]
#[expect(clippy::too_many_arguments)]
fn resolve_hybrid_custom_into<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    cf: &CollectedField<'a>,
    resolver: &'a Arc<dyn FieldResolver>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    sink: HybridCustomSink<'a, '_, '_>,
) {
    let field_def = cf
        .field_def
        .expect("HybridCustomAndDefault guarantees field_def");
    let field_node = cf.nodes.first();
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
                push_detached_hybrid_custom(
                    ctx,
                    object_type,
                    field_def,
                    cf,
                    field_path,
                    local,
                    fut,
                    sink,
                );
            }
            None => {
                drop(p_cow);
                resolve_hybrid_owned_or_borrowed_async_into(
                    ctx,
                    parent_val,
                    object_type,
                    field_def,
                    cf,
                    field_path,
                    local,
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
pub(super) const fn hybrid_borrowed_checks_cancellation(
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
    shared_keys: Option<&LazySharedKeys>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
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
                ctx,
                object_type,
                parent_val,
                cf,
                resolver,
                path,
                local,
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
                } else if is_valid_leaf_fast(cf.leaf_kind, entry_val) {
                    if entries.is_building() {
                        entries.push_value(cf.response_name, entry_val.clone());
                    }
                } else {
                    let mut val = entry_val.clone();
                    if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                        entries.bubble();
                    }
                    entries.push_value(cf.response_name, val);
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
                if cf.non_null {
                    push_non_null_error_for_field(ctx, object_type, cf, path);
                    entries.bubble();
                }
                entries.push_value(cf.response_name, Value::Null);
            }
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
const fn phase2_checks_cancellation(idx: usize, cf: &CollectedField<'_>) -> bool {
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
#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_hybrid_shared_phase2<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    mut phase2: HybridPhase2<'_, 'a>,
) -> HybridStep<'a> {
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
            let Some(taken) = phase2.take_custom_into(
                ctx,
                idx,
                &mut pending,
                SlotTarget::Builder(&mut entries, cf.response_name),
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
                } else if is_valid_leaf_fast(cf.leaf_kind, entry_val) {
                    if entries.is_building() {
                        entries.push_value(cf.response_name, entry_val.clone());
                    }
                } else {
                    let mut val = entry_val.clone();
                    if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                        entries.bubble();
                    }
                    entries.push_value(cf.response_name, val);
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
                if cf.non_null {
                    push_non_null_error_for_field(ctx, object_type, cf, path);
                    entries.bubble();
                }
                entries.push_value(cf.response_name, Value::Null);
            }
        }
    }

    phase2.finish(!pending.is_none());
    if pending.is_none() {
        return HybridStep::Ready(entries.into_result());
    }
    pending.into_hybrid_step_pending(ctx, entries.into_object_result())
}

#[inline(never)]
pub(super) fn execute_compiled_fields_hybrid_phase1<'s, 'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &Value,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    mut phase1: HybridPhase1<'s, 'a>,
) -> Result<HybridPhase2<'s, 'a>, NullBubble> {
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
            ctx,
            object_type,
            parent_val,
            cf,
            resolver,
            path,
            local,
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
#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
fn execute_compiled_fields_hybrid_unique_shared_phase2<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    mut phase2: HybridPhase2<'_, 'a>,
) -> HybridStep<'a> {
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
                            bubble.bubble();
                        }
                        StepResult::Pending(fut) => {
                            pending.push_future(ctx, bubble.slot(idx), fut);
                        }
                    }
                } else if !is_valid_leaf_fast(cf.leaf_kind, &active[idx].1)
                    && finish_leaf_slow(ctx, object_type, cf, path, &mut active[idx].1)
                {
                    bubble.bubble();
                }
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
#[expect(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) fn execute_compiled_fields_hybrid_owned_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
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
            shared_keys,
            hints,
            path,
            local,
        );
    }

    let parent_val = Value::Object(parent_map);
    let mut staged = HybridStaged::new();
    let Ok(mut phase2) = execute_compiled_fields_hybrid_phase1(
        ctx,
        object_type,
        &parent_val,
        collected,
        path,
        local,
        staged.begin_phase1(),
    ) else {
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
                ctx,
                object_type,
                &parent_map,
                collected,
                shared_keys,
                hints,
                path,
                local,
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
                ctx,
                object_type,
                parent_map,
                collected,
                hints,
                path,
                local,
                phase2,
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
                        bubble.bubble();
                    }
                    StepResult::Pending(fut) => {
                        pending.push_future(ctx, bubble.slot(idx), fut);
                    }
                }
            } else if !is_valid_leaf_fast(cf.leaf_kind, &raw[idx].1)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw[idx].1)
            {
                bubble.bubble();
            }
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
pub(super) fn execute_compiled_fields_hybrid_typed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_arc: Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    finish_hybrid_step(
        ctx,
        execute_compiled_fields_hybrid_typed_raw(
            ctx,
            object_type,
            parent_arc,
            collected,
            shared_keys,
            path,
            local,
        ),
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
#[expect(clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_hybrid_typed_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_arc: Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
    let parent_val = Value::Typed(parent_arc);
    let mut staged = HybridStaged::new();
    let Ok(mut phase2) = execute_compiled_fields_hybrid_phase1(
        ctx,
        object_type,
        &parent_val,
        collected,
        path,
        local,
        staged.begin_phase1(),
    ) else {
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
            let Some(taken) = phase2.take_custom_into(
                ctx,
                idx,
                &mut pending,
                SlotTarget::Builder(&mut entries, cf.response_name),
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
        } else if cf.is_introspection {
            if entries.is_building() {
                entries.push_value(cf.response_name, Value::String(object_type.name.clone()));
            }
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

/// Write the joined outcomes of an object's pending fields into their slots.
///
/// [`ObjectResult::Bubbled`] and [`ResultSlot::Discarded`] make out-of-bounds
/// slot writes unrepresentable: once any field of the object bubbled a null,
/// the object stays `Bubbled` and all pending outcomes are ignored after their
/// futures settle (preserving sibling error reporting).
#[deny(clippy::wildcard_enum_match_arm)]
pub(super) fn fill_pending_slots(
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
pub(super) fn finalize_pending_futures(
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
fn settle_finalizing(ctx: &ExecCtx<'_>) -> Result<(), NullBubble> {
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
pub(super) fn finalize_pending_object_results<'a>(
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

#[cold]
#[inline(never)]
#[expect(clippy::too_many_arguments)]
fn make_pending_detached_step<'a>(
    ctx: &'a ExecCtx<'a>,
    fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    path: &ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    inst_states: InstStates,
) -> FieldStep<'a> {
    if !matches!(inst_states, InstStates::None) {
        return FieldStep::PendingFuture(box_detached_with_inst(
            ctx,
            fut,
            parent_type,
            field_def,
            cf,
            path,
            local,
            inst_states,
        ));
    }
    FieldStep::PendingDetached(PendingDetachedField {
        fut,
        parent_type,
        field_def,
        field_nodes: cf.nodes.to_owned_nodes(),
        named_return_type: cf.named_return_type,
        child_selection: cf.child_selection.clone(),
        parent_path: path.to_saved_parent_cap(cf.response_name),
        local_context: local.clone(),
    })
}

#[expect(clippy::too_many_lines)]
pub(super) fn execute_field_step<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    parent_value: &Value,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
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

    // Coerce arguments (0 allocations when `field_def.arguments` is empty or
    // pre-coerced for a compiled list selection).
    let arguments = match resolve_field_args(ctx, field_def, cf, path) {
        Ok(args) => args,
        Err(outcome) => return FieldStep::Ready(outcome),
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
                arguments: arguments.into_owned(),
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
            arguments.as_ref(),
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
            Some(ResolveStep::Pending(fut)) => {
                drop(p_cow);
                return make_pending_detached_step(
                    ctx,
                    fut,
                    parent_type,
                    field_def,
                    cf,
                    path,
                    local,
                    inst_states,
                );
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
                    arguments.into_owned(),
                    inst_states,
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
            Ok(fut) => match fut.into_step() {
                ResolveStep::Ready(res) => res,
                ResolveStep::Pending(fut) => fut.await,
            },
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
                match resolver.resolve(rctx).into_step() {
                    ResolveStep::Ready(res) => res,
                    ResolveStep::Pending(fut) => fut.await,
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

#[cold]
#[expect(clippy::too_many_arguments)]
#[inline(never)]
fn resolve_hybrid_owned_or_borrowed_async_into<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_val: &Value,
    object_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    field_path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    resolver: &'a Arc<dyn FieldResolver>,
    arguments: OrderedMap<String, Value>,
    sink: HybridCustomSink<'a, '_, '_>,
) {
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
            push_detached_hybrid_custom(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                fut,
                sink,
            );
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
        Some(ResolveStep::Pending(fut)) => make_pending_detached_step(
            ctx,
            fut,
            parent_type,
            field_def,
            cf,
            path,
            local,
            inst_states,
        ),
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

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn precoerced_list_args_cover_variables_errors_nulls_and_bubbling() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::error::FieldError;
        use crate::types::ScalarCoercer;

        struct CountingPrefixScalar(Arc<AtomicUsize>);
        impl ScalarCoercer for CountingPrefixScalar {
            fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
                Ok(value.clone())
            }
            fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                let Some(s) = value.as_str() else {
                    return Err(FieldError::new("expected string"));
                };
                if s == "BAD" {
                    return Err(FieldError::new("rejected BAD prefix"));
                }
                Ok(Value::String(s.to_owned()))
            }
            fn parse_literal(&self, literal: &artemis_parser::Value) -> Result<Value, FieldError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                match &literal.kind {
                    artemis_parser::ValueKind::String(s) if s.value.as_str() != "BAD" => {
                        Ok(Value::String(s.value.as_str().to_owned()))
                    }
                    artemis_parser::ValueKind::String(_) => {
                        Err(FieldError::new("rejected BAD prefix"))
                    }
                    _ => Err(FieldError::new("expected string literal")),
                }
            }
        }

        let coercions = Arc::new(AtomicUsize::new(0));
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                scalar Prefix
                type Query {
                    items: [Item]
                    strictItems: [Item!]!
                }
                type Item {
                    id: Int!
                    fmt(prefix: Prefix!): String
                    fmtStrict(prefix: Prefix!): String!
                }
                ",
            )
            .scalar_coercer("Prefix", CountingPrefixScalar(Arc::clone(&coercions)))
            .sync_resolver("Query", "items", |_| {
                Ok(Value::List(vec![
                    Value::object([("id", Value::Int(1))]),
                    Value::Null,
                    Value::object([("id", Value::Int(3))]),
                    Value::object([("id", Value::Int(4))]),
                ]))
            })
            .sync_resolver("Query", "strictItems", |_| {
                Ok(Value::List(vec![
                    Value::object([("id", Value::Int(1))]),
                    Value::object([("id", Value::Int(2))]),
                ]))
            })
            .sync_resolver("Item", "fmt", |ctx| {
                let id = ctx
                    .parent
                    .as_object()
                    .and_then(|o| o.get("id"))
                    .and_then(Value::as_i64)
                    .unwrap();
                let prefix = ctx.arg_value("prefix").and_then(Value::as_str).unwrap();
                Ok(Value::String(format!("{prefix}-{id}")))
            })
            .async_resolver("Item", "fmtStrict", |ctx| {
                let id = ctx
                    .parent
                    .as_object()
                    .and_then(|o| o.get("id"))
                    .and_then(Value::as_i64)
                    .unwrap();
                let prefix = ctx
                    .arg_value("prefix")
                    .and_then(Value::as_str)
                    .unwrap()
                    .to_owned();
                async move { Ok(Value::String(format!("{prefix}:{id}"))) }
            })
            .build()
            .unwrap();

        // 1. Literal argument coerced ONCE during execution across 3 non-null items
        // (1 during validation + 1 pre-coercion = 2, vs 1 + 3 = 4 without pre-coercion).
        coercions.store(0, Ordering::SeqCst);
        let resp = execute(
            &schema,
            ExecutionRequest::new(r#"{ items { id fmt(prefix: "ok") } }"#),
        )
        .await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"items":[{"id":1,"fmt":"ok-1"},null,{"id":3,"fmt":"ok-3"},{"id":4,"fmt":"ok-4"}]}}"#
        );
        assert_eq!(
            coercions.load(Ordering::SeqCst),
            2,
            "validation (1) + compiled list pre-coercion (1), not once per item"
        );

        // 1b. With validation skipped, execution coerces the literal exactly once for all 3 items.
        coercions.store(0, Ordering::SeqCst);
        let resp = execute(
            &schema,
            ExecutionRequest::new(r#"{ items { id fmt(prefix: "ok") } }"#).validate(false),
        )
        .await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(coercions.load(Ordering::SeqCst), 1);

        // 1c. Variable argument coerced once across all items.
        coercions.store(0, Ordering::SeqCst);
        let mut vars = OrderedMap::new();
        vars.insert("p".to_owned(), Value::from("var"));
        let resp = execute(
            &schema,
            ExecutionRequest::new("query($p: Prefix!) { items { id fmt(prefix: $p) } }")
                .variables(vars),
        )
        .await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"items":[{"id":1,"fmt":"var-1"},null,{"id":3,"fmt":"var-3"},{"id":4,"fmt":"var-4"}]}}"#
        );
        assert_eq!(coercions.load(Ordering::SeqCst), 1);

        // 2. Coercion error on nullable field stamps exact per-item paths and skips null items.
        coercions.store(0, Ordering::SeqCst);
        let resp = execute(
            &schema,
            ExecutionRequest::new(r#"{ items { id fmt(prefix: "BAD") } }"#).validate(false),
        )
        .await;
        assert_eq!(
            resp.to_json_string(),
            r#"{"errors":[{"message":"Argument \"prefix\" has invalid value: rejected BAD prefix","locations":[{"line":1,"column":26}],"path":["items",0,"fmt"]},{"message":"Argument \"prefix\" has invalid value: rejected BAD prefix","locations":[{"line":1,"column":26}],"path":["items",2,"fmt"]},{"message":"Argument \"prefix\" has invalid value: rejected BAD prefix","locations":[{"line":1,"column":26}],"path":["items",3,"fmt"]}],"data":{"items":[{"id":1,"fmt":null},null,{"id":3,"fmt":null},{"id":4,"fmt":null}]}}"#
        );
        assert_eq!(coercions.load(Ordering::SeqCst), 1);

        // 3. Coercion error on non-null field bubbles out of `[Item!]!` and stamps both item paths.
        coercions.store(0, Ordering::SeqCst);
        let resp = execute(
            &schema,
            ExecutionRequest::new(r#"{ strictItems { id fmtStrict(prefix: "BAD") } }"#)
                .validate(false),
        )
        .await;
        assert_eq!(
            resp.data,
            Some(Value::Null),
            "non-null root list must bubble to data: null"
        );
        assert_eq!(resp.errors.len(), 2);
        assert_eq!(
            resp.errors[0].path,
            vec![
                PathSegment::Field("strictItems".into()),
                PathSegment::Index(0),
                PathSegment::Field("fmtStrict".into()),
            ]
        );
        assert_eq!(
            resp.errors[1].path,
            vec![
                PathSegment::Field("strictItems".into()),
                PathSegment::Index(1),
                PathSegment::Field("fmtStrict".into()),
            ]
        );
        assert_eq!(coercions.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn keyed_values_typed_and_hybrid_lists_handle_bubbling_and_json() {
        use crate::value::{ObjectField, TypedObject};

        struct Row {
            id: i64,
            name: Option<String>,
        }
        impl TypedObject for Row {
            fn type_name(&self) -> &'static str {
                "Row"
            }
            fn field(&self, name: &str) -> Option<ObjectField<'_>> {
                match name {
                    "id" => Some(ObjectField::Int(self.id)),
                    "name" => Some(match &self.name {
                        Some(s) => ObjectField::Str(s),
                        None => ObjectField::Null,
                    }),
                    _ => None,
                }
            }
            fn to_value_object(&self) -> OrderedMap<String, Value> {
                let mut m = OrderedMap::with_capacity(2);
                m.insert("id".into(), Value::Int(self.id));
                m.insert(
                    "name".into(),
                    self.name
                        .as_ref()
                        .map_or(Value::Null, |s| Value::String(s.clone())),
                );
                m
            }
            fn as_any(&self) -> &(dyn std::any::Any + Send + Sync) {
                self
            }
            fn into_any_arc(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
                self
            }
        }

        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query {
                    rows: [Row]
                    hybridRows: [Row]
                }
                type Row {
                    id: Int!
                    name: String!
                    tag: String!
                }
                ",
            )
            .sync_resolver("Query", "rows", |_| {
                Ok(Value::List(vec![
                    Value::Typed(Arc::new(Row {
                        id: 1,
                        name: Some("alpha".into()),
                    })),
                    Value::Typed(Arc::new(Row { id: 2, name: None })),
                    Value::Typed(Arc::new(Row {
                        id: 3,
                        name: Some("gamma".into()),
                    })),
                ]))
            })
            .sync_resolver("Query", "hybridRows", |_| {
                Ok(Value::List(vec![
                    Value::Typed(Arc::new(Row {
                        id: 10,
                        name: Some("ten".into()),
                    })),
                    Value::Typed(Arc::new(Row { id: 20, name: None })),
                ]))
            })
            .async_resolver("Row", "tag", |ctx| {
                let id = ctx.parent_downcast::<Row>().map_or(0, |r| r.id);
                async move { Ok(Value::String(format!("t{id}"))) }
            })
            .build()
            .unwrap();

        // Pure-leaf typed list with non-null bubbling on item 1.
        let resp = execute(&schema, ExecutionRequest::new("{ rows { id name } }")).await;
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"rows":[{"id":1,"name":"alpha"},null,{"id":3,"name":"gamma"}]}"#
        );

        // Hybrid async typed list with non-null bubbling on item 1.
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ hybridRows { id name tag } }"),
        )
        .await;
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"hybridRows":[{"id":10,"name":"ten","tag":"t10"},null]}"#
        );
    }
}

#[cfg(test)]
mod staging_state_tests {
    use std::mem::size_of;

    use super::{
        BubbleState, FieldStep, HybridCompactSlot, HybridCustomQueue, HybridExecAction,
        HybridExecEvent, HybridExecPhase, HybridQueueAction, HybridQueueEvent, HybridQueuePhase,
        HybridStep, ObjectBuilder, ObjectResult, PendingDetachedField, PendingFieldsAction,
        PendingFieldsEvent, PendingFieldsPhase, PendingFutures, PendingListDetached,
        PendingObjectFields, Phase1Errors, ResultSlot, borrowed_checks_cancellation,
        fill_pending_slots, hybrid_borrowed_checks_cancellation, hybrid_exec_transition,
        hybrid_queue_transition, pending_fields_transition, phase2_checks_cancellation,
    };
    use crate::error::{ErrorSink, GraphQLError};
    use crate::executor::path::{FieldOutcome, NullBubble};
    use crate::map::OrderedMap;
    use crate::value::Value;

    /// Pins all 8 `(PendingFieldsPhase, PendingFieldsEvent)` pairs of
    /// `pending_fields_transition` against `PendingFieldsTransition` in
    /// `crates/artemis-core/spec/ObjectFieldStaging.tla`.
    #[test]
    fn pending_fields_transition_agrees_with_spec_on_every_pair() {
        use PendingFieldsAction as A;
        use PendingFieldsEvent as E;
        use PendingFieldsPhase as P;

        let all_phases = [P::None, P::OneDetached, P::OneFuture, P::Many];
        let all_events = [E::PushDetached, E::PushFuture];

        let mut checked = 0usize;
        for &phase in &all_phases {
            for &event in &all_events {
                let expected = match (phase, event) {
                    (P::None, E::PushDetached) => (P::OneDetached, A::StoreOneDetached),
                    (P::None, E::PushFuture) => (P::OneFuture, A::StoreOneFuture),
                    (P::OneDetached, E::PushDetached) => (P::Many, A::PromoteDetachedAndDetached),
                    (P::OneDetached, E::PushFuture) => (P::Many, A::PromoteDetachedAndFuture),
                    (P::OneFuture, E::PushDetached) => (P::Many, A::PromoteFutureAndDetached),
                    (P::OneFuture, E::PushFuture) => (P::Many, A::PromoteFutureAndFuture),
                    (P::Many, E::PushDetached) => (P::Many, A::AppendDetachedToMany),
                    (P::Many, E::PushFuture) => (P::Many, A::AppendFutureToMany),
                };
                assert_eq!(
                    pending_fields_transition(phase, event),
                    expected,
                    "mismatch for ({phase:?}, {event:?})"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 8);
    }

    /// Pins all 30 `(HybridQueuePhase, HybridQueueEvent)` pairs of
    /// `hybrid_queue_transition` against `HybridQueueTransition` in
    /// `crates/artemis-core/spec/ObjectFieldStaging.tla`.
    #[test]
    #[expect(clippy::match_same_arms)]
    fn hybrid_queue_transition_agrees_with_spec_on_every_pair() {
        use HybridQueueAction as A;
        use HybridQueueEvent as E;
        use HybridQueuePhase as P;

        let all_phases = [
            P::Empty,
            P::OneCompact,
            P::OneDetached,
            P::ManyFutures,
            P::ManyWithDetached,
        ];
        let all_events = [
            E::PushCompact,
            E::PushDetached,
            E::TakeCompactMore,
            E::TakeCompactLast,
            E::TakeDetachedMore,
            E::TakeDetachedLast,
        ];

        let mut checked = 0usize;
        for &phase in &all_phases {
            for &event in &all_events {
                let expected = match (phase, event) {
                    (P::Empty, E::PushCompact) => (P::OneCompact, A::StoreOne),
                    (P::Empty, E::PushDetached) => (P::OneDetached, A::StoreOne),
                    (P::Empty, _) => (P::Empty, A::Invalid),

                    (P::OneCompact, E::PushCompact) => (P::ManyFutures, A::PromoteToManyFutures),
                    (P::OneCompact, E::PushDetached) => {
                        (P::ManyWithDetached, A::PromoteToManyWithDetached)
                    }
                    (P::OneCompact, E::TakeCompactLast) => (P::Empty, A::PopOne),
                    (P::OneCompact, _) => (P::OneCompact, A::Invalid),

                    (P::OneDetached, E::PushCompact) => {
                        (P::ManyWithDetached, A::PromoteToManyWithDetached)
                    }
                    (P::OneDetached, E::PushDetached) => {
                        (P::ManyWithDetached, A::PromoteDetachedAndBoxIncoming)
                    }
                    (P::OneDetached, E::TakeDetachedLast) => (P::Empty, A::PopOne),
                    (P::OneDetached, _) => (P::OneDetached, A::Invalid),

                    (P::ManyFutures, E::PushCompact) => (P::ManyFutures, A::AppendCompact),
                    (P::ManyFutures, E::PushDetached) => (P::ManyWithDetached, A::AttachDetached),
                    (P::ManyFutures, E::TakeCompactMore) => (P::ManyFutures, A::PopEntry),
                    (P::ManyFutures, E::TakeCompactLast) => (P::Empty, A::PopEntry),
                    (P::ManyFutures, _) => (P::ManyFutures, A::Invalid),

                    (P::ManyWithDetached, E::PushCompact) => {
                        (P::ManyWithDetached, A::AppendCompact)
                    }
                    (P::ManyWithDetached, E::PushDetached) => {
                        (P::ManyWithDetached, A::BoxAndAppendIncoming)
                    }
                    (P::ManyWithDetached, E::TakeCompactMore) => (P::ManyWithDetached, A::PopEntry),
                    (P::ManyWithDetached, E::TakeDetachedMore) => (P::ManyFutures, A::PopDetached),
                    (P::ManyWithDetached, E::TakeDetachedLast) => (P::Empty, A::PopDetached),
                    (P::ManyWithDetached, _) => (P::ManyWithDetached, A::Invalid),
                };
                assert_eq!(
                    hybrid_queue_transition(phase, event),
                    expected,
                    "mismatch for ({phase:?}, {event:?})"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 30);
    }

    /// Pins all 35 `(HybridExecPhase, HybridExecEvent)` pairs of
    /// `hybrid_exec_transition` against `HybridExecTransition` in
    /// `crates/artemis-core/spec/ObjectFieldStaging.tla`.
    #[test]
    #[expect(clippy::match_same_arms)]
    fn hybrid_exec_transition_agrees_with_spec_on_every_pair() {
        use HybridExecAction as A;
        use HybridExecEvent as E;
        use HybridExecPhase as P;

        let all_phases = [P::Phase1, P::Phase2, P::Finalizing, P::Done, P::Cancelled];
        let all_events = [
            E::Cancel,
            E::Phase1FieldDone,
            E::Phase1Exhausted,
            E::Phase2FieldDone,
            E::Phase2AllSync,
            E::Phase2HasPending,
            E::PendingSettled,
        ];

        let mut checked = 0usize;
        for &phase in &all_phases {
            for &event in &all_events {
                let expected = match (phase, event) {
                    (P::Phase1, E::Cancel) => (P::Cancelled, A::FlushAndAbortCancelled),
                    (P::Phase1, E::Phase1FieldDone) => (P::Phase1, A::ContinuePhase1),
                    (P::Phase1, E::Phase1Exhausted) => (P::Phase2, A::EnterPhase2),
                    (P::Phase1, _) => (P::Phase1, A::Invalid),

                    (P::Phase2, E::Cancel) => (P::Cancelled, A::FlushAndAbortCancelled),
                    (P::Phase2, E::Phase2FieldDone) => (P::Phase2, A::ContinuePhase2),
                    (P::Phase2, E::Phase2AllSync) => (P::Done, A::FinalizeSync),
                    (P::Phase2, E::Phase2HasPending) => (P::Finalizing, A::AwaitPending),
                    (P::Phase2, _) => (P::Phase2, A::Invalid),

                    (P::Finalizing, E::Cancel) => (P::Cancelled, A::FlushAndAbortCancelled),
                    (P::Finalizing, E::PendingSettled) => (P::Done, A::CompleteObject),
                    (P::Finalizing, _) => (P::Finalizing, A::Invalid),

                    (P::Done, _) => (P::Done, A::Invalid),
                    (P::Cancelled, _) => (P::Cancelled, A::Invalid),
                };
                assert_eq!(
                    hybrid_exec_transition(phase, event),
                    expected,
                    "mismatch for ({phase:?}, {event:?})"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 35);
    }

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

        use super::{CompactEntries, SlotTarget, TakenCustom};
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
            has_field_hooks: false,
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
                while !ctx.is_cancelled() {
                    std::thread::sleep(Duration::from_millis(1));
                }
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
                ExecutionRequest::new(query).timeout(Some(Duration::from_millis(20))),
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

        use super::super::compile::{CollectedField, LeafKind};
        use super::super::path::FieldNodes;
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
