//! Field-wrapper (`FieldWrapper` / `run_field_layer_root`) execution for objects and lists.

use std::sync::Arc;

use artemis_parser as ast;

use super::EMPTY_ARGS;
use super::compile::{CollectedField, CompiledSelection, LeafKind, SlotHints};
use super::complete::{complete_value_step, finish_resolved_saved_async, push_non_null_error};
use super::fields::{FieldStep, is_valid_leaf_fast};
use super::path::{
    ExecCtx, ExecPath, FieldNodes, FieldOutcome, InstStates, NullBubble, PathNode, RootFieldLocal,
    StepResult, ValueInput, any_wrapper_wraps_field,
};
use crate::coerce::{coerce_argument_values, serialize_leaf_value_owned};
use crate::dispatch::JoinAll;
use crate::error::{GraphQLError, PathSegment, SourceLocation};
use crate::instrumentation::{
    DeferredFieldEnds, DynFieldBase, FieldLayerStep, FieldWrapContext, run_field_layer_root,
};
use crate::introspection::resolve_introspection_field;
use crate::local_context::{LocalContext, LocalContextTree, ResolvedValue};
use crate::map::OrderedMap;
use crate::resolver::{
    BorrowedPathSeg, BoxFuture, FieldResolver, ResolveContext, ResolveFuture, SavedPath,
};
use crate::types::{FieldDef, ObjectType, TypeDef};
use crate::value::{ObjectField, Value};

pub(crate) struct WrappedFieldBase<'a> {
    pub(crate) field_name: &'a str,
    pub(crate) is_introspection: bool,
    pub(crate) resolver: Option<&'a Arc<dyn FieldResolver>>,
    pub(crate) root_field_local: Option<RootFieldLocal<'a>>,
}

impl DynFieldBase for WrappedFieldBase<'_> {
    #[inline]
    fn is_always_sync(&self) -> bool {
        self.resolver.is_none()
    }

    fn resolve<'b>(&'b mut self, wctx: FieldWrapContext<'b>) -> ResolveFuture<'b> {
        if self.is_introspection
            && let Some(intro_val) = resolve_introspection_field(
                wctx.resolve.schema,
                &wctx.resolve.parent_type.name,
                self.field_name,
                wctx.resolve.parent,
                wctx.resolve.arguments,
            )
        {
            return ResolveFuture::ready_value(Ok(intro_val));
        }
        if let Some(resolver) = self.resolver {
            return resolver.resolve(wctx.resolve);
        }
        // A field path starts at a root object field (never an index), so
        // `path.len() == 1` iff `field_depth == 1`.
        let local_tree =
            RootFieldLocal::for_default_field(self.root_field_local, self.field_name, || {
                wctx.resolve.path.len()
            });
        ResolveFuture::Ready(
            crate::resolver::default_field_resolver(wctx.resolve.parent, self.field_name)
                .map(|v| ResolvedValue::with_local_updates(v, local_tree)),
        )
    }

    fn resolve_with_parent<'b>(
        &'b mut self,
        wctx: FieldWrapContext<'b>,
        parent: Value,
    ) -> ResolveFuture<'b> {
        if self.is_introspection
            && let Some(intro_val) = resolve_introspection_field(
                wctx.resolve.schema,
                &wctx.resolve.parent_type.name,
                self.field_name,
                &parent,
                wctx.resolve.arguments,
            )
        {
            return ResolveFuture::ready_value(Ok(intro_val));
        }
        if let Some(resolver) = self.resolver {
            let rctx = wctx.resolve.reborrow_with_parent(&parent);
            if let Some(fut) = resolver.resolve_detached_borrowed(rctx) {
                return fut;
            }
            return ResolveFuture::Pending(Box::pin(async move {
                let parent = parent;
                let rctx = wctx.resolve.reborrow_with_parent(&parent);
                resolver.resolve(rctx).await
            }));
        }
        let local_tree =
            RootFieldLocal::for_default_field(self.root_field_local, self.field_name, || {
                wctx.resolve.path.len()
            });
        ResolveFuture::Ready(
            crate::resolver::default_field_resolver_owned(parent, self.field_name)
                .map(|v| ResolvedValue::with_local_updates(v, local_tree)),
        )
    }
}

/// Explicit slot target for a pending wrapped field, replacing the
/// `DISCARDED_SLOT = usize::MAX` sentinel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ResultSlot {
    /// Reserved slot index inside the owning object's `OrderedMap`.
    Active(usize),
    /// Owning object already bubbled a non-null error; ignore any value
    /// produced when this pending field finishes.
    Discarded,
}

/// Explicit path-slice location for a pending field in
/// [`finish_wrapped_list_async_tail`], replacing the `usize::MAX` sentinel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ListFieldPath {
    /// Borrows [`FirstPendingListField::first_sync_path_slice`].
    FirstSync,
    /// Index into the tail's `flat_paths` buffer (`idx * stride..`).
    TailFlat(usize),
}

/// Explicit object accumulator for wrapped execution: once any non-null field
/// bubbles, transitions monotonically to `Bubbled` (dropping the map
/// immediately) and every subsequent slot reservation yields
/// [`ResultSlot::Discarded`].
enum ObjectResult {
    Building(OrderedMap<String, Value>),
    Bubbled,
}

impl ObjectResult {
    #[inline]
    fn with_capacity(cap: usize) -> Self {
        Self::Building(OrderedMap::with_capacity(cap))
    }

    #[inline]
    fn push_value(&mut self, name: &str, val: Value) {
        if let Self::Building(map) = self {
            map.push_unique(name.to_owned(), val);
        }
    }

    #[inline]
    fn reserve_slot(&mut self, name: &str) -> ResultSlot {
        match self {
            Self::Building(map) => {
                let s = map.len();
                map.push_unique(name.to_owned(), Value::Null);
                ResultSlot::Active(s)
            }
            Self::Bubbled => ResultSlot::Discarded,
        }
    }

    #[inline]
    fn set_slot(&mut self, slot: ResultSlot, val: Value) {
        if let (Self::Building(map), ResultSlot::Active(slot_idx)) = (self, slot) {
            map.set_value_at(slot_idx, val);
        }
    }

    #[inline]
    fn bubble(&mut self) {
        *self = Self::Bubbled;
    }

    #[inline]
    fn into_object_result(self) -> Result<Value, NullBubble> {
        match self {
            Self::Building(map) => Ok(Value::Object(map)),
            Self::Bubbled => Err(NullBubble),
        }
    }

    #[inline]
    fn into_list_item(self, item_non_null: bool, list_bubbled: &mut bool) -> Value {
        match self {
            Self::Building(map) => Value::Object(map),
            Self::Bubbled => {
                if item_non_null {
                    *list_bubbled = true;
                }
                Value::Null
            }
        }
    }
}

/// Explicit phase of wrapped object-list execution
/// ([`execute_list_objects_wrapped`] + [`finish_wrapped_list_async_tail`]),
/// pinned row-for-row to `WrappedListTransition` in `spec/WrappedField.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WrappedListPhase {
    /// Scanning items and fields synchronously with reusable per-field buffers.
    SyncScan,
    /// First async field suspended; scanning remaining items and fields into
    /// tail buffers and `pending_resolves`.
    AsyncTail,
    /// Polling queued `pending_resolves` (and initial `pending_comps`).
    Polling,
    /// Completing pending resolved values and any follow-up `pending_comps`.
    Completing,
    /// List execution completed cleanly (`Ok(Value::List)` or `Err(NullBubble)`).
    Done,
    /// Cooperative cancellation (`ctx.is_cancelled()`) aborted execution early.
    Cancelled,
}

/// Event driving [`wrapped_list_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WrappedListEvent {
    /// Cooperative cancellation check observed `ctx.is_cancelled() == true`.
    Cancel,
    /// One field resolved synchronously (`FieldLayerStep::Ready` or bypass default).
    FieldReady,
    /// One field suspended (`FieldLayerStep::Pending`).
    FieldPending,
    /// All items and fields have been scanned.
    ScanExhausted,
    /// `poll_resolves_and_comps` completed all queued resolves and initial comps.
    PollFinished,
    /// Pending completions finished (or none were queued).
    CompsFinished,
}

/// Action returned by [`wrapped_list_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WrappedListAction {
    /// Keep scanning fields/items in the current phase.
    Continue,
    /// Hand off from `SyncScan` to `finish_wrapped_list_async_tail`.
    EnterAsyncTail,
    /// Enqueue a pending field during `AsyncTail` and continue scanning.
    QueuePending,
    /// Await `poll_resolves_and_comps`.
    StartPolling,
    /// Run pending value / child completions.
    StartCompleting,
    /// Return the finished list result.
    Finish,
    /// Return `Err(NullBubble)` immediately without starting further work.
    AbortCancelled,
    /// Event not valid in this phase.
    Invalid,
}

/// Pure transition table of wrapped object-list execution (`spec/WrappedField.tla`).
///
/// Pinned on all 36 `(WrappedListPhase, WrappedListEvent)` pairs by
/// `executor::wrapped::tests::wrapped_list_transition_agrees_with_spec_on_every_pair`.
#[deny(clippy::wildcard_enum_match_arm)]
#[inline]
pub(crate) const fn wrapped_list_transition(
    phase: WrappedListPhase,
    event: WrappedListEvent,
) -> (WrappedListPhase, WrappedListAction) {
    use WrappedListAction as A;
    use WrappedListEvent as E;
    use WrappedListPhase as P;
    match phase {
        P::SyncScan => match event {
            E::Cancel => (P::Cancelled, A::AbortCancelled),
            E::FieldReady => (P::SyncScan, A::Continue),
            E::FieldPending => (P::AsyncTail, A::EnterAsyncTail),
            E::ScanExhausted => (P::Completing, A::StartCompleting),
            E::PollFinished | E::CompsFinished => (P::SyncScan, A::Invalid),
        },
        P::AsyncTail => match event {
            E::Cancel => (P::Cancelled, A::AbortCancelled),
            E::FieldReady => (P::AsyncTail, A::Continue),
            E::FieldPending => (P::AsyncTail, A::QueuePending),
            E::ScanExhausted => (P::Polling, A::StartPolling),
            E::PollFinished | E::CompsFinished => (P::AsyncTail, A::Invalid),
        },
        P::Polling => match event {
            E::Cancel => (P::Cancelled, A::AbortCancelled),
            E::PollFinished => (P::Completing, A::StartCompleting),
            E::FieldReady | E::FieldPending | E::ScanExhausted | E::CompsFinished => {
                (P::Polling, A::Invalid)
            }
        },
        P::Completing => match event {
            E::Cancel => (P::Cancelled, A::AbortCancelled),
            E::CompsFinished => (P::Done, A::Finish),
            E::FieldReady | E::FieldPending | E::ScanExhausted | E::PollFinished => {
                (P::Completing, A::Invalid)
            }
        },
        P::Done => match event {
            E::Cancel
            | E::FieldReady
            | E::FieldPending
            | E::ScanExhausted
            | E::PollFinished
            | E::CompsFinished => (P::Done, A::Invalid),
        },
        P::Cancelled => match event {
            E::Cancel
            | E::FieldReady
            | E::FieldPending
            | E::ScanExhausted
            | E::PollFinished
            | E::CompsFinished => (P::Cancelled, A::Invalid),
        },
    }
}

/// Explicit lifecycle phase of one pending wrapped sibling's deferred
/// `on_field_end` callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SiblingEndPhase {
    /// No `on_field_start` callback ran for this sibling in this layer.
    NoCallbacks,
    /// `on_field_start` ran; awaiting this sibling's wrapped future to resolve.
    AwaitingResolve,
    /// Terminal: `on_field_end` already fired once on resolution, or the
    /// sibling was cancelled/dropped before resolving.
    Ended,
}

/// Event driving [`sibling_end_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SiblingEndEvent {
    /// This sibling's wrapped future returned `Poll::Ready`.
    Resolved,
    /// The batch was cancelled or dropped mid-`.await` before resolution.
    Cancelled,
}

/// Action prescribed by [`sibling_end_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SiblingEndAction {
    /// Consume `PendingFieldEnd` and invoke `DeferredFieldEnds::finish`.
    FireEnd,
    /// Drop any pending `PendingFieldEnd` without invoking `on_field_end`.
    Discard,
    /// No action (no callbacks registered, or already ended).
    Noop,
}

/// Pure transition table for one pending sibling's deferred `on_field_end`.
///
/// Guarantees at-most-once `FireEnd`: duplicate `Resolved` events, `Resolved`
/// after `Cancelled`, and `Cancelled` after `Resolved` all transition to
/// `Noop`.
#[deny(clippy::wildcard_enum_match_arm)]
#[inline]
pub(crate) const fn sibling_end_transition(
    phase: SiblingEndPhase,
    event: SiblingEndEvent,
) -> (SiblingEndPhase, SiblingEndAction) {
    use SiblingEndAction as A;
    use SiblingEndEvent as E;
    use SiblingEndPhase as P;
    match phase {
        P::NoCallbacks => match event {
            E::Resolved | E::Cancelled => (P::NoCallbacks, A::Noop),
        },
        P::AwaitingResolve => match event {
            E::Resolved => (P::Ended, A::FireEnd),
            E::Cancelled => (P::Ended, A::Discard),
        },
        P::Ended => match event {
            E::Resolved | E::Cancelled => (P::Ended, A::Noop),
        },
    }
}

/// A wrapped field's deferred `on_field_end` hooks with what they report,
/// copied out of its [`WrappedFieldEntry`] (whose `base` the pending resolver
/// borrows) so they can run as soon as the field's resolver completes.
struct PendingFieldEnd<'a> {
    ends: DeferredFieldEnds,
    location: Option<SourceLocation>,
    field_def: &'a FieldDef,
    response_name: &'a str,
    has_custom_resolver: bool,
}

/// Per-sibling deferred `on_field_end` state: owns [`PendingFieldEnd`] only
/// while in [`Self::AwaitingResolve`].
enum SiblingEndState<'a> {
    NoCallbacks,
    AwaitingResolve(PendingFieldEnd<'a>),
    Ended,
}

impl<'a> SiblingEndState<'a> {
    #[inline]
    const fn phase(&self) -> SiblingEndPhase {
        match self {
            Self::NoCallbacks => SiblingEndPhase::NoCallbacks,
            Self::AwaitingResolve(_) => SiblingEndPhase::AwaitingResolve,
            Self::Ended => SiblingEndPhase::Ended,
        }
    }

    #[inline]
    fn take_on_resolve(&mut self) -> Option<PendingFieldEnd<'a>> {
        let (next_phase, action) = sibling_end_transition(self.phase(), SiblingEndEvent::Resolved);
        match action {
            SiblingEndAction::FireEnd => {
                debug_assert_eq!(next_phase, SiblingEndPhase::Ended);
                match std::mem::replace(self, Self::Ended) {
                    Self::AwaitingResolve(end) => Some(end),
                    Self::NoCallbacks | Self::Ended => {
                        unreachable!("FireEnd only valid from AwaitingResolve")
                    }
                }
            }
            SiblingEndAction::Noop | SiblingEndAction::Discard => None,
        }
    }

    #[inline]
    fn cancel(&mut self) {
        let (next_phase, action) = sibling_end_transition(self.phase(), SiblingEndEvent::Cancelled);
        match action {
            SiblingEndAction::Discard => {
                debug_assert_eq!(next_phase, SiblingEndPhase::Ended);
                *self = Self::Ended;
            }
            SiblingEndAction::Noop | SiblingEndAction::FireEnd => {}
        }
    }
}

/// Batch container for pending sibling `on_field_end` states.
///
/// Stays [`Self::None`] with zero heap allocation when no sibling has deferred
/// callbacks (including the `has_field_callbacks() == false` fast path).
enum PendingFieldEnds<'a> {
    None,
    Tracked(Vec<SiblingEndState<'a>>),
}

impl<'a> PendingFieldEnds<'a> {
    #[inline]
    const fn new() -> Self {
        Self::None
    }

    #[inline]
    fn push(&mut self, pending_idx: usize, end: Option<PendingFieldEnd<'a>>) {
        match (self, end) {
            (Self::None, None) => {}
            (this @ Self::None, Some(end)) => {
                let mut v = Vec::with_capacity(pending_idx + 1);
                v.resize_with(pending_idx, || SiblingEndState::NoCallbacks);
                v.push(SiblingEndState::AwaitingResolve(end));
                *this = Self::Tracked(v);
            }
            (Self::Tracked(v), None) => {
                debug_assert_eq!(v.len(), pending_idx);
                v.push(SiblingEndState::NoCallbacks);
            }
            (Self::Tracked(v), Some(end)) => {
                debug_assert_eq!(v.len(), pending_idx);
                v.push(SiblingEndState::AwaitingResolve(end));
            }
        }
    }

    #[inline]
    fn take_on_resolve(&mut self, idx: usize) -> Option<PendingFieldEnd<'a>> {
        match self {
            Self::None => None,
            Self::Tracked(v) => v[idx].take_on_resolve(),
        }
    }

    #[inline]
    fn cancel_all(&mut self) {
        if let Self::Tracked(v) = self {
            for state in v {
                state.cancel();
            }
        }
    }

    #[inline]
    fn all_finished(&self) -> bool {
        match self {
            Self::None => true,
            Self::Tracked(v) => v
                .iter()
                .all(|s| !matches!(s, SiblingEndState::AwaitingResolve(_))),
        }
    }
}

struct WrappedFieldEntry<'a> {
    response_name: &'a str,
    field_name: &'a str,
    nodes: FieldNodes<'a>,
    field_def: Option<&'a FieldDef>,
    named_return_type: Option<&'a TypeDef>,
    leaf_kind: LeafKind<'a>,
    child_selection: Option<Arc<CompiledSelection<'a>>>,
    location: Option<SourceLocation>,
    base: WrappedFieldBase<'a>,
}

type CoercedFieldArgs = Option<Result<OrderedMap<String, Value>, GraphQLError>>;

/// Borrowed target metadata passed into [`complete_wrapped_field_result`].
#[derive(Clone, Copy)]
struct WrappedFieldTarget<'a, 'b> {
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    field_name: &'a str,
    nodes: &'b FieldNodes<'a>,
    named_return_type: Option<&'a TypeDef>,
    leaf_kind: LeafKind<'a>,
    precompiled_children: Option<&'b CompiledSelection<'a>>,
    location: Option<SourceLocation>,
}

/// Borrowed list-field descriptor passed into [`execute_list_objects_wrapped`].
#[derive(Clone, Copy)]
pub(super) struct WrappedListMeta<'a> {
    pub(super) item_obj: &'a ObjectType,
    pub(super) item_non_null: bool,
    pub(super) parent_type_name: &'a str,
    pub(super) field_name: &'a str,
    pub(super) field_span: ast::Span,
}

/// Borrowed inputs for [`execute_field_wrapped`].
pub(super) struct WrappedFieldCall<'a, 'b> {
    pub(super) parent_type: &'a ObjectType,
    pub(super) parent_value: &'b Value,
    pub(super) cf: &'b CollectedField<'a>,
    pub(super) field_def: &'a FieldDef,
    pub(super) arguments: OrderedMap<String, Value>,
    pub(super) path: &'b ExecPath<'b, 'b, 'a>,
    pub(super) local: &'b LocalContext,
}

fn push_borrowed_path(dst: &mut Vec<PathSegment>, segs: &[BorrowedPathSeg<'_>]) {
    for &seg in segs {
        match seg {
            BorrowedPathSeg::Field(name) => dst.push(PathSegment::Field(name.to_owned())),
            BorrowedPathSeg::Index(idx) => dst.push(PathSegment::Index(idx)),
        }
    }
}

fn coerce_args_for_fields<'a, T>(
    ctx: &'a ExecCtx<'a>,
    items: &[T],
    any_args: bool,
    mut field_info: impl FnMut(&T) -> (Option<&'a FieldDef>, &'a ast::Field),
) -> Option<Vec<CoercedFieldArgs>> {
    if !any_args {
        return None;
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let (field_def, field_node) = field_info(item);
        let Some(field_def) = field_def else {
            out.push(None);
            continue;
        };
        if field_def.arguments.is_empty() {
            out.push(None);
            continue;
        }
        match coerce_argument_values(
            ctx.schema,
            &field_def.arguments,
            &field_node.arguments,
            ctx.variables,
            ctx.source,
        ) {
            Ok(args) => out.push(Some(Ok(args))),
            Err(err) => out.push(Some(Err(*err))),
        }
    }
    Some(out)
}

#[derive(Clone, Copy)]
struct CoercedArgSite<'a> {
    field_def: &'a FieldDef,
    response_name: &'a str,
    location: Option<SourceLocation>,
    idx: usize,
}

#[inline]
fn resolve_coerced_args<'r>(
    ctx: &ExecCtx<'_>,
    site: CoercedArgSite<'_>,
    field_path_slice: &[PathSegment],
    coerced_args: Option<&'r [CoercedFieldArgs]>,
    empty_args: &'r OrderedMap<String, Value>,
    result: &mut ObjectResult,
) -> Option<&'r OrderedMap<String, Value>> {
    if site.field_def.arguments.is_empty() {
        return Some(empty_args);
    }
    let Some(Some(res)) = coerced_args.and_then(|v| v.get(site.idx)) else {
        return Some(empty_args);
    };
    match res {
        Ok(args) => Some(args),
        Err(err_template) => {
            let mut err = err_template.clone();
            err.path = field_path_slice.to_vec();
            if err.locations.is_empty()
                && let Some(loc) = site.location
            {
                err.locations.push(loc);
            }
            ctx.push_error(err);
            if site.field_def.ty.is_non_null() {
                result.bubble();
            } else {
                result.push_value(site.response_name, Value::Null);
            }
            None
        }
    }
}

/// Explicit phase of [`poll_resolves_and_comps`] when both pending sibling
/// resolves and already-started child completions are in flight together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResolvesAndCompsPhase {
    Both,
    OnlyComps,
    OnlyResolves,
    Done,
}

/// Poll outcome event for [`resolves_and_comps_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResolvesAndCompsEvent {
    BothReady,
    ResolvesReady,
    CompsReady,
    StillPending,
}

/// Pure transition table for [`poll_resolves_and_comps`].
#[deny(clippy::wildcard_enum_match_arm)]
#[inline]
pub(crate) const fn resolves_and_comps_transition(
    phase: ResolvesAndCompsPhase,
    event: ResolvesAndCompsEvent,
) -> Option<ResolvesAndCompsPhase> {
    use ResolvesAndCompsEvent as E;
    use ResolvesAndCompsPhase as P;
    match phase {
        P::Both => match event {
            E::BothReady => Some(P::Done),
            E::ResolvesReady => Some(P::OnlyComps),
            E::CompsReady => Some(P::OnlyResolves),
            E::StillPending => Some(P::Both),
        },
        P::OnlyComps => match event {
            E::CompsReady => Some(P::Done),
            E::StillPending => Some(P::OnlyComps),
            E::BothReady | E::ResolvesReady => None,
        },
        P::OnlyResolves => match event {
            E::ResolvesReady => Some(P::Done),
            E::StillPending => Some(P::OnlyResolves),
            E::BothReady | E::CompsReady => None,
        },
        P::Done => match event {
            E::BothReady | E::ResolvesReady | E::CompsReady | E::StillPending => None,
        },
    }
}

type ResolveJoin<'a> = JoinAll<dyn std::future::Future<Output = ResolvedFieldResult> + Send + 'a>;
type CompJoin<'a> = JoinAll<dyn std::future::Future<Output = FieldOutcome> + Send + 'a>;

enum ResolvesAndCompsState<'r, 'c> {
    Both {
        resolves: ResolveJoin<'r>,
        comps: CompJoin<'c>,
    },
    OnlyComps {
        resolved: Vec<ResolvedFieldResult>,
        comps: CompJoin<'c>,
    },
    OnlyResolves {
        resolves: ResolveJoin<'r>,
        comp_outcomes: Vec<FieldOutcome>,
    },
    Done,
}

impl ResolvesAndCompsState<'_, '_> {
    fn poll_step(
        &mut self,
        cx: &mut std::task::Context<'_>,
        end_field: &mut impl FnMut(usize, &ResolvedFieldResult),
    ) -> std::task::Poll<(Vec<ResolvedFieldResult>, Option<Vec<FieldOutcome>>)> {
        // Move active joins out before polling so an unwind leaves `Done` and
        // drops both batches cleanly.
        match std::mem::replace(self, Self::Done) {
            Self::Both {
                mut resolves,
                mut comps,
            } => {
                let res_poll = resolves.poll_with(cx, &mut *end_field);
                let comp_poll = std::pin::Pin::new(&mut comps).poll(cx);
                match (res_poll, comp_poll) {
                    (std::task::Poll::Ready(res), std::task::Poll::Ready(comp)) => {
                        debug_assert_eq!(
                            resolves_and_comps_transition(
                                ResolvesAndCompsPhase::Both,
                                ResolvesAndCompsEvent::BothReady
                            ),
                            Some(ResolvesAndCompsPhase::Done)
                        );
                        std::task::Poll::Ready((res, Some(comp)))
                    }
                    (std::task::Poll::Ready(resolved), std::task::Poll::Pending) => {
                        debug_assert_eq!(
                            resolves_and_comps_transition(
                                ResolvesAndCompsPhase::Both,
                                ResolvesAndCompsEvent::ResolvesReady
                            ),
                            Some(ResolvesAndCompsPhase::OnlyComps)
                        );
                        *self = Self::OnlyComps { resolved, comps };
                        std::task::Poll::Pending
                    }
                    (std::task::Poll::Pending, std::task::Poll::Ready(comp_outcomes)) => {
                        debug_assert_eq!(
                            resolves_and_comps_transition(
                                ResolvesAndCompsPhase::Both,
                                ResolvesAndCompsEvent::CompsReady
                            ),
                            Some(ResolvesAndCompsPhase::OnlyResolves)
                        );
                        *self = Self::OnlyResolves {
                            resolves,
                            comp_outcomes,
                        };
                        std::task::Poll::Pending
                    }
                    (std::task::Poll::Pending, std::task::Poll::Pending) => {
                        debug_assert_eq!(
                            resolves_and_comps_transition(
                                ResolvesAndCompsPhase::Both,
                                ResolvesAndCompsEvent::StillPending
                            ),
                            Some(ResolvesAndCompsPhase::Both)
                        );
                        *self = Self::Both { resolves, comps };
                        std::task::Poll::Pending
                    }
                }
            }
            Self::OnlyComps {
                resolved,
                mut comps,
            } => match std::pin::Pin::new(&mut comps).poll(cx) {
                std::task::Poll::Ready(comp) => {
                    debug_assert_eq!(
                        resolves_and_comps_transition(
                            ResolvesAndCompsPhase::OnlyComps,
                            ResolvesAndCompsEvent::CompsReady
                        ),
                        Some(ResolvesAndCompsPhase::Done)
                    );
                    std::task::Poll::Ready((resolved, Some(comp)))
                }
                std::task::Poll::Pending => {
                    *self = Self::OnlyComps { resolved, comps };
                    std::task::Poll::Pending
                }
            },
            Self::OnlyResolves {
                mut resolves,
                comp_outcomes,
            } => match resolves.poll_with(cx, &mut *end_field) {
                std::task::Poll::Ready(res) => {
                    debug_assert_eq!(
                        resolves_and_comps_transition(
                            ResolvesAndCompsPhase::OnlyResolves,
                            ResolvesAndCompsEvent::ResolvesReady
                        ),
                        Some(ResolvesAndCompsPhase::Done)
                    );
                    std::task::Poll::Ready((res, Some(comp_outcomes)))
                }
                std::task::Poll::Pending => {
                    *self = Self::OnlyResolves {
                        resolves,
                        comp_outcomes,
                    };
                    std::task::Poll::Pending
                }
            },
            Self::Done => panic!("poll_resolves_and_comps polled after completion"),
        }
    }
}

/// Poll pending sibling resolves (firing `end_field` as each finishes) and any
/// already-started child completions concurrently so `DataLoader` waves batch
/// across both.
async fn poll_resolves_and_comps(
    pending_resolves: Vec<BoxFuture<'_, ResolvedFieldResult>>,
    pending_comps: Vec<BoxFuture<'_, FieldOutcome>>,
    mut end_field: impl FnMut(usize, &ResolvedFieldResult),
) -> (Vec<ResolvedFieldResult>, Option<Vec<FieldOutcome>>) {
    if pending_resolves.is_empty() {
        if pending_comps.is_empty() {
            return (Vec::new(), None);
        }
        return (Vec::new(), Some(JoinAll::new(pending_comps).await));
    }
    if pending_comps.is_empty() {
        let mut res_join = JoinAll::new(pending_resolves);
        let res = std::future::poll_fn(|cx| res_join.poll_with(cx, &mut end_field)).await;
        return (res, None);
    }

    let mut state = ResolvesAndCompsState::Both {
        resolves: JoinAll::new(pending_resolves),
        comps: JoinAll::new(pending_comps),
    };
    std::future::poll_fn(|cx| state.poll_step(cx, &mut end_field)).await
}

#[inline]
fn apply_object_comp_outcomes(
    result: &mut ObjectResult,
    slots: Vec<ResultSlot>,
    outcomes: Vec<FieldOutcome>,
) {
    for (slot, outcome) in slots.into_iter().zip(outcomes) {
        match outcome {
            FieldOutcome::Value(val) => result.set_slot(slot, val),
            FieldOutcome::Omit => {}
            FieldOutcome::NullBubble => result.bubble(),
        }
    }
}

fn build_wrapped_object_entries<'a>(
    ctx: &'a ExecCtx<'a>,
    collected: &[CollectedField<'a>],
    parent_borrowed: &[BorrowedPathSeg<'a>],
) -> (Vec<PathSegment>, Vec<WrappedFieldEntry<'a>>, usize, bool) {
    let stride = parent_borrowed.len() + 1;
    let n = collected.len();
    let mut flat_paths = Vec::with_capacity(n * stride);
    let mut entries = Vec::with_capacity(n);
    let mut any_args = false;
    for cf in collected {
        push_borrowed_path(&mut flat_paths, parent_borrowed);
        flat_paths.push(PathSegment::Field(cf.response_name.to_owned()));
        if cf.field_def.is_some_and(|fd| !fd.arguments.is_empty()) {
            any_args = true;
        }
        entries.push(WrappedFieldEntry {
            response_name: cf.response_name,
            field_name: cf.field_name,
            nodes: cf.nodes.clone_ref(),
            field_def: cf.field_def,
            named_return_type: cf.named_return_type,
            leaf_kind: cf.leaf_kind,
            child_selection: cf.child_selection.clone(),
            location: ctx.location(cf.nodes.first().span),
            base: WrappedFieldBase {
                field_name: cf.field_name,
                is_introspection: cf.is_introspection,
                resolver: cf.resolver,
                root_field_local: ctx.root_field_local,
            },
        });
    }
    (flat_paths, entries, stride, any_args)
}

type PendingObjectResolveMeta = (ResultSlot, usize);
type ResolvedFieldResult = Result<ResolvedValue, crate::error::FieldError>;

struct WrappedObjectState<'a, 'b> {
    result: &'b mut ObjectResult,
    pending_comp_slots: &'b mut Vec<ResultSlot>,
    pending_comps: &'b mut Vec<BoxFuture<'a, FieldOutcome>>,
}

fn complete_wrapped_object_pending<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    saved_parent_path: &SavedPath<'a>,
    owned_local: &LocalContext,
    entries: &[WrappedFieldEntry<'a>],
    pending: (Vec<PendingObjectResolveMeta>, Vec<ResolvedFieldResult>),
    state: &mut WrappedObjectState<'a, '_>,
) -> Result<(), NullBubble> {
    let (pending_resolve_meta, resolved_vals) = pending;
    for ((slot, idx), res) in pending_resolve_meta.into_iter().zip(resolved_vals) {
        if ctx.is_cancelled() {
            return Err(NullBubble);
        }
        let entry = &entries[idx];
        let field_def = entry.field_def.expect("checked above");
        match res {
            Ok(rv)
                if !matches!(entry.leaf_kind, LeafKind::NotLeaf)
                    && is_valid_leaf_fast(entry.leaf_kind, &rv.value) =>
            {
                state.result.set_slot(slot, rv.value);
            }
            res => {
                let parent_node = PathNode::Saved(saved_parent_path.as_slice());
                let mut field_path =
                    ExecPath::Lazy(PathNode::Field(&parent_node, entry.response_name));
                let target = WrappedFieldTarget {
                    parent_type: object_type,
                    field_def,
                    field_name: entry.field_name,
                    nodes: &entry.nodes,
                    named_return_type: entry.named_return_type,
                    leaf_kind: entry.leaf_kind,
                    precompiled_children: entry.child_selection.as_deref(),
                    location: entry.location,
                };
                match complete_wrapped_field_result(ctx, target, &mut field_path, owned_local, res)
                {
                    StepResult::Ready(FieldOutcome::Value(val)) => {
                        state.result.set_slot(slot, val);
                    }
                    StepResult::Ready(FieldOutcome::Omit) => {}
                    StepResult::Ready(FieldOutcome::NullBubble) => state.result.bubble(),
                    StepResult::Pending(fut) => {
                        state.pending_comp_slots.push(slot);
                        state.pending_comps.push(fut);
                    }
                }
            }
        }
    }
    Ok(())
}

/// Object-level field-wrapper execution path for concurrent selection sets:
/// moves/clones `parent_value` once per object (never per field), packs all
/// sibling field paths into one flat buffer, and completes synchronous
/// `FieldWrapper` + resolver results inline without per-field `Box::pin` or
/// `JoinAll`, while still driving async sibling resolvers and child
/// completions concurrently.
#[cold]
#[inline(never)]
#[expect(clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_wrapped<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    collected: &[CollectedField<'a>],
    path: &ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let parent_val = match parent_value {
        ValueInput::Owned(v) => v,
        ValueInput::Borrowed(v) => v.clone(),
    };
    let owned_local = local.clone();
    let saved_parent_path = path.to_saved();
    let n = collected.len();
    let (flat_paths, mut entries, stride, any_args) =
        build_wrapped_object_entries(ctx, collected, saved_parent_path.as_slice());

    StepResult::Pending(Box::pin(async move {
        let coerced_args =
            coerce_args_for_fields(ctx, &entries, any_args, |e| (e.field_def, e.nodes.first()));

        let empty_args = EMPTY_ARGS;
        let mut result = ObjectResult::with_capacity(n);
        let mut pending_comp_slots: Vec<ResultSlot> = Vec::new();
        let mut pending_comps: Vec<BoxFuture<'a, FieldOutcome>> = Vec::new();
        let mut pending_resolve_meta: Vec<PendingObjectResolveMeta> = Vec::new();
        let mut pending_ends = PendingFieldEnds::new();

        let resolved_vals = {
            let mut pending_resolves: Vec<
                BoxFuture<'_, Result<ResolvedValue, crate::error::FieldError>>,
            > = Vec::new();

            for (idx, entry) in entries.iter_mut().enumerate() {
                if ctx.is_cancelled() {
                    return Err(NullBubble);
                }
                let Some(field_def) = entry.field_def else {
                    continue;
                };
                let field_path_slice = &flat_paths[idx * stride..(idx + 1) * stride];
                let Some(arguments) = resolve_coerced_args(
                    ctx,
                    CoercedArgSite {
                        field_def,
                        response_name: entry.response_name,
                        location: entry.location,
                        idx,
                    },
                    field_path_slice,
                    coerced_args.as_deref(),
                    &empty_args,
                    &mut result,
                ) else {
                    continue;
                };
                let rctx = ResolveContext {
                    schema: ctx.schema,
                    parent: &parent_val,
                    parent_type: object_type,
                    field_def,
                    field_node: entry.nodes.first(),
                    field_nodes: entry.nodes.as_slice(),
                    arguments,
                    variables: ctx.variables,
                    path: field_path_slice,
                    data: ctx.data,
                    local_context: &owned_local,
                    operation: ctx.operation,
                    fragments: ctx.fragments,
                    errors: &ctx.errors,
                    response_headers: &ctx.response_headers,
                };
                let has_custom_resolver = entry.base.resolver.is_some();
                let wrap_ctx = FieldWrapContext {
                    execution_id: ctx.execution_id,
                    response_name: entry.response_name,
                    has_custom_resolver,
                    resolve: rctx,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                match run_field_layer_root(
                    ctx.instrumentations,
                    ctx.request_states,
                    ctx.field_mask,
                    ctx.field_cb_mask,
                    entry.location,
                    wrap_ctx,
                    &mut entry.base,
                ) {
                    FieldLayerStep::Ready(Ok(rv))
                        if !matches!(entry.leaf_kind, LeafKind::NotLeaf)
                            && is_valid_leaf_fast(entry.leaf_kind, &rv.value) =>
                    {
                        result.push_value(entry.response_name, rv.value);
                    }
                    FieldLayerStep::Ready(res) => {
                        let parent_node = PathNode::Saved(saved_parent_path.as_slice());
                        let mut field_path =
                            ExecPath::Lazy(PathNode::Field(&parent_node, entry.response_name));
                        let target = WrappedFieldTarget {
                            parent_type: object_type,
                            field_def,
                            field_name: entry.field_name,
                            nodes: &entry.nodes,
                            named_return_type: entry.named_return_type,
                            leaf_kind: entry.leaf_kind,
                            precompiled_children: entry.child_selection.as_deref(),
                            location: entry.location,
                        };
                        match complete_wrapped_field_result(
                            ctx,
                            target,
                            &mut field_path,
                            &owned_local,
                            res,
                        ) {
                            StepResult::Ready(FieldOutcome::Value(val)) => {
                                result.push_value(entry.response_name, val);
                            }
                            StepResult::Ready(FieldOutcome::Omit) => {}
                            StepResult::Ready(FieldOutcome::NullBubble) => result.bubble(),
                            StepResult::Pending(fut) => {
                                let slot = result.reserve_slot(entry.response_name);
                                pending_comp_slots.push(slot);
                                pending_comps.push(fut);
                            }
                        }
                    }
                    FieldLayerStep::Pending { fut, deferred } => {
                        let slot = result.reserve_slot(entry.response_name);
                        let end = deferred.map(|ends| PendingFieldEnd {
                            ends,
                            location: entry.location,
                            field_def,
                            response_name: entry.response_name,
                            has_custom_resolver,
                        });
                        let pending_idx = pending_resolve_meta.len();
                        pending_ends.push(pending_idx, end);
                        pending_resolve_meta.push((slot, idx));
                        pending_resolves.push(fut);
                    }
                }
            }

            if pending_resolves.is_empty() {
                Vec::new()
            } else {
                if ctx.is_cancelled() {
                    pending_ends.cancel_all();
                    return Err(NullBubble);
                }
                // Each field's deferred `on_field_end` runs in the poll that
                // completes that field's resolver: a field's end is observed when
                // it completes, not when its slowest sibling does
                // (tests/hooks/field_end_states.rs).
                let end_field =
                    |i: usize, res: &Result<ResolvedValue, crate::error::FieldError>| {
                        if let Some(end) = pending_ends.take_on_resolve(i) {
                            let (_, idx) = pending_resolve_meta[i];
                            let field_path_slice = &flat_paths[idx * stride..(idx + 1) * stride];
                            end.ends.finish(
                                ctx.instrumentations,
                                ctx.request_states,
                                ctx.field_cb_mask,
                                end.location,
                                ctx.execution_id,
                                object_type,
                                end.field_def,
                                end.response_name,
                                end.has_custom_resolver,
                                field_path_slice,
                                ctx.data,
                                &owned_local,
                                ctx.extensions,
                                res,
                            );
                        }
                    };
                let (resolved, comp_out) = poll_resolves_and_comps(
                    pending_resolves,
                    std::mem::take(&mut pending_comps),
                    end_field,
                )
                .await;
                debug_assert!(
                    pending_ends.all_finished(),
                    "every field end ran when its field completed"
                );
                if let Some(outcomes) = comp_out {
                    apply_object_comp_outcomes(
                        &mut result,
                        std::mem::take(&mut pending_comp_slots),
                        outcomes,
                    );
                }
                resolved
            }
        };

        complete_wrapped_object_pending(
            ctx,
            object_type,
            &saved_parent_path,
            &owned_local,
            &entries,
            (pending_resolve_meta, resolved_vals),
            &mut WrappedObjectState {
                result: &mut result,
                pending_comp_slots: &mut pending_comp_slots,
                pending_comps: &mut pending_comps,
            },
        )?;

        if !pending_comps.is_empty() {
            if ctx.is_cancelled() {
                return Err(NullBubble);
            }
            let outcomes = JoinAll::new(pending_comps).await;
            apply_object_comp_outcomes(&mut result, pending_comp_slots, outcomes);
        }

        result.into_object_result()
    }))
}

/// Field metadata shared across all elements of a list in
/// [`execute_list_objects_wrapped`], avoiding per-item copies of `CollectedField`.
struct WrappedFieldTemplate<'a> {
    response_name: &'a str,
    field_name: &'a str,
    nodes: FieldNodes<'a>,
    field_def: Option<&'a FieldDef>,
    named_return_type: Option<&'a TypeDef>,
    leaf_kind: LeafKind<'a>,
    child_selection: Option<Arc<CompiledSelection<'a>>>,
    location: Option<SourceLocation>,
    is_introspection: bool,
    resolver: Option<&'a Arc<dyn FieldResolver>>,
    /// `true` when this field needs no wrapper and no field callbacks, is a
    /// plain default property lookup with no arguments, and can be read
    /// directly from the parent object without entering `run_field_layer_root`.
    bypass_default: bool,
}

impl WrappedFieldTemplate<'_> {
    /// `true` when this field enters `run_field_layer_root` and therefore needs
    /// a path buffer and [`WrappedFieldBase`] entry.
    #[inline]
    const fn needs_wrapped_entry(&self) -> bool {
        self.field_def.is_some() && !self.bypass_default
    }
}

#[inline]
fn map_get_hinted<'m>(
    map: &'m OrderedMap<String, Value>,
    key: &str,
    hint: &mut usize,
) -> Option<&'m Value> {
    if let Some((k, v)) = map.get_index(*hint)
        && k.as_str() == key
    {
        return Some(v);
    }
    let (idx, v) = map.get_full(key)?;
    *hint = idx;
    Some(v)
}

/// Per-item accumulator passed to [`apply_wrapped_list_ready`] and
/// [`resolve_bypass_default_list_field`].
struct WrappedListItemAcc<'a, 'b> {
    item_idx: usize,
    item_local: &'b LocalContext,
    item_result: &'b mut ObjectResult,
    pending_comp_meta: &'b mut Vec<(usize, ResultSlot)>,
    pending_comps: &'b mut Vec<BoxFuture<'a, FieldOutcome>>,
}

#[inline]
fn apply_wrapped_list_ready<'a>(
    ctx: &'a ExecCtx<'a>,
    item_obj: &'a ObjectType,
    list_borrowed: &[BorrowedPathSeg<'a>],
    tpl: &WrappedFieldTemplate<'a>,
    field_def: &'a FieldDef,
    res: Result<ResolvedValue, crate::error::FieldError>,
    acc: &mut WrappedListItemAcc<'a, '_>,
) {
    if let Ok(rv) = &res
        && !matches!(tpl.leaf_kind, LeafKind::NotLeaf)
        && is_valid_leaf_fast(tpl.leaf_kind, &rv.value)
    {
        let Ok(rv) = res else { unreachable!() };
        acc.item_result.push_value(tpl.response_name, rv.value);
        return;
    }
    let list_node = PathNode::Saved(list_borrowed);
    let item_node = PathNode::Index(&list_node, acc.item_idx);
    let mut field_path = ExecPath::Lazy(PathNode::Field(&item_node, tpl.response_name));
    let target = WrappedFieldTarget {
        parent_type: item_obj,
        field_def,
        field_name: tpl.field_name,
        nodes: &tpl.nodes,
        named_return_type: tpl.named_return_type,
        leaf_kind: tpl.leaf_kind,
        precompiled_children: tpl.child_selection.as_deref(),
        location: tpl.location,
    };
    match complete_wrapped_field_result(ctx, target, &mut field_path, acc.item_local, res) {
        StepResult::Ready(FieldOutcome::Value(val)) => {
            acc.item_result.push_value(tpl.response_name, val);
        }
        StepResult::Ready(FieldOutcome::Omit) => {}
        StepResult::Ready(FieldOutcome::NullBubble) => {
            acc.item_result.bubble();
        }
        StepResult::Pending(fut) => {
            let slot = acc.item_result.reserve_slot(tpl.response_name);
            acc.pending_comp_meta.push((acc.item_idx, slot));
            acc.pending_comps.push(fut);
        }
    }
}

#[inline]
fn resolve_bypass_default_list_field<'a>(
    ctx: &'a ExecCtx<'a>,
    item_obj: &'a ObjectType,
    list_borrowed: &[BorrowedPathSeg<'a>],
    parent_val: &Value,
    tpl: &WrappedFieldTemplate<'a>,
    hint: &mut usize,
    acc: &mut WrappedListItemAcc<'a, '_>,
) {
    let field_def = tpl.field_def.expect("checked by caller");
    let raw_val = match parent_val {
        Value::Object(map) => map_get_hinted(map, tpl.field_name, hint)
            .cloned()
            .unwrap_or(Value::Null),
        Value::Typed(obj) => obj
            .field(tpl.field_name)
            .map_or(Value::Null, ObjectField::into_value),
        _ => Value::Null,
    };
    apply_wrapped_list_ready(
        ctx,
        item_obj,
        list_borrowed,
        tpl,
        field_def,
        Ok(ResolvedValue::new(raw_val)),
        acc,
    );
}

#[inline]
fn apply_list_comp_outcomes(
    out: &mut [Value],
    item_non_null: bool,
    list_bubbled: &mut bool,
    comp_meta: Vec<(usize, ResultSlot)>,
    outcomes: Vec<FieldOutcome>,
) {
    for ((item_idx, slot), outcome) in comp_meta.into_iter().zip(outcomes) {
        match outcome {
            FieldOutcome::Value(val) => {
                if let (ResultSlot::Active(slot_idx), Value::Object(map)) =
                    (slot, &mut out[item_idx])
                {
                    map.set_value_at(slot_idx, val);
                }
            }
            FieldOutcome::Omit => {}
            FieldOutcome::NullBubble => {
                out[item_idx] = Value::Null;
                if item_non_null {
                    *list_bubbled = true;
                }
            }
        }
    }
}

fn build_wrapped_field_templates<'a>(
    ctx: &'a ExecCtx<'a>,
    item_obj: &'a ObjectType,
    collected: &[CollectedField<'a>],
    field_depth: usize,
) -> (Vec<WrappedFieldTemplate<'a>>, bool) {
    let mut templates = Vec::with_capacity(collected.len());
    let mut any_args = false;
    for cf in collected {
        let has_args = cf.field_def.is_some_and(|fd| !fd.arguments.is_empty());
        if has_args {
            any_args = true;
        }
        let is_wrapped = cf.field_def.is_some_and(|fd| {
            any_wrapper_wraps_field(
                ctx.instrumentations,
                ctx.request_states,
                ctx.field_mask,
                item_obj,
                fd,
                cf.resolver.is_some(),
                field_depth,
            )
        });
        let bypass_default = !is_wrapped
            && !ctx.has_field_callbacks
            && cf.resolver.is_none()
            && !cf.is_introspection
            && !has_args;
        templates.push(WrappedFieldTemplate {
            response_name: cf.response_name,
            field_name: cf.field_name,
            nodes: cf.nodes.clone_ref(),
            field_def: cf.field_def,
            named_return_type: cf.named_return_type,
            leaf_kind: cf.leaf_kind,
            child_selection: cf.child_selection.clone(),
            location: ctx.location(cf.nodes.first().span),
            is_introspection: cf.is_introspection,
            resolver: cf.resolver,
            bypass_default,
        });
    }
    (templates, any_args)
}

fn build_remaining_list_buffers<'a>(
    ctx: &'a ExecCtx<'a>,
    templates: &[WrappedFieldTemplate<'a>],
    parent_items: &[Value],
    list_borrowed: &[BorrowedPathSeg<'a>],
    stride: usize,
    item_idx: usize,
    first_f_idx: usize,
) -> (Vec<PathSegment>, Vec<WrappedFieldBase<'a>>, usize) {
    let active_per_item = templates.iter().filter(|t| t.needs_wrapped_entry()).count();
    let rem_non_null = parent_items[item_idx + 1..]
        .iter()
        .filter(|v| !v.is_null())
        .count();
    let rem_this_item = templates[first_f_idx + 1..]
        .iter()
        .filter(|t| t.needs_wrapped_entry())
        .count();
    let rem_total = rem_this_item + rem_non_null * active_per_item;

    let mut flat_paths = Vec::with_capacity(rem_total * stride);
    let mut bases = Vec::with_capacity(rem_total);
    let push_entry = |flat_paths: &mut Vec<PathSegment>,
                      bases: &mut Vec<WrappedFieldBase<'a>>,
                      idx: usize,
                      t: &WrappedFieldTemplate<'a>| {
        push_borrowed_path(flat_paths, list_borrowed);
        flat_paths.push(PathSegment::Index(idx));
        flat_paths.push(PathSegment::Field(t.response_name.to_owned()));
        bases.push(WrappedFieldBase {
            field_name: t.field_name,
            is_introspection: t.is_introspection,
            resolver: t.resolver,
            root_field_local: ctx.root_field_local,
        });
    };
    for t in &templates[first_f_idx + 1..] {
        if t.needs_wrapped_entry() {
            push_entry(&mut flat_paths, &mut bases, item_idx, t);
        }
    }
    for (rem_item_idx, item) in parent_items.iter().enumerate().skip(item_idx + 1) {
        if item.is_null() {
            continue;
        }
        for t in templates {
            if t.needs_wrapped_entry() {
                push_entry(&mut flat_paths, &mut bases, rem_item_idx, t);
            }
        }
    }
    (flat_paths, bases, rem_total)
}

struct WrappedListOut<'a, 'b> {
    out: &'b mut [Value],
    list_bubbled: &'b mut bool,
    pending_comp_meta: &'b mut Vec<(usize, ResultSlot)>,
    pending_comps: &'b mut Vec<BoxFuture<'a, FieldOutcome>>,
}

type PendingListResolveMeta = (usize, ResultSlot, usize, ListFieldPath);

fn complete_wrapped_list_pending<'a>(
    env: &WrappedListTailEnv<'a, '_>,
    pending_resolve_meta: Vec<PendingListResolveMeta>,
    resolved_vals: Vec<Result<ResolvedValue, crate::error::FieldError>>,
    state: &mut WrappedListOut<'a, '_>,
) -> Result<(), NullBubble> {
    for ((r_item_idx, slot, rf_idx, _), res) in pending_resolve_meta.into_iter().zip(resolved_vals)
    {
        if env.ctx.is_cancelled() {
            return Err(NullBubble);
        }
        let rtpl = &env.templates[rf_idx];
        let rfield_def = rtpl.field_def.expect("checked above");
        match res {
            Ok(rv)
                if !matches!(rtpl.leaf_kind, LeafKind::NotLeaf)
                    && is_valid_leaf_fast(rtpl.leaf_kind, &rv.value) =>
            {
                if let (ResultSlot::Active(slot_idx), Value::Object(map)) =
                    (slot, &mut state.out[r_item_idx])
                {
                    map.set_value_at(slot_idx, rv.value);
                }
            }
            res => {
                let list_node = PathNode::Saved(env.list_borrowed);
                let item_node = PathNode::Index(&list_node, r_item_idx);
                let mut field_path =
                    ExecPath::Lazy(PathNode::Field(&item_node, rtpl.response_name));
                let r_item_local = env
                    .resolved_item_locals
                    .and_then(|v| v.get(r_item_idx))
                    .and_then(Option::as_ref)
                    .unwrap_or(env.owned_local);
                let target = WrappedFieldTarget {
                    parent_type: env.meta.item_obj,
                    field_def: rfield_def,
                    field_name: rtpl.field_name,
                    nodes: &rtpl.nodes,
                    named_return_type: rtpl.named_return_type,
                    leaf_kind: rtpl.leaf_kind,
                    precompiled_children: rtpl.child_selection.as_deref(),
                    location: rtpl.location,
                };
                match complete_wrapped_field_result(
                    env.ctx,
                    target,
                    &mut field_path,
                    r_item_local,
                    res,
                ) {
                    StepResult::Ready(FieldOutcome::Value(val)) => {
                        if let (ResultSlot::Active(slot_idx), Value::Object(map)) =
                            (slot, &mut state.out[r_item_idx])
                        {
                            map.set_value_at(slot_idx, val);
                        }
                    }
                    StepResult::Ready(FieldOutcome::Omit) => {}
                    StepResult::Ready(FieldOutcome::NullBubble) => {
                        state.out[r_item_idx] = Value::Null;
                        if env.meta.item_non_null {
                            *state.list_bubbled = true;
                        }
                    }
                    StepResult::Pending(fut) => {
                        state.pending_comp_meta.push((r_item_idx, slot));
                        state.pending_comps.push(fut);
                    }
                }
            }
        }
    }
    Ok(())
}

/// First async field encountered while iterating a wrapped object list.
struct FirstPendingListField<'r, 'a> {
    item_idx: usize,
    f_idx: usize,
    slot: ResultSlot,
    fut: BoxFuture<'r, Result<ResolvedValue, crate::error::FieldError>>,
    end: Option<PendingFieldEnd<'a>>,
    first_sync_path_slice: &'r [PathSegment],
    item_result: ObjectResult,
}

/// Shared immutable context for [`finish_wrapped_list_async_tail`].
struct WrappedListTailEnv<'a, 'b> {
    ctx: &'a ExecCtx<'a>,
    meta: WrappedListMeta<'a>,
    list_borrowed: &'b [BorrowedPathSeg<'a>],
    stride: usize,
    templates: &'b [WrappedFieldTemplate<'a>],
    coerced_args: Option<&'b [CoercedFieldArgs]>,
    parent_items: &'b [Value],
    resolved_item_locals: Option<&'b [Option<LocalContext>]>,
    owned_local: &'b LocalContext,
}

#[expect(clippy::too_many_lines, clippy::too_many_arguments)]
async fn finish_wrapped_list_async_tail<'a>(
    env: WrappedListTailEnv<'a, '_>,
    mut phase: WrappedListPhase,
    first: FirstPendingListField<'_, 'a>,
    hints: &mut [usize],
    mut out: Vec<Value>,
    mut list_bubbled: bool,
    mut pending_comp_meta: Vec<(usize, ResultSlot)>,
    mut pending_comps: Vec<BoxFuture<'a, FieldOutcome>>,
) -> Result<Value, NullBubble> {
    debug_assert_eq!(phase, WrappedListPhase::AsyncTail);
    let ctx = env.ctx;
    let meta = env.meta;
    let n = env.templates.len();
    let empty_args = EMPTY_ARGS;

    if ctx.is_cancelled() {
        let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
        debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
        debug_assert_eq!(action, WrappedListAction::AbortCancelled);
        return Err(NullBubble);
    }

    let (flat_paths, mut bases, rem_total) = build_remaining_list_buffers(
        ctx,
        env.templates,
        env.parent_items,
        env.list_borrowed,
        env.stride,
        first.item_idx,
        first.f_idx,
    );

    let mut pending_resolve_meta: Vec<PendingListResolveMeta> =
        Vec::with_capacity(rem_total.min(64) + 1);
    let mut pending_ends = PendingFieldEnds::new();

    let resolved_vals = {
        let mut pending_resolves: Vec<
            BoxFuture<'_, Result<ResolvedValue, crate::error::FieldError>>,
        > = Vec::with_capacity(rem_total.min(64) + 1);
        pending_ends.push(0, first.end);
        pending_resolve_meta.push((
            first.item_idx,
            first.slot,
            first.f_idx,
            ListFieldPath::FirstSync,
        ));
        pending_resolves.push(first.fut);

        let mut base_cursor = 0usize;
        let mut bases_iter = bases.iter_mut();
        let mut cur_item_result = Some(first.item_result);

        for (cur_item_idx, cur_parent_val) in
            env.parent_items.iter().enumerate().skip(first.item_idx)
        {
            if ctx.is_cancelled() {
                let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
                debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
                debug_assert_eq!(action, WrappedListAction::AbortCancelled);
                return Err(NullBubble);
            }
            let start_f = if cur_item_idx == first.item_idx {
                first.f_idx + 1
            } else {
                0
            };
            if cur_item_idx != first.item_idx && cur_parent_val.is_null() {
                if meta.item_non_null {
                    let list_node = PathNode::Saved(env.list_borrowed);
                    let item_path = PathNode::Index(&list_node, cur_item_idx);
                    push_non_null_error(
                        ctx,
                        meta.parent_type_name,
                        meta.field_name,
                        meta.field_span,
                        item_path.to_vec(),
                    );
                    list_bubbled = true;
                }
                out.push(Value::Null);
                continue;
            }

            let cur_item_local = env
                .resolved_item_locals
                .and_then(|v| v.get(cur_item_idx))
                .and_then(Option::as_ref)
                .unwrap_or(env.owned_local);
            let mut item_result = cur_item_result
                .take()
                .unwrap_or_else(|| ObjectResult::with_capacity(n));

            for (cf_idx, ctpl) in env.templates.iter().enumerate().skip(start_f) {
                if ctx.is_cancelled() {
                    let (next_phase, action) =
                        wrapped_list_transition(phase, WrappedListEvent::Cancel);
                    debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
                    debug_assert_eq!(action, WrappedListAction::AbortCancelled);
                    return Err(NullBubble);
                }
                let Some(cfield_def) = ctpl.field_def else {
                    continue;
                };
                if ctpl.bypass_default {
                    let mut acc = WrappedListItemAcc {
                        item_idx: cur_item_idx,
                        item_local: cur_item_local,
                        item_result: &mut item_result,
                        pending_comp_meta: &mut pending_comp_meta,
                        pending_comps: &mut pending_comps,
                    };
                    resolve_bypass_default_list_field(
                        ctx,
                        meta.item_obj,
                        env.list_borrowed,
                        cur_parent_val,
                        ctpl,
                        &mut hints[cf_idx],
                        &mut acc,
                    );
                    let (next_phase, action) =
                        wrapped_list_transition(phase, WrappedListEvent::FieldReady);
                    debug_assert_eq!(action, WrappedListAction::Continue);
                    phase = next_phase;
                    continue;
                }

                let flat_idx = base_cursor;
                base_cursor += 1;
                let cbase = bases_iter
                    .next()
                    .expect("bases length matches remaining active fields");
                let field_path_slice =
                    &flat_paths[flat_idx * env.stride..(flat_idx + 1) * env.stride];
                let Some(carguments) = resolve_coerced_args(
                    ctx,
                    CoercedArgSite {
                        field_def: cfield_def,
                        response_name: ctpl.response_name,
                        location: ctpl.location,
                        idx: cf_idx,
                    },
                    field_path_slice,
                    env.coerced_args,
                    &empty_args,
                    &mut item_result,
                ) else {
                    continue;
                };

                let crctx = ResolveContext {
                    schema: ctx.schema,
                    parent: cur_parent_val,
                    parent_type: meta.item_obj,
                    field_def: cfield_def,
                    field_node: ctpl.nodes.first(),
                    field_nodes: ctpl.nodes.as_slice(),
                    arguments: carguments,
                    variables: ctx.variables,
                    path: field_path_slice,
                    data: ctx.data,
                    local_context: cur_item_local,
                    operation: ctx.operation,
                    fragments: ctx.fragments,
                    errors: &ctx.errors,
                    response_headers: &ctx.response_headers,
                };
                let chas_custom = cbase.resolver.is_some();
                let cwrap_ctx = FieldWrapContext {
                    execution_id: ctx.execution_id,
                    response_name: ctpl.response_name,
                    has_custom_resolver: chas_custom,
                    resolve: crctx,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                match run_field_layer_root(
                    ctx.instrumentations,
                    ctx.request_states,
                    ctx.field_mask,
                    ctx.field_cb_mask,
                    ctpl.location,
                    cwrap_ctx,
                    cbase,
                ) {
                    FieldLayerStep::Ready(res) => {
                        let (next_phase, action) =
                            wrapped_list_transition(phase, WrappedListEvent::FieldReady);
                        debug_assert_eq!(action, WrappedListAction::Continue);
                        phase = next_phase;
                        let mut acc = WrappedListItemAcc {
                            item_idx: cur_item_idx,
                            item_local: cur_item_local,
                            item_result: &mut item_result,
                            pending_comp_meta: &mut pending_comp_meta,
                            pending_comps: &mut pending_comps,
                        };
                        apply_wrapped_list_ready(
                            ctx,
                            meta.item_obj,
                            env.list_borrowed,
                            ctpl,
                            cfield_def,
                            res,
                            &mut acc,
                        );
                    }
                    FieldLayerStep::Pending { fut, deferred } => {
                        let (next_phase, action) =
                            wrapped_list_transition(phase, WrappedListEvent::FieldPending);
                        debug_assert_eq!(action, WrappedListAction::QueuePending);
                        phase = next_phase;
                        let slot = item_result.reserve_slot(ctpl.response_name);
                        let end = deferred.map(|ends| PendingFieldEnd {
                            ends,
                            location: ctpl.location,
                            field_def: cfield_def,
                            response_name: ctpl.response_name,
                            has_custom_resolver: chas_custom,
                        });
                        let pending_idx = pending_resolve_meta.len();
                        pending_ends.push(pending_idx, end);
                        pending_resolve_meta.push((
                            cur_item_idx,
                            slot,
                            cf_idx,
                            ListFieldPath::TailFlat(flat_idx),
                        ));
                        pending_resolves.push(fut);
                    }
                }
            }

            out.push(item_result.into_list_item(meta.item_non_null, &mut list_bubbled));
        }
        debug_assert_eq!(base_cursor, rem_total);
        debug_assert!(bases_iter.next().is_none());

        if ctx.is_cancelled() {
            pending_ends.cancel_all();
            let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
            debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
            debug_assert_eq!(action, WrappedListAction::AbortCancelled);
            return Err(NullBubble);
        }
        let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::ScanExhausted);
        debug_assert_eq!(action, WrappedListAction::StartPolling);
        phase = next_phase;

        let end_field = |i: usize, res: &Result<ResolvedValue, crate::error::FieldError>| {
            if let Some(end) = pending_ends.take_on_resolve(i) {
                let (e_item_idx, _, _, path_loc) = pending_resolve_meta[i];
                let field_path_slice: &[PathSegment] = match path_loc {
                    ListFieldPath::FirstSync => first.first_sync_path_slice,
                    ListFieldPath::TailFlat(flat_idx) => {
                        &flat_paths[flat_idx * env.stride..(flat_idx + 1) * env.stride]
                    }
                };
                let e_item_local = env
                    .resolved_item_locals
                    .and_then(|v| v.get(e_item_idx))
                    .and_then(Option::as_ref)
                    .unwrap_or(env.owned_local);
                end.ends.finish(
                    ctx.instrumentations,
                    ctx.request_states,
                    ctx.field_cb_mask,
                    end.location,
                    ctx.execution_id,
                    meta.item_obj,
                    end.field_def,
                    end.response_name,
                    end.has_custom_resolver,
                    field_path_slice,
                    ctx.data,
                    e_item_local,
                    ctx.extensions,
                    res,
                );
            }
        };
        let (resolved, comp_out) = poll_resolves_and_comps(
            pending_resolves,
            std::mem::take(&mut pending_comps),
            end_field,
        )
        .await;
        debug_assert!(
            pending_ends.all_finished(),
            "every field end ran when its field completed"
        );
        if let Some(outcomes) = comp_out {
            apply_list_comp_outcomes(
                &mut out,
                meta.item_non_null,
                &mut list_bubbled,
                std::mem::take(&mut pending_comp_meta),
                outcomes,
            );
        }
        resolved
    };

    if ctx.is_cancelled() {
        let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
        debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
        debug_assert_eq!(action, WrappedListAction::AbortCancelled);
        return Err(NullBubble);
    }
    let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::PollFinished);
    debug_assert_eq!(action, WrappedListAction::StartCompleting);
    phase = next_phase;

    complete_wrapped_list_pending(
        &env,
        pending_resolve_meta,
        resolved_vals,
        &mut WrappedListOut {
            out: &mut out,
            list_bubbled: &mut list_bubbled,
            pending_comp_meta: &mut pending_comp_meta,
            pending_comps: &mut pending_comps,
        },
    )?;

    if !pending_comps.is_empty() {
        if ctx.is_cancelled() {
            let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
            debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
            debug_assert_eq!(action, WrappedListAction::AbortCancelled);
            return Err(NullBubble);
        }
        let outcomes = JoinAll::new(pending_comps).await;
        apply_list_comp_outcomes(
            &mut out,
            meta.item_non_null,
            &mut list_bubbled,
            pending_comp_meta,
            outcomes,
        );
    }

    let (done_phase, done_action) = wrapped_list_transition(phase, WrappedListEvent::CompsFinished);
    debug_assert_eq!(done_phase, WrappedListPhase::Done);
    debug_assert_eq!(done_action, WrappedListAction::Finish);

    if list_bubbled {
        Err(NullBubble)
    } else {
        Ok(Value::List(out))
    }
}

/// List-level field-wrapper execution path: runs all `len` objects in a single
/// `Box::pin(async move { ... })`, sharing one `WrappedFieldTemplate` slice,
/// reusing `n` per-field path buffers while fields resolve synchronously (only
/// allocating `flat_paths` / `bases` for remaining fields if a field returns
/// `Pending`), bypassing unwrapped default fields when no field callbacks are
/// active, and sharing one `JoinAll` across the entire list instead of boxing
/// per element.
#[cold]
#[inline(never)]
#[expect(clippy::too_many_lines)]
pub(super) fn execute_list_objects_wrapped<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: WrappedListMeta<'a>,
    collected: &[CollectedField<'a>],
    path: &ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    mut item_locals: Option<Box<[Option<LocalContextTree>]>>,
    result: ValueInput<'_>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let parent_items: Vec<Value> = match result {
        ValueInput::Owned(Value::List(items)) => items,
        ValueInput::Borrowed(Value::List(items)) => items.clone(),
        _ => unreachable!("execute_list_objects_wrapped requires Value::List"),
    };
    let len = parent_items.len();
    let n = collected.len();
    let owned_local = local.clone();
    let resolved_item_locals: Option<Vec<Option<LocalContext>>> = item_locals.take().map(|arr| {
        let mut v = Vec::with_capacity(len);
        for slot in arr.into_vec() {
            v.push(slot.map(|tree| tree.split_for_value(&owned_local).0));
        }
        v
    });
    let saved_list_path = path.to_saved();
    let list_len = saved_list_path.as_slice().len();
    let stride = list_len + 2; // [list_path..., Index(i), Field(resp)]
    let (templates, any_args) =
        build_wrapped_field_templates(ctx, meta.item_obj, collected, path.field_depth() + 1);

    StepResult::Pending(Box::pin(async move {
        let mut phase = WrappedListPhase::SyncScan;
        if ctx.is_cancelled() {
            let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
            debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
            debug_assert_eq!(action, WrappedListAction::AbortCancelled);
            return Err(NullBubble);
        }

        // Coerce each field's arguments ONCE for the whole list; if a field's
        // arguments fail coercion, record its error per non-null item below.
        let coerced_args = coerce_args_for_fields(ctx, &templates, any_args, |t| {
            (t.field_def, t.nodes.first())
        });

        let empty_args = EMPTY_ARGS;
        let list_borrowed = saved_list_path.as_slice();
        let mut sync_paths: Vec<Vec<PathSegment>> = templates
            .iter()
            .map(|tpl| {
                if !tpl.needs_wrapped_entry() {
                    return Vec::new();
                }
                let mut p = Vec::with_capacity(stride);
                push_borrowed_path(&mut p, list_borrowed);
                p.push(PathSegment::Index(0));
                p.push(PathSegment::Field(tpl.response_name.to_owned()));
                p
            })
            .collect();
        let mut sync_bases: Vec<WrappedFieldBase<'a>> = templates
            .iter()
            .map(|tpl| WrappedFieldBase {
                field_name: tpl.field_name,
                is_introspection: tpl.is_introspection,
                resolver: tpl.resolver,
                root_field_local: ctx.root_field_local,
            })
            .collect();

        let mut slot_hints = SlotHints::new(n);
        let hints = slot_hints.as_mut_slice(n);

        let mut out: Vec<Value> = Vec::with_capacity(len);
        let mut list_bubbled = false;
        let mut pending_comp_meta: Vec<(usize, ResultSlot)> = Vec::new();
        let mut pending_comps: Vec<BoxFuture<'a, FieldOutcome>> = Vec::new();

        for (item_idx, parent_val) in parent_items.iter().enumerate() {
            if ctx.is_cancelled() {
                let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
                debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
                debug_assert_eq!(action, WrappedListAction::AbortCancelled);
                return Err(NullBubble);
            }
            if parent_val.is_null() {
                if meta.item_non_null {
                    let list_node = PathNode::Saved(list_borrowed);
                    let item_path = PathNode::Index(&list_node, item_idx);
                    push_non_null_error(
                        ctx,
                        meta.parent_type_name,
                        meta.field_name,
                        meta.field_span,
                        item_path.to_vec(),
                    );
                    list_bubbled = true;
                }
                out.push(Value::Null);
                continue;
            }

            let item_local = resolved_item_locals
                .as_ref()
                .and_then(|v| v.get(item_idx))
                .and_then(Option::as_ref)
                .unwrap_or(&owned_local);
            let mut item_result = ObjectResult::with_capacity(n);

            for (f_idx, tpl) in templates.iter().enumerate() {
                if ctx.is_cancelled() {
                    let (next_phase, action) =
                        wrapped_list_transition(phase, WrappedListEvent::Cancel);
                    debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
                    debug_assert_eq!(action, WrappedListAction::AbortCancelled);
                    return Err(NullBubble);
                }
                let Some(field_def) = tpl.field_def else {
                    continue;
                };

                if tpl.bypass_default {
                    let mut acc = WrappedListItemAcc {
                        item_idx,
                        item_local,
                        item_result: &mut item_result,
                        pending_comp_meta: &mut pending_comp_meta,
                        pending_comps: &mut pending_comps,
                    };
                    resolve_bypass_default_list_field(
                        ctx,
                        meta.item_obj,
                        list_borrowed,
                        parent_val,
                        tpl,
                        &mut hints[f_idx],
                        &mut acc,
                    );
                    let (next_phase, action) =
                        wrapped_list_transition(phase, WrappedListEvent::FieldReady);
                    debug_assert_eq!(action, WrappedListAction::Continue);
                    phase = next_phase;
                    continue;
                }

                sync_paths[f_idx][list_len] = PathSegment::Index(item_idx);
                let Some(arguments) = resolve_coerced_args(
                    ctx,
                    CoercedArgSite {
                        field_def,
                        response_name: tpl.response_name,
                        location: tpl.location,
                        idx: f_idx,
                    },
                    &sync_paths[f_idx],
                    coerced_args.as_deref(),
                    &empty_args,
                    &mut item_result,
                ) else {
                    continue;
                };

                let base = &mut sync_bases[f_idx];
                let has_custom_resolver = base.resolver.is_some();
                let rctx = ResolveContext {
                    schema: ctx.schema,
                    parent: parent_val,
                    parent_type: meta.item_obj,
                    field_def,
                    field_node: tpl.nodes.first(),
                    field_nodes: tpl.nodes.as_slice(),
                    arguments,
                    variables: ctx.variables,
                    path: &sync_paths[f_idx],
                    data: ctx.data,
                    local_context: item_local,
                    operation: ctx.operation,
                    fragments: ctx.fragments,
                    errors: &ctx.errors,
                    response_headers: &ctx.response_headers,
                };
                let wrap_ctx = FieldWrapContext {
                    execution_id: ctx.execution_id,
                    response_name: tpl.response_name,
                    has_custom_resolver,
                    resolve: rctx,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                match run_field_layer_root(
                    ctx.instrumentations,
                    ctx.request_states,
                    ctx.field_mask,
                    ctx.field_cb_mask,
                    tpl.location,
                    wrap_ctx,
                    base,
                ) {
                    FieldLayerStep::Ready(res) => {
                        let (next_phase, action) =
                            wrapped_list_transition(phase, WrappedListEvent::FieldReady);
                        debug_assert_eq!(action, WrappedListAction::Continue);
                        phase = next_phase;
                        let mut acc = WrappedListItemAcc {
                            item_idx,
                            item_local,
                            item_result: &mut item_result,
                            pending_comp_meta: &mut pending_comp_meta,
                            pending_comps: &mut pending_comps,
                        };
                        apply_wrapped_list_ready(
                            ctx,
                            meta.item_obj,
                            list_borrowed,
                            tpl,
                            field_def,
                            res,
                            &mut acc,
                        );
                    }
                    FieldLayerStep::Pending {
                        fut: first_fut,
                        deferred: first_deferred,
                    } => {
                        let (next_phase, action) =
                            wrapped_list_transition(phase, WrappedListEvent::FieldPending);
                        debug_assert_eq!(action, WrappedListAction::EnterAsyncTail);
                        // First async field encountered: keep `sync_paths[f_idx]`
                        // and `sync_bases[f_idx]` borrowed by `first_fut`,
                        // allocate `flat_paths` / `bases` only for the
                        // remaining fields, drive all pending fields
                        // concurrently, and return directly.
                        let first_slot = item_result.reserve_slot(tpl.response_name);
                        let first_end = first_deferred.map(|ends| PendingFieldEnd {
                            ends,
                            location: tpl.location,
                            field_def,
                            response_name: tpl.response_name,
                            has_custom_resolver,
                        });
                        return finish_wrapped_list_async_tail(
                            WrappedListTailEnv {
                                ctx,
                                meta,
                                list_borrowed,
                                stride,
                                templates: &templates,
                                coerced_args: coerced_args.as_deref(),
                                parent_items: &parent_items,
                                resolved_item_locals: resolved_item_locals.as_deref(),
                                owned_local: &owned_local,
                            },
                            next_phase,
                            FirstPendingListField {
                                item_idx,
                                f_idx,
                                slot: first_slot,
                                fut: first_fut,
                                end: first_end,
                                first_sync_path_slice: &sync_paths[f_idx],
                                item_result,
                            },
                            hints,
                            out,
                            list_bubbled,
                            pending_comp_meta,
                            pending_comps,
                        )
                        .await;
                    }
                }
            }

            out.push(item_result.into_list_item(meta.item_non_null, &mut list_bubbled));
        }

        let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::ScanExhausted);
        debug_assert_eq!(action, WrappedListAction::StartCompleting);
        phase = next_phase;

        if !pending_comps.is_empty() {
            if ctx.is_cancelled() {
                let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
                debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
                debug_assert_eq!(action, WrappedListAction::AbortCancelled);
                return Err(NullBubble);
            }
            let outcomes = JoinAll::new(pending_comps).await;
            apply_list_comp_outcomes(
                &mut out,
                meta.item_non_null,
                &mut list_bubbled,
                pending_comp_meta,
                outcomes,
            );
        }

        let (done_phase, done_action) =
            wrapped_list_transition(phase, WrappedListEvent::CompsFinished);
        debug_assert_eq!(done_phase, WrappedListPhase::Done);
        debug_assert_eq!(done_action, WrappedListAction::Finish);

        if list_bubbled {
            Err(NullBubble)
        } else {
            Ok(Value::List(out))
        }
    }))
}

fn complete_wrapped_field_result<'a>(
    ctx: &'a ExecCtx<'a>,
    target: WrappedFieldTarget<'a, '_>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    resolved: Result<ResolvedValue, crate::error::FieldError>,
) -> StepResult<'a, FieldOutcome> {
    let field_node = target.nodes.first();
    match resolved {
        Err(field_err) => {
            let gql_err = field_err.into_graphql_error(target.location, path.to_vec());
            ctx.push_error(gql_err);
            StepResult::Ready(if target.field_def.ty.is_non_null() {
                FieldOutcome::NullBubble
            } else {
                FieldOutcome::Value(Value::Null)
            })
        }
        Ok(ResolvedValue {
            value: raw_value,
            local_updates: local_tree,
        }) => {
            if !matches!(target.leaf_kind, LeafKind::NotLeaf) {
                if is_valid_leaf_fast(target.leaf_kind, &raw_value) {
                    return StepResult::Ready(FieldOutcome::Value(raw_value));
                }
                if raw_value.is_null() {
                    if target.field_def.ty.is_non_null() {
                        push_non_null_error(
                            ctx,
                            &target.parent_type.name,
                            target.field_name,
                            field_node.span,
                            path.to_vec(),
                        );
                        return StepResult::Ready(FieldOutcome::NullBubble);
                    }
                    return StepResult::Ready(FieldOutcome::Value(Value::Null));
                }
                let type_def = target
                    .named_return_type
                    .expect("leaf_kind implies named_return_type");
                return StepResult::Ready(match serialize_leaf_value_owned(type_def, raw_value) {
                    Ok(v) => FieldOutcome::Value(v),
                    Err(err) => {
                        let gql_err = err.into_graphql_error(target.location, path.to_vec());
                        ctx.push_error(gql_err);
                        if target.field_def.ty.is_non_null() {
                            FieldOutcome::NullBubble
                        } else {
                            FieldOutcome::Value(Value::Null)
                        }
                    }
                });
            }
            match complete_value_step(
                ctx,
                &target.field_def.ty,
                &target.parent_type.name,
                target.field_name,
                target.nodes.as_slice(),
                target.named_return_type,
                target.precompiled_children,
                path,
                local,
                local_tree,
                ValueInput::Owned(raw_value),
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

#[cold]
#[inline(never)]
#[expect(clippy::too_many_lines)]
pub(super) fn execute_field_wrapped<'a>(
    ctx: &'a ExecCtx<'a>,
    call: WrappedFieldCall<'a, '_>,
) -> FieldStep<'a> {
    let WrappedFieldCall {
        parent_type,
        parent_value,
        cf,
        field_def,
        arguments,
        path,
        local,
    } = call;
    let field_node = cf.nodes.first();
    let field_name = cf.field_name;
    let response_name = cf.response_name;
    let owned_parent = parent_value.clone();
    let owned_local = local.clone();
    let owned_path = path.to_vec();
    let saved_path = path.to_saved();
    let owned_nodes = cf.nodes.clone_ref();
    let named_return_type = cf.named_return_type;
    let child_selection = cf.child_selection.clone();
    let is_introspection = cf.is_introspection;
    let resolver = cf.resolver;
    let location = ctx.location(field_node.span);
    FieldStep::PendingFuture(Box::pin(async move {
        if ctx.is_cancelled() {
            return FieldOutcome::NullBubble;
        }
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: &owned_parent,
            parent_type,
            field_def,
            field_node: owned_nodes.first(),
            field_nodes: owned_nodes.as_slice(),
            arguments: &arguments,
            variables: ctx.variables,
            path: &owned_path,
            data: ctx.data,
            local_context: &owned_local,
            operation: ctx.operation,
            fragments: ctx.fragments,
            errors: &ctx.errors,
            response_headers: &ctx.response_headers,
        };
        let has_custom_resolver = resolver.is_some();
        let wrap_ctx = FieldWrapContext {
            execution_id: ctx.execution_id,
            response_name,
            has_custom_resolver,
            resolve: rctx,
            extensions: ctx.extensions,
            request_state: None,
        };
        let mut base = WrappedFieldBase {
            field_name,
            is_introspection,
            resolver,
            root_field_local: ctx.root_field_local,
        };
        let field_result = match run_field_layer_root(
            ctx.instrumentations,
            ctx.request_states,
            ctx.field_mask,
            ctx.field_cb_mask,
            location,
            wrap_ctx,
            &mut base,
        ) {
            FieldLayerStep::Ready(res) => res,
            FieldLayerStep::Pending { fut, deferred } => {
                let res = fut.await;
                if let Some(deferred) = deferred {
                    deferred.finish(
                        ctx.instrumentations,
                        ctx.request_states,
                        ctx.field_cb_mask,
                        location,
                        ctx.execution_id,
                        parent_type,
                        field_def,
                        response_name,
                        has_custom_resolver,
                        &owned_path,
                        ctx.data,
                        &owned_local,
                        ctx.extensions,
                        &res,
                    );
                }
                res
            }
        };
        if ctx.is_cancelled() {
            return FieldOutcome::NullBubble;
        }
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
            InstStates::None,
            field_result,
        )
        .await
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::sync::Notify;

    use super::{
        FieldOutcome, ObjectResult, PendingFieldEnds, ResolvesAndCompsEvent, ResolvesAndCompsPhase,
        ResultSlot, SiblingEndAction, SiblingEndEvent, SiblingEndPhase, SiblingEndState,
        WrappedListAction, WrappedListEvent, WrappedListPhase, poll_resolves_and_comps,
        resolves_and_comps_transition, sibling_end_transition, wrapped_list_transition,
    };
    use crate::local_context::ResolvedValue;
    use crate::resolver::BoxFuture;
    use crate::value::Value;

    /// Pins [`wrapped_list_transition`] row-for-row against `WrappedListTransition`
    /// in `crates/artemis-core/spec/WrappedField.tla` across all 36 `(phase, event)`
    /// pairs.
    #[test]
    fn wrapped_list_transition_agrees_with_spec_on_every_pair() {
        use WrappedListAction as A;
        use WrappedListEvent as E;
        use WrappedListPhase as P;

        let expected = [
            // SyncScan
            ((P::SyncScan, E::Cancel), (P::Cancelled, A::AbortCancelled)),
            ((P::SyncScan, E::FieldReady), (P::SyncScan, A::Continue)),
            (
                (P::SyncScan, E::FieldPending),
                (P::AsyncTail, A::EnterAsyncTail),
            ),
            (
                (P::SyncScan, E::ScanExhausted),
                (P::Completing, A::StartCompleting),
            ),
            ((P::SyncScan, E::PollFinished), (P::SyncScan, A::Invalid)),
            ((P::SyncScan, E::CompsFinished), (P::SyncScan, A::Invalid)),
            // AsyncTail
            ((P::AsyncTail, E::Cancel), (P::Cancelled, A::AbortCancelled)),
            ((P::AsyncTail, E::FieldReady), (P::AsyncTail, A::Continue)),
            (
                (P::AsyncTail, E::FieldPending),
                (P::AsyncTail, A::QueuePending),
            ),
            (
                (P::AsyncTail, E::ScanExhausted),
                (P::Polling, A::StartPolling),
            ),
            ((P::AsyncTail, E::PollFinished), (P::AsyncTail, A::Invalid)),
            ((P::AsyncTail, E::CompsFinished), (P::AsyncTail, A::Invalid)),
            // Polling
            ((P::Polling, E::Cancel), (P::Cancelled, A::AbortCancelled)),
            ((P::Polling, E::FieldReady), (P::Polling, A::Invalid)),
            ((P::Polling, E::FieldPending), (P::Polling, A::Invalid)),
            ((P::Polling, E::ScanExhausted), (P::Polling, A::Invalid)),
            (
                (P::Polling, E::PollFinished),
                (P::Completing, A::StartCompleting),
            ),
            ((P::Polling, E::CompsFinished), (P::Polling, A::Invalid)),
            // Completing
            (
                (P::Completing, E::Cancel),
                (P::Cancelled, A::AbortCancelled),
            ),
            ((P::Completing, E::FieldReady), (P::Completing, A::Invalid)),
            (
                (P::Completing, E::FieldPending),
                (P::Completing, A::Invalid),
            ),
            (
                (P::Completing, E::ScanExhausted),
                (P::Completing, A::Invalid),
            ),
            (
                (P::Completing, E::PollFinished),
                (P::Completing, A::Invalid),
            ),
            ((P::Completing, E::CompsFinished), (P::Done, A::Finish)),
            // Done
            ((P::Done, E::Cancel), (P::Done, A::Invalid)),
            ((P::Done, E::FieldReady), (P::Done, A::Invalid)),
            ((P::Done, E::FieldPending), (P::Done, A::Invalid)),
            ((P::Done, E::ScanExhausted), (P::Done, A::Invalid)),
            ((P::Done, E::PollFinished), (P::Done, A::Invalid)),
            ((P::Done, E::CompsFinished), (P::Done, A::Invalid)),
            // Cancelled
            ((P::Cancelled, E::Cancel), (P::Cancelled, A::Invalid)),
            ((P::Cancelled, E::FieldReady), (P::Cancelled, A::Invalid)),
            ((P::Cancelled, E::FieldPending), (P::Cancelled, A::Invalid)),
            ((P::Cancelled, E::ScanExhausted), (P::Cancelled, A::Invalid)),
            ((P::Cancelled, E::PollFinished), (P::Cancelled, A::Invalid)),
            ((P::Cancelled, E::CompsFinished), (P::Cancelled, A::Invalid)),
        ];

        assert_eq!(expected.len(), 36);
        for ((phase, event), want) in expected {
            assert_eq!(
                wrapped_list_transition(phase, event),
                want,
                "pair=({phase:?}, {event:?})"
            );
        }
    }

    #[test]
    fn object_result_bubble_is_monotonic_and_discards_later_slots() {
        let mut obj = ObjectResult::with_capacity(2);
        let s0 = obj.reserve_slot("a");
        assert_eq!(s0, ResultSlot::Active(0));

        obj.bubble();
        let s1 = obj.reserve_slot("b");
        assert_eq!(s1, ResultSlot::Discarded);

        // Neither writing to an earlier Active slot nor a Discarded slot panics
        // or resurrects the bubbled object.
        obj.set_slot(s0, Value::Int(1));
        obj.set_slot(s1, Value::Int(2));
        obj.push_value("c", Value::Int(3));
        assert!(obj.into_object_result().is_err());
    }

    #[test]
    fn sibling_end_transition_exhaustive_and_zero_alloc_when_untracked() {
        use SiblingEndAction as A;
        use SiblingEndEvent as E;
        use SiblingEndPhase as P;

        let expected = [
            ((P::NoCallbacks, E::Resolved), (P::NoCallbacks, A::Noop)),
            ((P::NoCallbacks, E::Cancelled), (P::NoCallbacks, A::Noop)),
            ((P::AwaitingResolve, E::Resolved), (P::Ended, A::FireEnd)),
            ((P::AwaitingResolve, E::Cancelled), (P::Ended, A::Discard)),
            ((P::Ended, E::Resolved), (P::Ended, A::Noop)),
            ((P::Ended, E::Cancelled), (P::Ended, A::Noop)),
        ];
        assert_eq!(expected.len(), 6);
        for ((phase, event), want) in expected {
            assert_eq!(
                sibling_end_transition(phase, event),
                want,
                "pair=({phase:?}, {event:?})"
            );
        }

        // Fast path: pushing `None` keeps `PendingFieldEnds::None` with no Vec allocation.
        let mut ends = PendingFieldEnds::new();
        ends.push(0, None);
        ends.push(1, None);
        assert!(matches!(ends, PendingFieldEnds::None));
        assert!(ends.take_on_resolve(0).is_none());
        assert!(ends.take_on_resolve(1).is_none());
        assert!(ends.all_finished());
        ends.cancel_all();
        assert!(matches!(ends, PendingFieldEnds::None));

        // Direct hostile transitions on `SiblingEndState::NoCallbacks` / `Ended`.
        let mut s = SiblingEndState::NoCallbacks;
        assert!(s.take_on_resolve().is_none());
        s.cancel();
        assert_eq!(s.phase(), P::NoCallbacks);

        let mut ended = SiblingEndState::Ended;
        assert!(ended.take_on_resolve().is_none());
        ended.cancel();
        assert_eq!(ended.phase(), P::Ended);
    }

    #[test]
    fn resolves_and_comps_transition_exhaustive() {
        use ResolvesAndCompsEvent as E;
        use ResolvesAndCompsPhase as P;

        let expected = [
            ((P::Both, E::BothReady), Some(P::Done)),
            ((P::Both, E::ResolvesReady), Some(P::OnlyComps)),
            ((P::Both, E::CompsReady), Some(P::OnlyResolves)),
            ((P::Both, E::StillPending), Some(P::Both)),
            ((P::OnlyComps, E::BothReady), None),
            ((P::OnlyComps, E::ResolvesReady), None),
            ((P::OnlyComps, E::CompsReady), Some(P::Done)),
            ((P::OnlyComps, E::StillPending), Some(P::OnlyComps)),
            ((P::OnlyResolves, E::BothReady), None),
            ((P::OnlyResolves, E::ResolvesReady), Some(P::Done)),
            ((P::OnlyResolves, E::CompsReady), None),
            ((P::OnlyResolves, E::StillPending), Some(P::OnlyResolves)),
            ((P::Done, E::BothReady), None),
            ((P::Done, E::ResolvesReady), None),
            ((P::Done, E::CompsReady), None),
            ((P::Done, E::StillPending), None),
        ];
        assert_eq!(expected.len(), 16);
        for ((phase, event), want) in expected {
            assert_eq!(
                resolves_and_comps_transition(phase, event),
                want,
                "pair=({phase:?}, {event:?})"
            );
        }
    }

    #[tokio::test]
    async fn poll_resolves_and_comps_covers_both_completion_orders_and_drop() {
        // Case 1: resolves complete before comps (Both -> OnlyComps -> Done).
        let comp_gate = Arc::new(Notify::new());
        let comp_gate_c = Arc::clone(&comp_gate);
        let ended = Arc::new(AtomicUsize::new(0));
        let ended_c = Arc::clone(&ended);
        let resolves: Vec<BoxFuture<'static, Result<ResolvedValue, crate::error::FieldError>>> =
            vec![Box::pin(async {
                tokio::task::yield_now().await;
                Ok(ResolvedValue::new(Value::Int(1)))
            })];
        let comps: Vec<BoxFuture<'static, FieldOutcome>> = vec![Box::pin(async move {
            comp_gate_c.notified().await;
            FieldOutcome::Value(Value::Int(2))
        })];
        let (res, comp_out) = poll_resolves_and_comps(resolves, comps, move |i, _| {
            assert_eq!(i, 0);
            ended_c.fetch_add(1, Ordering::SeqCst);
            comp_gate.notify_one();
        })
        .await;
        assert_eq!(ended.load(Ordering::SeqCst), 1);
        assert_eq!(res.len(), 1);
        assert_eq!(comp_out.unwrap().len(), 1);

        // Case 2: comps complete before resolves (Both -> OnlyResolves -> Done).
        let res_gate = Arc::new(Notify::new());
        let res_gate_c = Arc::clone(&res_gate);
        let second_count = Arc::new(AtomicUsize::new(0));
        let second_count_c = Arc::clone(&second_count);
        let resolves2: Vec<BoxFuture<'static, Result<ResolvedValue, crate::error::FieldError>>> =
            vec![Box::pin(async move {
                res_gate_c.notified().await;
                Ok(ResolvedValue::new(Value::Int(3)))
            })];
        let comps2: Vec<BoxFuture<'static, FieldOutcome>> = vec![Box::pin(async move {
            tokio::task::yield_now().await;
            res_gate.notify_one();
            FieldOutcome::Value(Value::Int(4))
        })];
        let (res2, comp_out2) = poll_resolves_and_comps(resolves2, comps2, move |i, _| {
            assert_eq!(i, 0);
            second_count_c.fetch_add(1, Ordering::SeqCst);
        })
        .await;
        assert_eq!(second_count.load(Ordering::SeqCst), 1);
        assert_eq!(res2.len(), 1);
        assert_eq!(comp_out2.unwrap().len(), 1);

        // Case 3: drop mid-.await after one sibling resolves; callback runs once, no panic.
        let fast_done = Arc::new(Notify::new());
        let fast_done_c = Arc::clone(&fast_done);
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_c = Arc::clone(&calls);
        let resolves3: Vec<BoxFuture<'static, Result<ResolvedValue, crate::error::FieldError>>> = vec![
            Box::pin(async {
                tokio::task::yield_now().await;
                Ok(ResolvedValue::new(Value::Int(10)))
            }),
            Box::pin(std::future::pending()),
        ];
        let comps3: Vec<BoxFuture<'static, FieldOutcome>> = vec![Box::pin(std::future::pending())];
        let fut = poll_resolves_and_comps(resolves3, comps3, move |i, _| {
            assert_eq!(i, 0);
            calls_c.fetch_add(1, Ordering::SeqCst);
            fast_done_c.notify_one();
        });
        tokio::pin!(fut);
        tokio::select! {
            biased;
            () = fast_done.notified() => {}
            _ = &mut fut => panic!("pending sibling should not resolve"),
        }
        // Dropping `fut` here must not re-fire `end_field` or panic.
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
