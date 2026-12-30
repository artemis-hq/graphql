//! Field-wrapper (`FieldWrapper` / `run_field_layer_root`) execution for objects and lists.

use std::num::NonZeroU64;
use std::sync::Arc;

use artemis_parser as ast;

use super::EMPTY_ARGS;
use super::compile::{CollectedField, CompiledSelection, LazySharedKeys, LeafKind, SlotHints};
use super::complete::{complete_value_step, finish_resolved_saved_async, push_non_null_error};
use super::fields::{FieldStep, is_valid_leaf_fast};
use super::path::{
    ExecCtx, ExecPath, FieldNodes, FieldOutcome, InstStates, NullBubble, PathNode, RootFieldLocal,
    StepResult, ValueInput, any_wrapper_wraps_field,
};
use crate::coerce::{coerce_argument_values, serialize_leaf_value_owned};
use crate::dispatch::{JoinAll, JoinAllOutputs};
use crate::error::{GraphQLError, PathSegment, SourceLocation};
use crate::instrumentation::{
    DeferredFieldEnds, DynFieldBase, FieldInstrumentationContext, FieldLayerStep, FieldWrapContext,
    InstrumentationPhases, run_field_layer_root,
};
use crate::introspection::resolve_introspection_field;
use crate::local_context::{LocalContext, LocalContextTree, ResolvedValue};
use crate::map::OrderedMap;
use crate::resolver::{
    BorrowedPathSeg, BoxFuture, FieldResolver, ResolveContext, ResolveFuture, ResolveStep,
    SavedPath,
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
        ResolveFuture::ready(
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
            return ResolveFuture::pending(async move {
                let parent = parent;
                let rctx = wctx.resolve.reborrow_with_parent(&parent);
                resolver.resolve(rctx).await
            });
        }
        let local_tree =
            RootFieldLocal::for_default_field(self.root_field_local, self.field_name, || {
                wctx.resolve.path.len()
            });
        ResolveFuture::ready(
            crate::resolver::default_field_resolver_owned(parent, self.field_name)
                .map(|v| ResolvedValue::with_local_updates(v, local_tree)),
        )
    }
}

/// Explicit slot target for a pending object field, replacing the
/// `DISCARDED_SLOT = usize::MAX` sentinel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ResultSlot {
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

/// Explicit object accumulator for parallel, hybrid, and wrapped execution:
/// once any non-null field bubbles, transitions monotonically to `Bubbled`
/// (dropping the map immediately) and every subsequent slot reservation yields
/// [`ResultSlot::Discarded`].
pub(super) enum ObjectResult {
    Building(OrderedMap<String, Value>),
    BuildingKeyed {
        keys: Arc<[String]>,
        values: Vec<Value>,
    },
    Bubbled,
}

impl ObjectResult {
    #[cfg(test)]
    #[inline]
    pub(super) fn with_capacity(cap: usize) -> Self {
        Self::Building(OrderedMap::with_capacity(cap))
    }

    #[inline]
    pub(super) const fn is_bubbled(&self) -> bool {
        matches!(self, Self::Bubbled)
    }

    #[inline]
    fn with_shared_keys(shared_keys: Option<&Arc<[String]>>, cap: usize) -> Self {
        match shared_keys {
            Some(keys) => Self::BuildingKeyed {
                keys: Arc::clone(keys),
                values: Vec::with_capacity(keys.len()),
            },
            None => Self::Building(OrderedMap::with_capacity(cap)),
        }
    }

    #[inline]
    pub(super) fn push_value(&mut self, name: &str, val: Value) {
        match self {
            Self::Building(map) => map.push_unique(name.to_owned(), val),
            Self::BuildingKeyed { values, .. } => values.push(val),
            Self::Bubbled => {}
        }
    }

    #[inline]
    pub(super) fn reserve_slot(&mut self, name: &str) -> ResultSlot {
        match self {
            Self::Building(map) => {
                let s = map.len();
                map.push_unique(name.to_owned(), Value::Null);
                ResultSlot::Active(s)
            }
            Self::BuildingKeyed { values, .. } => {
                let s = values.len();
                values.push(Value::Null);
                ResultSlot::Active(s)
            }
            Self::Bubbled => ResultSlot::Discarded,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    pub(super) fn set_slot(&mut self, slot: ResultSlot, val: Value) {
        match self {
            Self::Building(map) => match slot {
                ResultSlot::Active(slot_idx) => {
                    debug_assert!(slot_idx < map.len(), "pending slot out of range");
                    map.set_value_at(slot_idx, val);
                }
                ResultSlot::Discarded => {}
            },
            Self::BuildingKeyed { values, .. } => match slot {
                ResultSlot::Active(slot_idx) => {
                    debug_assert!(slot_idx < values.len(), "pending slot out of range");
                    values[slot_idx] = val;
                }
                ResultSlot::Discarded => {}
            },
            Self::Bubbled => match slot {
                ResultSlot::Active(_) | ResultSlot::Discarded => {}
            },
        }
    }

    #[inline]
    pub(super) fn bubble(&mut self) {
        *self = Self::Bubbled;
    }

    #[inline]
    pub(super) fn into_object_result(self) -> Result<Value, NullBubble> {
        match self {
            Self::Building(map) => Ok(Value::Object(map)),
            Self::BuildingKeyed { keys, values } => {
                Ok(Value::Object(OrderedMap::from_shared_keys(keys, values)))
            }
            Self::Bubbled => Err(NullBubble),
        }
    }

    #[inline]
    fn into_list_item(self, item_non_null: bool, list_bubbled: &mut bool) -> Value {
        match self {
            Self::Building(map) => Value::Object(map),
            Self::BuildingKeyed { keys, values } => {
                Value::Object(OrderedMap::from_shared_keys(keys, values))
            }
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

/// Event driving [`SiblingEnd::on_event`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SiblingEndEvent {
    /// This sibling's wrapped future returned `Poll::Ready`.
    Resolved,
    /// The batch was cancelled before this sibling resolved.
    Cancelled,
}

/// Lifecycle of one pending wrapped sibling's deferred `on_field_end`
/// callbacks. The payload (a [`PendingFieldEnd`] in the executor) lives only
/// on [`Self::AwaitingResolve`], so it can be handed out at most once.
enum SiblingEnd<T> {
    /// No `on_field_start` callback ran for this sibling in this layer.
    NoCallbacks,
    /// `on_field_start` ran; awaiting this sibling's wrapped future.
    AwaitingResolve(T),
    /// Terminal: the end was handed out on resolution, or discarded on
    /// cancellation.
    Ended,
}

impl<T> SiblingEnd<T> {
    /// The single transition of one sibling's end. Returns the payload to
    /// fire only on `AwaitingResolve --Resolved--> Ended`; `Cancelled` drops
    /// it without firing, and every event in `NoCallbacks` / `Ended`
    /// (duplicates, resolve-after-cancel, cancel-after-resolve) is a no-op.
    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    fn on_event(&mut self, event: SiblingEndEvent) -> Option<T> {
        match std::mem::replace(self, Self::Ended) {
            Self::NoCallbacks => {
                *self = Self::NoCallbacks;
                match event {
                    SiblingEndEvent::Resolved | SiblingEndEvent::Cancelled => None,
                }
            }
            Self::AwaitingResolve(end) => match event {
                SiblingEndEvent::Resolved => Some(end),
                SiblingEndEvent::Cancelled => None,
            },
            Self::Ended => match event {
                SiblingEndEvent::Resolved | SiblingEndEvent::Cancelled => None,
            },
        }
    }

    #[inline]
    const fn is_awaiting(&self) -> bool {
        matches!(self, Self::AwaitingResolve(_))
    }
}

/// Batch container for the pending siblings' [`SiblingEnd`]s, indexed like
/// the batch's pending resolves.
///
/// Stays [`Self::Untracked`] with no heap allocation until some sibling has
/// deferred callbacks (so the `has_field_callbacks() == false` path never
/// allocates).
enum PendingFieldEnds<T> {
    /// No sibling pushed so far has deferred callbacks.
    Untracked,
    /// One entry per pushed sibling.
    Tracked(Vec<SiblingEnd<T>>),
}

impl<T> PendingFieldEnds<T> {
    #[inline]
    const fn new() -> Self {
        Self::Untracked
    }

    /// Record the next pending sibling; `len` is the number of siblings
    /// pushed before it.
    #[cfg(test)]
    #[inline]
    fn push(&mut self, len: usize, end: Option<T>) {
        self.push_with_cap(len, len + 1, end);
    }

    /// Like [`Self::push`], pre-allocating `cap_hint` slots when transitioning
    /// from [`Self::Untracked`] to [`Self::Tracked`] so large async lists
    /// avoid repeated reallocations.
    #[inline]
    fn push_with_cap(&mut self, len: usize, cap_hint: usize, end: Option<T>) {
        match self {
            Self::Untracked => {
                if let Some(end) = end {
                    let mut v = Vec::with_capacity(cap_hint.max(len + 1));
                    v.resize_with(len, || SiblingEnd::NoCallbacks);
                    v.push(SiblingEnd::AwaitingResolve(end));
                    *self = Self::Tracked(v);
                }
            }
            Self::Tracked(v) => {
                debug_assert_eq!(v.len(), len);
                v.push(end.map_or(SiblingEnd::NoCallbacks, SiblingEnd::AwaitingResolve));
            }
        }
    }

    /// Sibling `idx` resolved: the end to fire now, at most once.
    #[inline]
    fn take_on_resolve(&mut self, idx: usize) -> Option<T> {
        match self {
            Self::Untracked => None,
            Self::Tracked(v) => v
                .get_mut(idx)
                .and_then(|s| s.on_event(SiblingEndEvent::Resolved)),
        }
    }

    /// The batch was cancelled before polling: drop every unfired end.
    #[inline]
    fn cancel_all(&mut self) {
        match self {
            Self::Untracked => {}
            Self::Tracked(v) => {
                for s in v {
                    drop(s.on_event(SiblingEndEvent::Cancelled));
                }
            }
        }
    }

    #[inline]
    fn all_finished(&self) -> bool {
        match self {
            Self::Untracked => true,
            Self::Tracked(v) => !v.iter().any(SiblingEnd::is_awaiting),
        }
    }
}

struct WrappedFieldMeta<'a> {
    response_name: &'a str,
    field_name: &'a str,
    nodes: FieldNodes<'a>,
    field_def: Option<&'a FieldDef>,
    named_return_type: Option<&'a TypeDef>,
    leaf_kind: LeafKind<'a>,
    child_selection: Option<Arc<CompiledSelection<'a>>>,
    location: Option<SourceLocation>,
    dispatch: ObjectFieldDispatch,
}

/// How one field of a wrapped object reaches its value (the object-path
/// counterpart of [`FieldBypass`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ObjectFieldDispatch {
    /// Plain default field that no wrapper wraps and no field callback
    /// observes: read straight from the parent value.
    BypassDefault,
    /// No wrapper wraps this field, but it still runs a custom resolver,
    /// introspection, argument coercion or field callbacks.
    Unwrapped,
    /// At least one field wrapper wraps this field.
    Wrapped,
}

impl WrappedFieldMeta<'_> {
    #[inline]
    const fn needs_path_entry(&self) -> bool {
        self.field_def.is_some()
            && match self.dispatch {
                ObjectFieldDispatch::BypassDefault => false,
                ObjectFieldDispatch::Unwrapped | ObjectFieldDispatch::Wrapped => true,
            }
    }
}

struct WrappedFieldEntry<'a> {
    meta: WrappedFieldMeta<'a>,
    coerced_args: CoercedFieldArgs,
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

fn coerce_single_field_args(ctx: &ExecCtx<'_>, cf: &CollectedField<'_>) -> CoercedFieldArgs {
    let field_def = cf.field_def?;
    if field_def.arguments.is_empty() {
        return None;
    }
    if let Some(pre) = &cf.pre_coerced_args {
        return Some(match pre {
            Ok(args) => Ok(args.clone()),
            Err(err) => Err((**err).clone()),
        });
    }
    match coerce_argument_values(
        ctx.schema,
        &field_def.arguments,
        &cf.nodes.first().arguments,
        ctx.variables,
        ctx.source,
    ) {
        Ok(args) => Some(Ok(args)),
        Err(err) => Some(Err(*err)),
    }
}

fn coerce_args_for_fields<'a, T>(
    ctx: &'a ExecCtx<'a>,
    items: &[T],
    any_args: bool,
    mut field_info: impl FnMut(
        &T,
    ) -> (
        Option<&'a FieldDef>,
        &'a ast::Field,
        Option<&Result<OrderedMap<String, Value>, Box<GraphQLError>>>,
    ),
) -> Option<Vec<CoercedFieldArgs>> {
    if !any_args {
        return None;
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let (field_def, field_node, pre) = field_info(item);
        let Some(field_def) = field_def else {
            out.push(None);
            continue;
        };
        if field_def.arguments.is_empty() {
            out.push(None);
            continue;
        }
        if let Some(pre) = pre {
            out.push(Some(match pre {
                Ok(args) => Ok(args.clone()),
                Err(err) => Err((**err).clone()),
            }));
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

type ResolveFut<'a> = dyn std::future::Future<Output = ResolvedFieldResult> + Send + 'a;
type CompFut<'a> = dyn std::future::Future<Output = FieldOutcome> + Send + 'a;
type ResolveJoin<'a> = JoinAll<ResolveFut<'a>>;
type CompJoin<'a> = JoinAll<CompFut<'a>>;
type ResolveOutputs<'a> = JoinAllOutputs<ResolveFut<'a>>;
type CompOutputs<'a> = JoinAllOutputs<CompFut<'a>>;

/// [`poll_resolves_and_comps`] while both pending sibling resolves and
/// already-started child completions are in flight: each finished half's
/// output lives only on the variant that still waits for the other half.
enum ResolvesAndCompsState<'r, 'c> {
    Both {
        resolves: ResolveJoin<'r>,
        comps: CompJoin<'c>,
    },
    OnlyComps {
        resolved: ResolveOutputs<'r>,
        comps: CompJoin<'c>,
    },
    OnlyResolves {
        resolves: ResolveJoin<'r>,
        comp_outcomes: CompOutputs<'c>,
    },
    Done,
}

impl<'r, 'c> ResolvesAndCompsState<'r, 'c> {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll_step(
        &mut self,
        cx: &mut std::task::Context<'_>,
        end_field: &mut impl FnMut(usize, &ResolvedFieldResult),
    ) -> std::task::Poll<(ResolveOutputs<'r>, CompOutputs<'c>)> {
        use std::task::Poll;
        // Move the joins out before polling so an unwind (a panicking
        // resolver or `on_field_end`) leaves `Done` and drops both batches.
        match std::mem::replace(self, Self::Done) {
            Self::Both {
                mut resolves,
                mut comps,
            } => {
                let res_poll = resolves.poll_with(cx, &mut *end_field);
                let comp_poll = std::pin::Pin::new(&mut comps).poll(cx);
                match (res_poll, comp_poll) {
                    (Poll::Ready(resolved), Poll::Ready(comp_outcomes)) => {
                        Poll::Ready((resolved, comp_outcomes))
                    }
                    (Poll::Ready(resolved), Poll::Pending) => {
                        *self = Self::OnlyComps { resolved, comps };
                        Poll::Pending
                    }
                    (Poll::Pending, Poll::Ready(comp_outcomes)) => {
                        *self = Self::OnlyResolves {
                            resolves,
                            comp_outcomes,
                        };
                        Poll::Pending
                    }
                    (Poll::Pending, Poll::Pending) => {
                        *self = Self::Both { resolves, comps };
                        Poll::Pending
                    }
                }
            }
            Self::OnlyComps {
                resolved,
                mut comps,
            } => match std::pin::Pin::new(&mut comps).poll(cx) {
                Poll::Ready(comp_outcomes) => Poll::Ready((resolved, comp_outcomes)),
                Poll::Pending => {
                    *self = Self::OnlyComps { resolved, comps };
                    Poll::Pending
                }
            },
            Self::OnlyResolves {
                mut resolves,
                comp_outcomes,
            } => match resolves.poll_with(cx, &mut *end_field) {
                Poll::Ready(resolved) => Poll::Ready((resolved, comp_outcomes)),
                Poll::Pending => {
                    *self = Self::OnlyResolves {
                        resolves,
                        comp_outcomes,
                    };
                    Poll::Pending
                }
            },
            // Only reachable by polling the `poll_fn` again after `Ready`
            // (or after an unwind out of a poll), which `Future` forbids.
            Self::Done => panic!("poll_resolves_and_comps polled after completion"),
        }
    }
}

/// Poll pending sibling resolves (firing `end_field` as each finishes) and any
/// already-started child completions concurrently so `DataLoader` waves batch
/// across both.
async fn poll_resolves_and_comps<'r, 'c>(
    mut pending_resolves: ResolveJoin<'r>,
    pending_comps: Vec<BoxFuture<'c, FieldOutcome>>,
    mut end_field: impl FnMut(usize, &ResolvedFieldResult),
) -> (ResolveOutputs<'r>, Option<CompOutputs<'c>>) {
    if pending_resolves.is_empty() {
        if pending_comps.is_empty() {
            return (JoinAllOutputs::empty(), None);
        }
        return (
            JoinAllOutputs::empty(),
            Some(JoinAll::new(pending_comps).await),
        );
    }
    if pending_comps.is_empty() {
        let res = std::future::poll_fn(|cx| pending_resolves.poll_with(cx, &mut end_field)).await;
        return (res, None);
    }

    let mut state = ResolvesAndCompsState::Both {
        resolves: pending_resolves,
        comps: JoinAll::new(pending_comps),
    };
    let (resolved, comp_outcomes) =
        std::future::poll_fn(|cx| state.poll_step(cx, &mut end_field)).await;
    (resolved, Some(comp_outcomes))
}

#[inline]
fn apply_object_comp_outcomes(
    result: &mut ObjectResult,
    slots: Vec<ResultSlot>,
    outcomes: impl IntoIterator<Item = FieldOutcome>,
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
    object_type: &'a ObjectType,
    parent_value: &Value,
    collected: &[CollectedField<'a>],
    field_depth: usize,
) -> Vec<WrappedFieldEntry<'a>> {
    let mut entries = Vec::with_capacity(collected.len());
    for cf in collected {
        let has_args = cf.field_def.is_some_and(|fd| !fd.arguments.is_empty());
        let is_wrapped = cf.field_def.is_some_and(|fd| {
            any_wrapper_wraps_field(
                ctx.instrumentations,
                ctx.request_states,
                ctx.field_mask,
                object_type,
                fd,
                cf.resolver.is_some(),
                field_depth,
                parent_value,
            )
        });
        let dispatch = if is_wrapped {
            ObjectFieldDispatch::Wrapped
        } else if ctx.has_field_callbacks
            || cf.resolver.is_some()
            || cf.is_introspection
            || has_args
        {
            ObjectFieldDispatch::Unwrapped
        } else {
            ObjectFieldDispatch::BypassDefault
        };
        entries.push(WrappedFieldEntry {
            meta: WrappedFieldMeta {
                response_name: cf.response_name,
                field_name: cf.field_name,
                nodes: cf.nodes.clone_ref(),
                field_def: cf.field_def,
                named_return_type: cf.named_return_type,
                leaf_kind: cf.leaf_kind,
                child_selection: cf.child_selection.clone(),
                location: ctx.location(cf.nodes.first().span),
                dispatch,
            },
            coerced_args: coerce_single_field_args(ctx, cf),
            base: WrappedFieldBase {
                field_name: cf.field_name,
                is_introspection: cf.is_introspection,
                resolver: cf.resolver,
                root_field_local: ctx.root_field_local,
            },
        });
    }
    entries
}

type PendingObjectResolveMeta = (ResultSlot, usize, ListFieldPath);
type ResolvedFieldResult = Result<ResolvedValue, crate::error::FieldError>;

struct WrappedObjectState<'a, 'b> {
    result: &'b mut ObjectResult,
    pending_comp_slots: &'b mut Vec<ResultSlot>,
    pending_comps: &'b mut Vec<BoxFuture<'a, FieldOutcome>>,
}

/// Dispatch one field of a wrapped object: runs unwrapped custom resolvers via
/// `resolve_taking_args` (moving owned coerced arguments without cloning), and
/// all other fields through `run_field_layer_root`.
#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
fn dispatch_wrapped_object_entry<'a, 'r>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_val: &'r Value,
    owned_local: &'r LocalContext,
    field_path_slice: &'r [PathSegment],
    empty_args: &'r OrderedMap<String, Value>,
    meta: &'r WrappedFieldMeta<'a>,
    coerced_args: &'r mut CoercedFieldArgs,
    base: &'r mut WrappedFieldBase<'a>,
    field_def: &'a FieldDef,
    result: &mut ObjectResult,
) -> Option<FieldLayerStep<'r>>
where
    'a: 'r,
{
    if let Some(Err(err_template)) = coerced_args.as_ref() {
        let mut err = err_template.clone();
        err.path = field_path_slice.to_vec();
        if err.locations.is_empty()
            && let Some(loc) = meta.location
        {
            err.locations.push(loc);
        }
        ctx.push_error(err);
        if field_def.ty.is_non_null() {
            result.bubble();
        } else {
            result.push_value(meta.response_name, Value::Null);
        }
        return None;
    }

    // Fast path for unwrapped custom resolvers in a mixed wrapped object:
    // move owned coerced arguments directly into `resolve_taking_args` with
    // zero deep clones (e.g., `_entities` alongside a wrapped sibling field).
    if meta.dispatch == ObjectFieldDispatch::Unwrapped
        && let Some(resolver) = base.resolver
    {
        let inst_states = if ctx.has_field_callbacks {
            let mut inst_ctx = FieldInstrumentationContext {
                execution_id: ctx.execution_id,
                parent_type: object_type,
                field_def,
                response_name: meta.response_name,
                path: field_path_slice,
                has_custom_resolver: true,
                data: ctx.data,
                local_context: owned_local,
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

        let owned_args = match coerced_args.take() {
            Some(Ok(args)) => Some(args),
            Some(Err(_)) => unreachable!("coercion error handled above"),
            None => None,
        };
        let resolve_fut = if let Some(owned_args) = owned_args {
            let rctx_empty = ResolveContext {
                schema: ctx.schema,
                parent: parent_val,
                parent_type: object_type,
                field_def,
                field_node: meta.nodes.first(),
                field_nodes: meta.nodes.as_slice(),
                arguments: empty_args,
                variables: ctx.variables,
                extensions: ctx.extensions,
                path: field_path_slice,
                data: ctx.data,
                local_context: owned_local,
                operation: ctx.operation,
                fragments: ctx.fragments,
                errors: &ctx.errors,
                response_headers: &ctx.response_headers,
            };
            match resolver.resolve_taking_args(rctx_empty, owned_args) {
                Ok(fut) => fut,
                Err(returned_args) => {
                    let stored = coerced_args.insert(Ok(returned_args));
                    let Ok(args_ref) = stored else { unreachable!() };
                    let rctx = ResolveContext {
                        schema: ctx.schema,
                        parent: parent_val,
                        parent_type: object_type,
                        field_def,
                        field_node: meta.nodes.first(),
                        field_nodes: meta.nodes.as_slice(),
                        arguments: args_ref,
                        variables: ctx.variables,
                        extensions: ctx.extensions,
                        path: field_path_slice,
                        data: ctx.data,
                        local_context: owned_local,
                        operation: ctx.operation,
                        fragments: ctx.fragments,
                        errors: &ctx.errors,
                        response_headers: &ctx.response_headers,
                    };
                    resolver.resolve(rctx)
                }
            }
        } else {
            let rctx = ResolveContext {
                schema: ctx.schema,
                parent: parent_val,
                parent_type: object_type,
                field_def,
                field_node: meta.nodes.first(),
                field_nodes: meta.nodes.as_slice(),
                arguments: empty_args,
                variables: ctx.variables,
                extensions: ctx.extensions,
                path: field_path_slice,
                data: ctx.data,
                local_context: owned_local,
                operation: ctx.operation,
                fragments: ctx.fragments,
                errors: &ctx.errors,
                response_headers: &ctx.response_headers,
            };
            resolver.resolve(rctx)
        };

        let deferred = DeferredFieldEnds::from_full_start(ctx.instrumentations.len(), inst_states);
        return Some(match resolve_fut.into_step() {
            ResolveStep::Ready(res) => {
                if let Some(ends) = deferred {
                    ends.finish(
                        ctx.instrumentations,
                        ctx.request_states,
                        ctx.field_cb_mask,
                        meta.location,
                        ctx.execution_id,
                        object_type,
                        field_def,
                        meta.response_name,
                        true,
                        field_path_slice,
                        ctx.data,
                        owned_local,
                        ctx.extensions,
                        &res,
                    );
                }
                FieldLayerStep::Ready(res)
            }
            ResolveStep::Pending(fut) => FieldLayerStep::Pending { fut, deferred },
        });
    }

    let arguments = match coerced_args.as_ref() {
        Some(Ok(args)) => args,
        Some(Err(_)) => unreachable!("coercion error handled above"),
        None => empty_args,
    };
    let rctx = ResolveContext {
        schema: ctx.schema,
        parent: parent_val,
        parent_type: object_type,
        field_def,
        field_node: meta.nodes.first(),
        field_nodes: meta.nodes.as_slice(),
        arguments,
        variables: ctx.variables,
        extensions: ctx.extensions,
        path: field_path_slice,
        data: ctx.data,
        local_context: owned_local,
        operation: ctx.operation,
        fragments: ctx.fragments,
        errors: &ctx.errors,
        response_headers: &ctx.response_headers,
    };
    let has_custom_resolver = base.resolver.is_some();
    let wrap_ctx = FieldWrapContext {
        execution_id: ctx.execution_id,
        response_name: meta.response_name,
        has_custom_resolver,
        resolve: rctx,
        extensions: ctx.extensions,
        request_resolvers: ctx.request_resolvers,
        request_state: None,
    };
    Some(run_field_layer_root(
        ctx.instrumentations,
        ctx.request_states,
        ctx.field_mask,
        ctx.field_cb_mask,
        meta.location,
        wrap_ctx,
        base,
    ))
}

#[inline]
#[expect(clippy::too_many_arguments)]
fn apply_wrapped_object_ready<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    saved_parent_path: &SavedPath<'a>,
    owned_local: &LocalContext,
    meta: &WrappedFieldMeta<'a>,
    field_def: &'a FieldDef,
    res: ResolvedFieldResult,
    state: &mut WrappedObjectState<'a, '_>,
) {
    if let Ok(rv) = &res
        && !matches!(meta.leaf_kind, LeafKind::NotLeaf)
        && is_valid_leaf_fast(meta.leaf_kind, &rv.value)
    {
        let Ok(rv) = res else { unreachable!() };
        state.result.push_value(meta.response_name, rv.value);
        return;
    }
    let parent_node = PathNode::Saved(saved_parent_path.as_slice());
    let mut field_path = ExecPath::Lazy(PathNode::Field(&parent_node, meta.response_name));
    let target = WrappedFieldTarget {
        parent_type: object_type,
        field_def,
        field_name: meta.field_name,
        nodes: &meta.nodes,
        named_return_type: meta.named_return_type,
        leaf_kind: meta.leaf_kind,
        precompiled_children: meta.child_selection.as_deref(),
        location: meta.location,
    };
    match complete_wrapped_field_result(ctx, target, &mut field_path, owned_local, res) {
        StepResult::Ready(FieldOutcome::Value(val)) => {
            state.result.push_value(meta.response_name, val);
        }
        StepResult::Ready(FieldOutcome::Omit) => {}
        StepResult::Ready(FieldOutcome::NullBubble) => state.result.bubble(),
        StepResult::Pending(fut) => {
            let slot = state.result.reserve_slot(meta.response_name);
            state.pending_comp_slots.push(slot);
            state.pending_comps.push(fut);
        }
    }
}

#[inline]
#[expect(clippy::too_many_arguments)]
fn resolve_bypass_default_object_field<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    saved_parent_path: &SavedPath<'a>,
    parent_val: &Value,
    owned_local: &LocalContext,
    meta: &WrappedFieldMeta<'a>,
    field_def: &'a FieldDef,
    state: &mut WrappedObjectState<'a, '_>,
) {
    let raw_val = match parent_val {
        Value::Object(map) => map.get_str(meta.field_name).cloned().unwrap_or(Value::Null),
        Value::Typed(obj) => obj
            .field(meta.field_name)
            .map_or(Value::Null, ObjectField::into_value),
        _ => Value::Null,
    };
    // A subscription event's root field carries its per-item local contexts on
    // this path too (`spec/SubscriptionEventLocal.tla`).
    let local_tree =
        RootFieldLocal::for_default_field(ctx.root_field_local, meta.field_name, || {
            saved_parent_path.as_slice().len() + 1
        });
    apply_wrapped_object_ready(
        ctx,
        object_type,
        saved_parent_path,
        owned_local,
        meta,
        field_def,
        Ok(ResolvedValue::with_local_updates(raw_val, local_tree)),
        state,
    );
}

fn complete_wrapped_object_pending<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    saved_parent_path: &SavedPath<'a>,
    owned_local: &LocalContext,
    entries: &[WrappedFieldEntry<'a>],
    pending: (
        Vec<PendingObjectResolveMeta>,
        impl IntoIterator<Item = ResolvedFieldResult>,
    ),
    state: &mut WrappedObjectState<'a, '_>,
) -> Result<(), NullBubble> {
    let (pending_resolve_meta, resolved_vals) = pending;
    for ((slot, idx, _), res) in pending_resolve_meta.into_iter().zip(resolved_vals) {
        if ctx.is_cancelled() {
            return Err(NullBubble);
        }
        let meta = &entries[idx].meta;
        let field_def = meta.field_def.expect("checked above");
        match res {
            Ok(rv)
                if !matches!(meta.leaf_kind, LeafKind::NotLeaf)
                    && is_valid_leaf_fast(meta.leaf_kind, &rv.value) =>
            {
                state.result.set_slot(slot, rv.value);
            }
            res => {
                let parent_node = PathNode::Saved(saved_parent_path.as_slice());
                let mut field_path =
                    ExecPath::Lazy(PathNode::Field(&parent_node, meta.response_name));
                let target = WrappedFieldTarget {
                    parent_type: object_type,
                    field_def,
                    field_name: meta.field_name,
                    nodes: &meta.nodes,
                    named_return_type: meta.named_return_type,
                    leaf_kind: meta.leaf_kind,
                    precompiled_children: meta.child_selection.as_deref(),
                    location: meta.location,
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
/// moves/clones `parent_value` once per object (never per field), reuses a
/// single `sync_path` buffer while fields resolve synchronously (allocating
/// `flat_paths` only for remaining fields if a field suspends), bypasses
/// unwrapped default fields, moves owned coerced arguments into
/// `resolve_taking_args` for unwrapped custom resolvers, and drives async
/// sibling resolvers and child completions concurrently.
#[cold]
#[inline(never)]
#[expect(clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_wrapped<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    path: &ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let parent_val = match parent_value {
        ValueInput::Owned(v) => v,
        ValueInput::Borrowed(v) => v.clone(),
    };
    let owned_local = local.clone();
    let saved_parent_path = path.to_saved();
    let owned_shared_keys = shared_keys.and_then(|s| s.get_or_init(collected)).cloned();
    let n = collected.len();
    let mut entries = build_wrapped_object_entries(
        ctx,
        object_type,
        &parent_val,
        collected,
        path.field_depth() + 1,
    );

    StepResult::Pending(Box::pin(async move {
        let mut phase = WrappedListPhase::SyncScan;
        if ctx.is_cancelled() {
            let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
            debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
            debug_assert_eq!(action, WrappedListAction::AbortCancelled);
            return Err(NullBubble);
        }

        let empty_args = EMPTY_ARGS;
        let parent_borrowed = saved_parent_path.as_slice();
        let parent_len = parent_borrowed.len();
        let stride = parent_len + 1;
        let mut sync_path: Vec<PathSegment> = Vec::with_capacity(stride);
        push_borrowed_path(&mut sync_path, parent_borrowed);
        sync_path.push(PathSegment::Field(String::new()));

        let mut result = ObjectResult::with_shared_keys(owned_shared_keys.as_ref(), n);
        let mut pending_comp_slots: Vec<ResultSlot> = Vec::new();
        let mut pending_comps: Vec<BoxFuture<'a, FieldOutcome>> = Vec::new();

        let (pending_resolve_meta, resolved_vals) = {
            let mut rem_entries = entries.as_mut_slice();
            let mut idx = 0usize;
            let mut tail_out: Option<(Vec<PendingObjectResolveMeta>, Vec<ResolvedFieldResult>)> =
                None;

            while let Some((entry, rest)) = rem_entries.split_first_mut() {
                if ctx.is_cancelled() {
                    let (next_phase, action) =
                        wrapped_list_transition(phase, WrappedListEvent::Cancel);
                    debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
                    debug_assert_eq!(action, WrappedListAction::AbortCancelled);
                    return Err(NullBubble);
                }
                let Some(field_def) = entry.meta.field_def else {
                    rem_entries = rest;
                    idx += 1;
                    continue;
                };
                if entry.meta.dispatch == ObjectFieldDispatch::BypassDefault {
                    resolve_bypass_default_object_field(
                        ctx,
                        object_type,
                        &saved_parent_path,
                        &parent_val,
                        &owned_local,
                        &entry.meta,
                        field_def,
                        &mut WrappedObjectState {
                            result: &mut result,
                            pending_comp_slots: &mut pending_comp_slots,
                            pending_comps: &mut pending_comps,
                        },
                    );
                    let (next_phase, action) =
                        wrapped_list_transition(phase, WrappedListEvent::FieldReady);
                    debug_assert_eq!(action, WrappedListAction::Continue);
                    phase = next_phase;
                    rem_entries = rest;
                    idx += 1;
                    continue;
                }

                if let PathSegment::Field(name_buf) = &mut sync_path[parent_len] {
                    name_buf.clear();
                    name_buf.push_str(entry.meta.response_name);
                }
                let has_custom_resolver = entry.base.resolver.is_some();
                let entry_location = entry.meta.location;
                let entry_response_name = entry.meta.response_name;
                let ready_res = match dispatch_wrapped_object_entry(
                    ctx,
                    object_type,
                    &parent_val,
                    &owned_local,
                    &sync_path,
                    &empty_args,
                    &entry.meta,
                    &mut entry.coerced_args,
                    &mut entry.base,
                    field_def,
                    &mut result,
                ) {
                    None => {
                        let (next_phase, action) =
                            wrapped_list_transition(phase, WrappedListEvent::FieldReady);
                        debug_assert_eq!(action, WrappedListAction::Continue);
                        phase = next_phase;
                        rem_entries = rest;
                        idx += 1;
                        continue;
                    }
                    Some(FieldLayerStep::Ready(res)) => Some(res),
                    Some(FieldLayerStep::Pending {
                        fut: first_fut,
                        deferred: first_deferred,
                    }) => {
                        let (next_phase, action) =
                            wrapped_list_transition(phase, WrappedListEvent::FieldPending);
                        debug_assert_eq!(action, WrappedListAction::EnterAsyncTail);
                        phase = next_phase;

                        let first_slot = result.reserve_slot(entry_response_name);
                        let first_end = first_deferred.map(|ends| PendingFieldEnd {
                            ends,
                            location: entry_location,
                            field_def,
                            response_name: entry_response_name,
                            has_custom_resolver,
                        });

                        // Build `flat_paths` only for remaining active entries in `rest`.
                        let rem_active = rest.iter().filter(|e| e.meta.needs_path_entry()).count();
                        let mut flat_paths = Vec::with_capacity(rem_active * stride);
                        for e in rest.iter() {
                            if e.meta.needs_path_entry() {
                                push_borrowed_path(&mut flat_paths, parent_borrowed);
                                flat_paths
                                    .push(PathSegment::Field(e.meta.response_name.to_owned()));
                            }
                        }

                        let cap_hint = rem_active + 1;
                        let mut pending_resolve_meta: Vec<PendingObjectResolveMeta> =
                            Vec::with_capacity(cap_hint);
                        let mut pending_ends = PendingFieldEnds::new();
                        let mut pending_resolves: ResolveJoin<'_> =
                            JoinAll::with_capacity(cap_hint);
                        pending_ends.push_with_cap(0, cap_hint, first_end);
                        pending_resolve_meta.push((first_slot, idx, ListFieldPath::FirstSync));
                        pending_resolves.push(first_fut);

                        let mut flat_cursor = 0usize;
                        for (rel_idx, rem_entry) in rest.iter_mut().enumerate() {
                            if ctx.is_cancelled() {
                                pending_ends.cancel_all();
                                let (next_phase, action) =
                                    wrapped_list_transition(phase, WrappedListEvent::Cancel);
                                debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
                                debug_assert_eq!(action, WrappedListAction::AbortCancelled);
                                return Err(NullBubble);
                            }
                            let Some(rem_field_def) = rem_entry.meta.field_def else {
                                continue;
                            };
                            if rem_entry.meta.dispatch == ObjectFieldDispatch::BypassDefault {
                                resolve_bypass_default_object_field(
                                    ctx,
                                    object_type,
                                    &saved_parent_path,
                                    &parent_val,
                                    &owned_local,
                                    &rem_entry.meta,
                                    rem_field_def,
                                    &mut WrappedObjectState {
                                        result: &mut result,
                                        pending_comp_slots: &mut pending_comp_slots,
                                        pending_comps: &mut pending_comps,
                                    },
                                );
                                let (next_phase, action) =
                                    wrapped_list_transition(phase, WrappedListEvent::FieldReady);
                                debug_assert_eq!(action, WrappedListAction::Continue);
                                phase = next_phase;
                                continue;
                            }

                            let flat_idx = flat_cursor;
                            flat_cursor += 1;
                            let field_path_slice =
                                &flat_paths[flat_idx * stride..(flat_idx + 1) * stride];
                            let rem_has_custom = rem_entry.base.resolver.is_some();
                            let rem_location = rem_entry.meta.location;
                            let rem_response_name = rem_entry.meta.response_name;
                            let rem_ready = match dispatch_wrapped_object_entry(
                                ctx,
                                object_type,
                                &parent_val,
                                &owned_local,
                                field_path_slice,
                                &empty_args,
                                &rem_entry.meta,
                                &mut rem_entry.coerced_args,
                                &mut rem_entry.base,
                                rem_field_def,
                                &mut result,
                            ) {
                                None => {
                                    let (next_phase, action) = wrapped_list_transition(
                                        phase,
                                        WrappedListEvent::FieldReady,
                                    );
                                    debug_assert_eq!(action, WrappedListAction::Continue);
                                    phase = next_phase;
                                    continue;
                                }
                                Some(FieldLayerStep::Ready(res)) => Some(res),
                                Some(FieldLayerStep::Pending { fut, deferred }) => {
                                    let (next_phase, action) = wrapped_list_transition(
                                        phase,
                                        WrappedListEvent::FieldPending,
                                    );
                                    debug_assert_eq!(action, WrappedListAction::QueuePending);
                                    phase = next_phase;
                                    let slot = result.reserve_slot(rem_response_name);
                                    let end = deferred.map(|ends| PendingFieldEnd {
                                        ends,
                                        location: rem_location,
                                        field_def: rem_field_def,
                                        response_name: rem_response_name,
                                        has_custom_resolver: rem_has_custom,
                                    });
                                    let pending_idx = pending_resolve_meta.len();
                                    pending_ends.push_with_cap(pending_idx, cap_hint, end);
                                    pending_resolve_meta.push((
                                        slot,
                                        idx + 1 + rel_idx,
                                        ListFieldPath::TailFlat(flat_idx),
                                    ));
                                    pending_resolves.push(fut);
                                    None
                                }
                            };
                            if let Some(res) = rem_ready {
                                let (next_phase, action) =
                                    wrapped_list_transition(phase, WrappedListEvent::FieldReady);
                                debug_assert_eq!(action, WrappedListAction::Continue);
                                phase = next_phase;
                                apply_wrapped_object_ready(
                                    ctx,
                                    object_type,
                                    &saved_parent_path,
                                    &owned_local,
                                    &rem_entry.meta,
                                    rem_field_def,
                                    res,
                                    &mut WrappedObjectState {
                                        result: &mut result,
                                        pending_comp_slots: &mut pending_comp_slots,
                                        pending_comps: &mut pending_comps,
                                    },
                                );
                            }
                        }
                        debug_assert_eq!(flat_cursor, rem_active);

                        if ctx.is_cancelled() {
                            pending_ends.cancel_all();
                            let (next_phase, action) =
                                wrapped_list_transition(phase, WrappedListEvent::Cancel);
                            debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
                            debug_assert_eq!(action, WrappedListAction::AbortCancelled);
                            return Err(NullBubble);
                        }
                        let (next_phase, action) =
                            wrapped_list_transition(phase, WrappedListEvent::ScanExhausted);
                        debug_assert_eq!(action, WrappedListAction::StartPolling);
                        phase = next_phase;

                        let end_field =
                            |i: usize, res: &Result<ResolvedValue, crate::error::FieldError>| {
                                if let Some(end) = pending_ends.take_on_resolve(i) {
                                    let (_, _, path_loc) = pending_resolve_meta[i];
                                    let field_path_slice: &[PathSegment] = match path_loc {
                                        ListFieldPath::FirstSync => &sync_path,
                                        ListFieldPath::TailFlat(flat_idx) => {
                                            &flat_paths[flat_idx * stride..(flat_idx + 1) * stride]
                                        }
                                    };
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
                        tail_out = Some((pending_resolve_meta, resolved.collect()));
                        None
                    }
                };
                if let Some(res) = ready_res {
                    let (next_phase, action) =
                        wrapped_list_transition(phase, WrappedListEvent::FieldReady);
                    debug_assert_eq!(action, WrappedListAction::Continue);
                    phase = next_phase;
                    apply_wrapped_object_ready(
                        ctx,
                        object_type,
                        &saved_parent_path,
                        &owned_local,
                        &entry.meta,
                        field_def,
                        res,
                        &mut WrappedObjectState {
                            result: &mut result,
                            pending_comp_slots: &mut pending_comp_slots,
                            pending_comps: &mut pending_comps,
                        },
                    );
                    rem_entries = rest;
                    idx += 1;
                } else {
                    break;
                }
            }

            if let Some(out) = tail_out {
                out
            } else {
                let (next_phase, action) =
                    wrapped_list_transition(phase, WrappedListEvent::ScanExhausted);
                debug_assert_eq!(action, WrappedListAction::StartCompleting);
                phase = next_phase;
                (Vec::new(), Vec::new())
            }
        };

        if matches!(phase, WrappedListPhase::Polling) {
            if ctx.is_cancelled() {
                let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
                debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
                debug_assert_eq!(action, WrappedListAction::AbortCancelled);
                return Err(NullBubble);
            }
            let (next_phase, action) =
                wrapped_list_transition(phase, WrappedListEvent::PollFinished);
            debug_assert_eq!(action, WrappedListAction::StartCompleting);
            phase = next_phase;
        }

        if !pending_resolve_meta.is_empty() {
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
        }

        if !pending_comps.is_empty() {
            if ctx.is_cancelled() {
                let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
                debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
                debug_assert_eq!(action, WrappedListAction::AbortCancelled);
                return Err(NullBubble);
            }
            let outcomes = JoinAll::new(pending_comps).await;
            apply_object_comp_outcomes(&mut result, pending_comp_slots, outcomes);
        }

        let (done_phase, done_action) =
            wrapped_list_transition(phase, WrappedListEvent::CompsFinished);
        debug_assert_eq!(done_phase, WrappedListPhase::Done);
        debug_assert_eq!(done_action, WrappedListAction::Finish);

        result.into_object_result()
    }))
}

/// Whether a collected field in a wrapped object list can bypass
/// `run_field_layer_root` and read directly from the parent value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FieldBypass {
    /// Cannot bypass `run_field_layer_root` (field callbacks are active, the
    /// field has a custom resolver / introspection / arguments, or `> 64`
    /// instrumentations are active and at least one wrapper's `wraps_field`
    /// matched this field).
    Never,
    /// Plain default field with no schema-matching [`crate::FieldWrapper`];
    /// always bypasses `run_field_layer_root` and needs no `sync_paths` buffer.
    Always,
    /// Plain default field matching the active `FIELD` wrapper indices in
    /// `field_mask` (`<= 64` instrumentations, non-zero); bypasses
    /// `run_field_layer_root` for an item iff `(field_mask & item_mask) == 0`.
    WhenUnwrapped(NonZeroU64),
}

/// Cached per-item `wraps_parent` bitmasks for remaining list items in
/// [`finish_wrapped_list_async_tail`].
enum RemItemWrappers {
    /// No field uses per-item `wraps_parent` bypass (`list_wrapper_mask == 0`).
    None,
    /// Cached bitmask per remaining item (`offset` into
    /// `parent_items[first.item_idx + 1..]`).
    PerItem(Vec<u64>),
}

impl RemItemWrappers {
    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    fn get(&self, offset: usize) -> u64 {
        match self {
            Self::None => 0,
            Self::PerItem(masks) => masks[offset],
        }
    }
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
    /// Per-item bypass strategy for this field.
    bypass: FieldBypass,
}

impl WrappedFieldTemplate<'_> {
    /// `true` when at least one item in the list may enter
    /// `run_field_layer_root` for this field and therefore needs a reusable
    /// `sync_paths` buffer.
    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    const fn needs_wrapped_entry(&self) -> bool {
        self.field_def.is_some()
            && match self.bypass {
                FieldBypass::Always => false,
                FieldBypass::Never | FieldBypass::WhenUnwrapped(_) => true,
            }
    }

    /// `true` when this field can read directly from the parent value for an
    /// item with `item_wrapper_mask`, bypassing `run_field_layer_root`.
    #[deny(clippy::wildcard_enum_match_arm)]
    #[inline]
    const fn bypass_for_item(&self, item_wrapper_mask: u64) -> bool {
        match self.bypass {
            FieldBypass::Never => false,
            FieldBypass::Always => true,
            FieldBypass::WhenUnwrapped(field_mask) => (field_mask.get() & item_wrapper_mask) == 0,
        }
    }

    /// `true` when this field enters `run_field_layer_root` for an item with
    /// `item_wrapper_mask` and therefore needs a tail path slice and
    /// [`WrappedFieldBase`] entry.
    #[inline]
    const fn needs_wrapped_entry_for_item(&self, item_wrapper_mask: u64) -> bool {
        self.field_def.is_some() && !self.bypass_for_item(item_wrapper_mask)
    }
}

#[inline]
fn compute_item_wrappers(ctx: &ExecCtx<'_>, list_wrapper_mask: u64, parent_val: &Value) -> u64 {
    let mut active = 0u64;
    let mut bits = list_wrapper_mask;
    while bits != 0 {
        let i = bits.trailing_zeros() as usize;
        bits &= bits - 1;
        if ctx.instrumentations[i]
            .field_wrapper()
            .is_some_and(|w| w.wraps_parent(parent_val))
        {
            active |= 1u64 << i;
        }
    }
    active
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
    outcomes: impl IntoIterator<Item = FieldOutcome>,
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

fn plain_default_field_bypass(
    ctx: &ExecCtx<'_>,
    item_obj: &ObjectType,
    field_def: &FieldDef,
    field_depth: usize,
) -> FieldBypass {
    if !ctx.has_field_wrappers {
        return FieldBypass::Always;
    }
    if ctx.instrumentations.len() <= 64 {
        let mut mask = 0u64;
        let mut bits = ctx.field_mask;
        while bits != 0 {
            let i = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            if ctx.instrumentations[i]
                .field_wrapper()
                .is_some_and(|w| w.wraps_field(item_obj, field_def, false, field_depth))
            {
                mask |= 1u64 << i;
            }
        }
        return NonZeroU64::new(mask).map_or(FieldBypass::Always, FieldBypass::WhenUnwrapped);
    }
    let any = ctx.instrumentations.iter().enumerate().any(|(i, inst)| {
        ctx.request_states.is_active(i)
            && inst.phases().contains(InstrumentationPhases::FIELD)
            && inst
                .field_wrapper()
                .is_some_and(|w| w.wraps_field(item_obj, field_def, false, field_depth))
    });
    if any {
        FieldBypass::Never
    } else {
        FieldBypass::Always
    }
}

fn build_wrapped_field_templates<'a>(
    ctx: &'a ExecCtx<'a>,
    item_obj: &'a ObjectType,
    collected: &[CollectedField<'a>],
    field_depth: usize,
) -> (Vec<WrappedFieldTemplate<'a>>, u64, bool) {
    let mut templates = Vec::with_capacity(collected.len());
    let mut any_args = false;
    let mut list_wrapper_mask = 0u64;
    for cf in collected {
        let has_args = cf.field_def.is_some_and(|fd| !fd.arguments.is_empty());
        if has_args {
            any_args = true;
        }
        let plain_default =
            !ctx.has_field_callbacks && cf.resolver.is_none() && !cf.is_introspection && !has_args;
        let bypass = if !plain_default {
            FieldBypass::Never
        } else if let Some(fd) = cf.field_def {
            let b = plain_default_field_bypass(ctx, item_obj, fd, field_depth);
            if let FieldBypass::WhenUnwrapped(m) = b {
                list_wrapper_mask |= m.get();
            }
            b
        } else {
            FieldBypass::Always
        };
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
            bypass,
        });
    }
    (templates, list_wrapper_mask, any_args)
}

fn build_remaining_list_buffers<'a>(
    env: &WrappedListTailEnv<'a, '_>,
    first: &FirstPendingListField<'_, 'a>,
) -> (
    Vec<PathSegment>,
    Vec<WrappedFieldBase<'a>>,
    RemItemWrappers,
    usize,
) {
    let ctx = env.ctx;
    let templates = env.templates;
    let rem_this_item = templates[first.f_idx + 1..]
        .iter()
        .filter(|t| t.needs_wrapped_entry_for_item(first.item_wrappers))
        .count();

    let rem_slice = &env.parent_items[first.item_idx + 1..];
    let mut rem_item_wrappers = if env.list_wrapper_mask == 0 {
        RemItemWrappers::None
    } else {
        RemItemWrappers::PerItem(Vec::with_capacity(rem_slice.len()))
    };
    let mut rem_other_items = 0usize;
    for item in rem_slice {
        if item.is_null() {
            if let RemItemWrappers::PerItem(masks) = &mut rem_item_wrappers {
                masks.push(0);
            }
            continue;
        }
        let iw = compute_item_wrappers(ctx, env.list_wrapper_mask, item);
        if let RemItemWrappers::PerItem(masks) = &mut rem_item_wrappers {
            masks.push(iw);
        }
        rem_other_items += templates
            .iter()
            .filter(|t| t.needs_wrapped_entry_for_item(iw))
            .count();
    }
    let rem_total = rem_this_item + rem_other_items;

    let mut flat_paths = Vec::with_capacity(rem_total * env.stride);
    let mut bases = Vec::with_capacity(rem_total);
    let push_entry = |flat_paths: &mut Vec<PathSegment>,
                      bases: &mut Vec<WrappedFieldBase<'a>>,
                      idx: usize,
                      t: &WrappedFieldTemplate<'a>| {
        push_borrowed_path(flat_paths, env.list_borrowed);
        flat_paths.push(PathSegment::Index(idx));
        flat_paths.push(PathSegment::Field(t.response_name.to_owned()));
        bases.push(WrappedFieldBase {
            field_name: t.field_name,
            is_introspection: t.is_introspection,
            resolver: t.resolver,
            root_field_local: ctx.root_field_local,
        });
    };
    for t in &templates[first.f_idx + 1..] {
        if t.needs_wrapped_entry_for_item(first.item_wrappers) {
            push_entry(&mut flat_paths, &mut bases, first.item_idx, t);
        }
    }
    for (offset, item) in rem_slice.iter().enumerate() {
        if item.is_null() {
            continue;
        }
        let iw = rem_item_wrappers.get(offset);
        let rem_item_idx = first.item_idx + 1 + offset;
        for t in templates {
            if t.needs_wrapped_entry_for_item(iw) {
                push_entry(&mut flat_paths, &mut bases, rem_item_idx, t);
            }
        }
    }
    (flat_paths, bases, rem_item_wrappers, rem_total)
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
    resolved_vals: impl IntoIterator<Item = Result<ResolvedValue, crate::error::FieldError>>,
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
    item_wrappers: u64,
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
    list_wrapper_mask: u64,
    shared_keys: Option<&'b Arc<[String]>>,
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

    let (flat_paths, mut bases, rem_item_wrappers, rem_total) =
        build_remaining_list_buffers(&env, &first);

    let cap_hint = rem_total + 1;
    let mut pending_resolve_meta: Vec<PendingListResolveMeta> = Vec::with_capacity(cap_hint);
    let mut pending_ends = PendingFieldEnds::new();

    let resolved_vals = {
        let mut pending_resolves: ResolveJoin<'_> = JoinAll::with_capacity(cap_hint);
        pending_ends.push_with_cap(0, cap_hint, first.end);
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
            let cur_item_wrappers = if cur_item_idx == first.item_idx {
                first.item_wrappers
            } else {
                rem_item_wrappers.get(cur_item_idx - (first.item_idx + 1))
            };
            let mut item_result = cur_item_result
                .take()
                .unwrap_or_else(|| ObjectResult::with_shared_keys(env.shared_keys, n));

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
                if ctpl.bypass_for_item(cur_item_wrappers) {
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
                    extensions: ctx.extensions,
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
                    request_resolvers: ctx.request_resolvers,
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
                        pending_ends.push_with_cap(pending_idx, cap_hint, end);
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
#[expect(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) fn execute_list_objects_wrapped<'a>(
    ctx: &'a ExecCtx<'a>,
    meta: WrappedListMeta<'a>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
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
    let (templates, list_wrapper_mask, any_args) =
        build_wrapped_field_templates(ctx, meta.item_obj, collected, path.field_depth() + 1);
    let owned_shared_keys: Option<Arc<[String]>> = shared_keys
        .and_then(|s| s.get_or_init(collected))
        .cloned()
        .or_else(|| {
            let active_count = templates.iter().filter(|t| t.field_def.is_some()).count();
            if (2..=crate::map::INDEX_THRESHOLD).contains(&active_count) {
                Some(
                    templates
                        .iter()
                        .filter(|t| t.field_def.is_some())
                        .map(|t| t.response_name.to_owned())
                        .collect(),
                )
            } else {
                None
            }
        });
    // Coerce each field's arguments ONCE for the whole list (reusing any
    // pre-coerced arguments already attached to `collected`); if a field's
    // arguments fail coercion, record its error per non-null item below.
    let coerced_args = coerce_args_for_fields(ctx, collected, any_args, |cf| {
        (cf.field_def, cf.nodes.first(), cf.pre_coerced_args.as_ref())
    });

    StepResult::Pending(Box::pin(async move {
        let mut phase = WrappedListPhase::SyncScan;
        if ctx.is_cancelled() {
            let (next_phase, action) = wrapped_list_transition(phase, WrappedListEvent::Cancel);
            debug_assert_eq!(next_phase, WrappedListPhase::Cancelled);
            debug_assert_eq!(action, WrappedListAction::AbortCancelled);
            return Err(NullBubble);
        }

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
            let item_wrappers = compute_item_wrappers(ctx, list_wrapper_mask, parent_val);
            let mut item_result = ObjectResult::with_shared_keys(owned_shared_keys.as_ref(), n);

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

                if tpl.bypass_for_item(item_wrappers) {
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
                    extensions: ctx.extensions,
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
                    request_resolvers: ctx.request_resolvers,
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
                                list_wrapper_mask,
                                shared_keys: owned_shared_keys.as_ref(),
                                coerced_args: coerced_args.as_deref(),
                                parent_items: &parent_items,
                                resolved_item_locals: resolved_item_locals.as_deref(),
                                owned_local: &owned_local,
                            },
                            next_phase,
                            FirstPendingListField {
                                item_idx,
                                f_idx,
                                item_wrappers,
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
            extensions: ctx.extensions,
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
            request_resolvers: ctx.request_resolvers,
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
        FieldOutcome, ObjectResult, PendingFieldEnds, ResultSlot, SiblingEnd, SiblingEndEvent,
        WrappedListAction, WrappedListEvent, WrappedListPhase, poll_resolves_and_comps,
        wrapped_list_transition,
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

    /// Counts how many payloads were dropped without being handed out.
    struct DropProbe(Arc<AtomicUsize>);

    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn sibling_end_hands_out_its_end_at_most_once_under_hostile_sequences() {
        use SiblingEndEvent::{Cancelled, Resolved};

        // Resolve fires once; duplicate resolve and late cancel are no-ops.
        let mut s = SiblingEnd::AwaitingResolve(7u32);
        assert_eq!(s.on_event(Resolved), Some(7));
        assert!(matches!(s, SiblingEnd::Ended));
        assert_eq!(s.on_event(Resolved), None);
        assert_eq!(s.on_event(Cancelled), None);
        assert!(matches!(s, SiblingEnd::Ended));

        // Cancel drops the end without handing it out; resolve-after-cancel
        // never fires it.
        let dropped = Arc::new(AtomicUsize::new(0));
        let mut s = SiblingEnd::AwaitingResolve(DropProbe(Arc::clone(&dropped)));
        assert!(s.on_event(Cancelled).is_none());
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert!(s.on_event(Resolved).is_none());
        assert!(s.on_event(Cancelled).is_none());
        assert_eq!(dropped.load(Ordering::SeqCst), 1);

        // A sibling without callbacks stays without callbacks.
        let mut s = SiblingEnd::<u32>::NoCallbacks;
        assert_eq!(s.on_event(Resolved), None);
        assert_eq!(s.on_event(Cancelled), None);
        assert!(matches!(s, SiblingEnd::NoCallbacks));
    }

    #[test]
    fn pending_field_ends_stays_untracked_without_callbacks() {
        let mut ends = PendingFieldEnds::<u32>::new();
        for i in 0..4 {
            ends.push(i, None);
        }
        assert!(matches!(ends, PendingFieldEnds::Untracked));
        assert_eq!(ends.take_on_resolve(0), None);
        assert!(ends.all_finished());
        ends.cancel_all();
        assert!(matches!(ends, PendingFieldEnds::Untracked));
    }

    #[test]
    fn pending_field_ends_tracks_by_index_once_some_sibling_has_callbacks() {
        // Siblings 0 and 2 have no callbacks; 1 and 3 do.
        let mut ends = PendingFieldEnds::new();
        ends.push(0, None);
        ends.push(1, Some(11u32));
        ends.push(2, None);
        ends.push(3, Some(33));
        assert!(!ends.all_finished());

        // Completion order differs from push order.
        assert_eq!(ends.take_on_resolve(3), Some(33));
        assert_eq!(ends.take_on_resolve(3), None, "duplicate resolve");
        assert_eq!(ends.take_on_resolve(0), None);
        assert_eq!(ends.take_on_resolve(2), None);
        assert!(!ends.all_finished());
        assert_eq!(ends.take_on_resolve(1), Some(11));
        assert!(ends.all_finished());

        // Cancelling after everything resolved discards nothing more.
        ends.cancel_all();
        assert_eq!(ends.take_on_resolve(1), None);
    }

    #[test]
    fn pending_field_ends_cancel_drops_only_unfired_ends() {
        let dropped = Arc::new(AtomicUsize::new(0));
        let mut ends = PendingFieldEnds::new();
        ends.push(0, Some(DropProbe(Arc::clone(&dropped))));
        ends.push(1, Some(DropProbe(Arc::clone(&dropped))));
        let fired = ends.take_on_resolve(0).expect("sibling 0 fires");
        ends.cancel_all();
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            1,
            "only sibling 1 discarded"
        );
        assert!(ends.all_finished());
        assert!(ends.take_on_resolve(1).is_none(), "resolve after cancel");
        drop(fired);
        assert_eq!(dropped.load(Ordering::SeqCst), 2);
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
        let (res, comp_out) =
            poll_resolves_and_comps(super::JoinAll::new(resolves), comps, move |i, _| {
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
        let (res2, comp_out2) =
            poll_resolves_and_comps(super::JoinAll::new(resolves2), comps2, move |i, _| {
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
        let fut = poll_resolves_and_comps(super::JoinAll::new(resolves3), comps3, move |i, _| {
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

    #[test]
    fn object_result_building_keyed_handles_slots_and_bubbling() {
        let keys: Arc<[String]> = Arc::from(["a".to_owned(), "b".to_owned(), "c".to_owned()]);
        let mut obj = ObjectResult::with_shared_keys(Some(&keys), 3);
        obj.push_value("a", Value::Int(1));
        let s1 = obj.reserve_slot("b");
        assert_eq!(s1, ResultSlot::Active(1));
        obj.push_value("c", Value::Int(3));
        obj.set_slot(s1, Value::Int(2));
        let Ok(built) = obj.into_object_result() else {
            panic!("valid keyed object");
        };
        assert_eq!(built.to_json_string(), r#"{"a":1,"b":2,"c":3}"#);

        // Bubbling transitions monotonically to Bubbled and discards later slots.
        let mut bubbled = ObjectResult::with_shared_keys(Some(&keys), 3);
        let s0 = bubbled.reserve_slot("a");
        bubbled.bubble();
        let s1 = bubbled.reserve_slot("b");
        assert_eq!(s1, ResultSlot::Discarded);
        bubbled.set_slot(s0, Value::Int(10));
        bubbled.set_slot(s1, Value::Int(20));
        assert!(bubbled.into_object_result().is_err());
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn wrapped_object_unwrapped_custom_uses_resolve_taking_args_and_fallback() {
        use std::sync::atomic::AtomicBool;

        use crate::error::FieldError;
        use crate::instrumentation::{
            FieldInstrumentationContext, FieldWrapContext, FieldWrapper, Instrumentation,
            InstrumentationPhases, NextField,
        };
        use crate::map::OrderedMap;
        use crate::resolver::{FieldResolver, ResolveContext, ResolveFuture};
        use crate::types::{FieldDef, ObjectType};
        use crate::{ExecutionRequest, SchemaBuilder, execute};

        struct WrapOnlyA {
            ends: Arc<AtomicUsize>,
        }
        impl FieldWrapper for WrapOnlyA {
            fn wraps_field(
                &self,
                _parent_type: &ObjectType,
                field_def: &FieldDef,
                _has_custom_resolver: bool,
                _depth: usize,
            ) -> bool {
                field_def.name == "a"
            }

            fn wrap_field<'a>(
                &'a self,
                ctx: FieldWrapContext<'a>,
                next: NextField<'a>,
            ) -> ResolveFuture<'a> {
                next.resolve(ctx)
            }
        }
        impl Instrumentation for WrapOnlyA {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::FIELD
            }
            fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
                Some(self)
            }
            fn on_field_end(
                &self,
                _ctx: &FieldInstrumentationContext<'_>,
                _state: Option<Box<dyn std::any::Any + Send>>,
                _result: Result<&Value, &crate::error::GraphQLError>,
            ) {
                self.ends.fetch_add(1, Ordering::SeqCst);
            }
        }

        struct TakingArgsResolver {
            accept: bool,
            taking_called: Arc<AtomicBool>,
            resolve_called: Arc<AtomicBool>,
            is_async: bool,
        }
        impl FieldResolver for TakingArgsResolver {
            fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                self.resolve_called.store(true, Ordering::SeqCst);
                let v = ctx
                    .arg_value("x")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                if self.is_async {
                    ResolveFuture::pending_value(async move {
                        tokio::task::yield_now().await;
                        Ok(Value::String(format!("fallback:{v}")))
                    })
                } else {
                    ResolveFuture::ready_value(Ok(Value::String(format!("fallback:{v}"))))
                }
            }

            fn resolve_taking_args<'a>(
                &'a self,
                _ctx: ResolveContext<'a>,
                mut arguments: OrderedMap<String, Value>,
            ) -> Result<ResolveFuture<'a>, OrderedMap<String, Value>> {
                self.taking_called.store(true, Ordering::SeqCst);
                if !self.accept {
                    return Err(arguments);
                }
                let Some(Value::String(v)) = arguments.shift_remove("x") else {
                    return Ok(ResolveFuture::ready_value(Err(FieldError::new(
                        "missing x",
                    ))));
                };
                if self.is_async {
                    Ok(ResolveFuture::pending_value(async move {
                        tokio::task::yield_now().await;
                        Ok(Value::String(format!("taken:{v}")))
                    }))
                } else {
                    Ok(ResolveFuture::ready_value(Ok(Value::String(format!(
                        "taken:{v}"
                    )))))
                }
            }
        }

        let taking_ok = Arc::new(AtomicBool::new(false));
        let resolve_ok = Arc::new(AtomicBool::new(false));
        let taking_fb = Arc::new(AtomicBool::new(false));
        let resolve_fb = Arc::new(AtomicBool::new(false));

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { a: String! b(x: String!): String! c(x: String!): String! }")
            .async_resolver("Query", "a", |_| async {
                tokio::task::yield_now().await;
                Ok(Value::from("wrapped-a"))
            })
            .resolver_impl(
                "Query",
                "b",
                TakingArgsResolver {
                    accept: true,
                    taking_called: Arc::clone(&taking_ok),
                    resolve_called: Arc::clone(&resolve_ok),
                    is_async: true,
                },
            )
            .resolver_impl(
                "Query",
                "c",
                TakingArgsResolver {
                    accept: false,
                    taking_called: Arc::clone(&taking_fb),
                    resolve_called: Arc::clone(&resolve_fb),
                    is_async: false,
                },
            )
            .build()
            .unwrap();

        let ends = Arc::new(AtomicUsize::new(0));
        let req = ExecutionRequest::new(r#"{ a b(x: "hello") c(x: "world") }"#).instrumentation(
            Arc::new(WrapOnlyA {
                ends: Arc::clone(&ends),
            }),
        );
        let resp = execute(&schema, req).await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"a":"wrapped-a","b":"taken:hello","c":"fallback:world"}}"#
        );
        assert!(taking_ok.load(Ordering::SeqCst));
        assert!(!resolve_ok.load(Ordering::SeqCst));
        assert!(taking_fb.load(Ordering::SeqCst));
        assert!(resolve_fb.load(Ordering::SeqCst));
        assert_eq!(ends.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn wrapped_object_handles_cancellation_and_panic_unwind() {
        use std::time::Duration;

        use crate::instrumentation::{
            FieldWrapContext, FieldWrapper, Instrumentation, InstrumentationPhases, NextField,
        };
        use crate::resolver::ResolveFuture;
        use crate::{ExecutionRequest, SchemaBuilder, execute};

        struct PassThrough;
        impl FieldWrapper for PassThrough {
            fn wrap_field<'a>(
                &'a self,
                ctx: FieldWrapContext<'a>,
                next: NextField<'a>,
            ) -> ResolveFuture<'a> {
                next.resolve(ctx)
            }
        }
        impl Instrumentation for PassThrough {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::FIELD
            }
            fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
                Some(self)
            }
        }

        let ran_second = Arc::new(AtomicUsize::new(0));
        let ran_second_c = Arc::clone(&ran_second);

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { first: String second: String boom: String }")
            .sync_resolver("Query", "first", move |ctx| {
                ctx.cancellation()
                    .expect("timeout request has cancellation handle")
                    .trigger();
                Ok(Value::from("done"))
            })
            .sync_resolver("Query", "second", move |_| {
                ran_second_c.fetch_add(1, Ordering::SeqCst);
                Ok(Value::from("should-not-run"))
            })
            .async_resolver("Query", "boom", |_| async {
                tokio::task::yield_now().await;
                panic!("boom-in-wrapped-object");
            })
            .build()
            .unwrap();

        // Cooperative cancellation mid-SyncScan stops before `second`.
        let req = ExecutionRequest::new("{ first second }")
            .timeout(Some(Duration::from_secs(60)))
            .instrumentation(Arc::new(PassThrough));
        let resp = execute(&schema, req).await;
        assert!(resp.data.is_none());
        assert_eq!(ran_second.load(Ordering::SeqCst), 0);

        // Panic inside an async wrapped sibling unwinds cleanly.
        let req_boom =
            ExecutionRequest::new("{ second boom }").instrumentation(Arc::new(PassThrough));
        let join = tokio::spawn(async move { execute(&schema, req_boom).await }).await;
        assert!(join.is_err());
        assert!(join.unwrap_err().is_panic());
    }
}
