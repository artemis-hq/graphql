//! Executing incremental work: the initial result, deferred grouped field
//! sets and stream item batches, each one *execution unit*.
//!
//! A unit is one execution in every observable sense: its own
//! [`ExecutionId`], execute hooks (`on_execute_start` then exactly one of
//! `on_execute_end` / `on_execute_cancelled`), field hooks, error list and
//! null propagation boundary. It walks only the *spine* of the operation
//! (fields whose subtree has an active `@defer` / `@stream`, or whose nodes
//! are deferred differently); every other field is handed whole to the
//! general executor ([`delegate_field`]), so the work below the spine runs on
//! the same code as a plain query.
//!
//! While it runs, a unit records the deferred fragments, deferred grouped
//! field sets and streams it discovers ([`NewRecord`]). When it finishes,
//! records whose response path is no longer reachable in its data (a null
//! bubbled above them) are dropped on the spot, with any async item stream
//! they own: that is how unreachable work is cancelled.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use artemis_parser as ast;

use crate::coerce::{coerce_argument_values, serialize_leaf_value_owned};
use crate::dispatch::JoinAll;
use crate::error::{ErrorSink, FieldError, GraphQLError, PathSegment, SourceLocation};
use crate::executor::{
    CompiledItemPlan, ExecCtx, ExecuteOutcome, ExecutionResponse, FieldOutcome, InstStates,
    NullBubble, StepResult, StreamItemsCompleted, complete_stream_items_step,
    delegate_complete_value, delegate_complete_value_step, delegate_field_step,
    push_non_null_error,
};
use crate::incremental::__private::{FastPath, IncrementalPathProbe};
use crate::incremental::list_stream::{ItemStream, ListStreamFuture};
use crate::incremental::plan::{
    Analysis, CollectEnv, DeferMap, DeferSet, FieldGroup, GroupedFields, Usage, active_stream,
    build_plan, collect_tagged, directive_label,
};
use crate::instrumentation::{
    ExecuteContext, ExecutionId, ExecutionInfo, FieldInstrumentationContext, FieldLayerStep,
    FieldWrapContext, Instrumentation, RequestStates, run_execute_chain, run_field_layer_root,
};
use crate::local_context::{LocalContext, LocalContextTree, ResolvedListBuilder, ResolvedValue};
use crate::map::OrderedMap;
use crate::resolver::{BoxFuture, RequestData, ResolveContext, ResolveFuture, ResolverRegistry};
use crate::timeout::Cancellation;
use crate::types::{FieldDef, ObjectType, Schema, TypeDef, TypeRef};
use crate::value::Value;

/// Everything the incremental execution of one operation shares: borrowed by
/// every unit for the life of the response.
#[allow(clippy::struct_excessive_bools)]
pub(crate) struct OpCtx<'a> {
    pub(crate) schema: &'a Schema,
    pub(crate) source: Option<&'a str>,
    pub(crate) document: &'a ast::Document,
    pub(crate) operation: &'a ast::OperationDefinition,
    pub(crate) fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    pub(crate) variables: &'a OrderedMap<String, Value>,
    pub(crate) data: &'a RequestData,
    pub(crate) local_context: &'a LocalContext,
    pub(crate) extensions: &'a OrderedMap<String, Value>,
    pub(crate) resolvers: Option<&'a ResolverRegistry>,
    pub(crate) execute_instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(crate) field_instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(crate) execute_mask: u64,
    pub(crate) field_mask: u64,
    pub(crate) field_cb_mask: u64,
    pub(crate) request_states: &'a RequestStates,
    pub(crate) has_field_hooks: bool,
    pub(crate) has_field_callbacks: bool,
    pub(crate) has_field_wrappers: bool,
    pub(crate) operation_name: Option<&'a str>,
    pub(crate) analysis: &'a Analysis,
    /// Allocates deferred fragment keys (unique within the response).
    pub(crate) next_key: AtomicUsize,
    /// Every fast path off (test support: `__private::IncrementalPathProbe`).
    pub(crate) general: bool,
    pub(crate) probe: Option<&'a IncrementalPathProbe>,
}

impl OpCtx<'_> {
    #[inline]
    pub(crate) fn hit(&self, path: FastPath) {
        if let Some(probe) = self.probe {
            probe.hit(path);
        }
    }

    /// Cooperative cancellation handle for the enclosing timed request, if any.
    #[inline]
    pub(crate) fn cancellation(&self) -> Option<&Cancellation> {
        self.data.get::<Cancellation>()
    }

    /// If cooperative cancellation has latched, trigger the handle and return
    /// `true` so the caller aborts without committing a unit or running
    /// `on_execute_end`.
    #[inline]
    pub(crate) fn abort_if_cancelled(&self) -> bool {
        if let Some(cancel) = self.cancellation()
            && cancel.is_cancelled()
        {
            cancel.trigger();
            return true;
        }
        false
    }

    /// `true` if `start_stream_batch` completes a batch of `record` inline
    /// when its source is ready.
    pub(crate) fn inline_stream_batch(&self, record: &StreamRecord<'_>) -> bool {
        !self.general
            && self.execute_instrumentations.is_empty()
            && self.field_instrumentations.is_empty()
            && record
                .item_plan
                .as_ref()
                .is_some_and(CompiledItemPlan::is_always_sync)
    }
}

/// A deferred fragment discovered by a unit.
pub(crate) struct FragmentRecord {
    pub(crate) key: usize,
    pub(crate) path: Vec<PathSegment>,
    pub(crate) label: Option<String>,
    /// The enclosing deferred fragment, if the fragment is nested in one.
    pub(crate) parent: Option<usize>,
}

/// Parent object value held by a deferred grouped field set: borrowed from
/// `root_value` at the operation root (zero cloning) or shared across sibling
/// groups on a nested object via `Arc`.
#[derive(Clone)]
pub(crate) enum ParentValue<'a> {
    Borrowed(&'a Value),
    Shared(Arc<Value>),
}

impl ParentValue<'_> {
    #[inline]
    pub(crate) fn as_ref(&self) -> &Value {
        match self {
            Self::Borrowed(v) => v,
            Self::Shared(v) => v,
        }
    }
}

/// A deferred grouped field set discovered by a unit: the fields of one
/// object that belong to the same set of deferred fragments.
pub(crate) struct GroupRecord<'a> {
    pub(crate) fragments: Vec<usize>,
    pub(crate) path: Vec<PathSegment>,
    pub(crate) parent_type: &'a ObjectType,
    pub(crate) parent_value: ParentValue<'a>,
    pub(crate) local_context: LocalContext,
    pub(crate) fields: GroupedFields<'a>,
    pub(crate) defer_set: DeferSet,
    pub(crate) defer_map: DeferMap,
}

/// Where a stream's remaining items come from.
///
/// Canonical invariants enforced by [`split_sync_list`] and
/// [`stream_split_plan`]:
/// - `Empty`: zero remaining sync items (e.g. `items.len() == initial_count`).
/// - `Sync(values)`: `!values.is_empty()` and no remaining item has a
///   per-item [`LocalContextTree`].
/// - `SyncScoped { values, locals }`: `!values.is_empty()`,
///   `locals.len() <= values.len()`, and at least one entry in `locals` is
///   `Some(tree)` where `tree` is canonical (non-noop).
/// - `Async(stream)`: live async [`ItemStream`].
pub(crate) enum StreamSource {
    /// An empty sync tail (announces the stream and completes empty on its
    /// first batch with zero allocations).
    Empty,
    /// The rest of a list a resolver returned whole (no per-item local context).
    Sync(Vec<Value>),
    /// The rest of a list a resolver returned whole with at least one canonical
    /// per-item [`LocalContextTree`].
    SyncScoped {
        values: Vec<Value>,
        locals: Vec<Option<LocalContextTree>>,
    },
    /// A list stream's item stream.
    Async(ItemStream),
}

impl StreamSource {
    #[inline]
    pub(crate) const fn kind(&self) -> StreamSourceKind {
        match self {
            Self::Empty => StreamSourceKind::Empty,
            Self::Sync(_) => StreamSourceKind::Sync,
            Self::SyncScoped { .. } => StreamSourceKind::SyncScoped,
            Self::Async(_) => StreamSourceKind::Async,
        }
    }
}

// ---------------------------------------------------------------------------
// Explicit `@stream` list splitting & batch continuation state machine
// (model-checked in crates/artemis-core/spec/StreamLocal.tla)
// ---------------------------------------------------------------------------

/// Abstract kind of a [`StreamSource`], used by [`stream_batch_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamSourceKind {
    Empty,
    Sync,
    SyncScoped,
    Async,
}

/// How a resolved sync list splits against `StreamUsage::initial_count`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamSplitMode {
    /// No active `@stream`, or `items.len() < initial_count`.
    NoStream,
    /// Active `@stream` with `items.len() == initial_count` (empty tail).
    StreamEmptyTail,
    /// Active `@stream` with `items.len() > initial_count` (non-empty tail).
    StreamNonEmptyTail,
}

/// Whether a canonicalized per-item local-context slice has any active entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LocalPresence {
    None,
    Some,
}

/// Plan for `initial_locals` produced by [`stream_split_plan`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InitialLocalsPlan {
    None,
    Scoped,
}

/// Plan for the sync stream tail produced by [`stream_split_plan`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SyncSourcePlan {
    NoStream,
    Empty,
    Sync,
    SyncScoped,
}

/// Pure decision produced by [`stream_split_plan`] for a
/// `(StreamSplitMode, LocalPresence, LocalPresence)` triple.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamSplitPlan {
    pub(crate) initial_locals: InitialLocalsPlan,
    pub(crate) source: SyncSourcePlan,
}

/// Pure 12-row transition table for splitting a resolved sync list with
/// optional per-item [`LocalContextTree`]s, matching
/// `SplitPlan(mode, prefix, tail)` in `crates/artemis-core/spec/StreamLocal.tla`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn stream_split_plan(
    mode: StreamSplitMode,
    prefix: LocalPresence,
    tail: LocalPresence,
) -> StreamSplitPlan {
    let initial_locals = match prefix {
        LocalPresence::None => InitialLocalsPlan::None,
        LocalPresence::Some => InitialLocalsPlan::Scoped,
    };
    let source = match mode {
        StreamSplitMode::NoStream => match tail {
            LocalPresence::None | LocalPresence::Some => SyncSourcePlan::NoStream,
        },
        StreamSplitMode::StreamEmptyTail => match tail {
            LocalPresence::None | LocalPresence::Some => SyncSourcePlan::Empty,
        },
        StreamSplitMode::StreamNonEmptyTail => match tail {
            LocalPresence::None => SyncSourcePlan::Sync,
            LocalPresence::Some => SyncSourcePlan::SyncScoped,
        },
    };
    StreamSplitPlan {
        initial_locals,
        source,
    }
}

/// Event observed while executing one batch of a live [`StreamRecord`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamBatchEvent {
    /// A sync batch (`Empty`, `Sync`, or `SyncScoped`) finished item completion.
    SyncItems { item_failed: bool },
    /// An inline poll of `StreamSource::Async` returned `Poll::Pending`.
    AsyncPending,
    /// `StreamSource::Async` yielded `None`.
    AsyncExhausted,
    /// `StreamSource::Async` yielded `Some(Err(_))`.
    AsyncSourceError,
    /// `StreamSource::Async` yielded `Some(Ok(_))` and item completion finished.
    AsyncItem { item_failed: bool },
    /// `wrap_execute` short-circuited the batch without polling its body.
    WrapShortCircuit,
    /// `wrap_execute` started polling the batch body and cancelled/dropped it
    /// (or caught an unwind from it) before completion.
    WrapCancelled,
}

/// Next lifecycle outcome produced by [`stream_batch_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamBatchOutcome {
    /// Keep the live `Async` source in the record and hand off to the async
    /// batch future (`StepResult::Pending`).
    HandoffToAsync,
    /// Put the live `Async` source back in the record, advance `next_index`,
    /// and return `BatchEnd::More`.
    ContinueAsync,
    /// Drop the record/source and return `BatchEnd::Exhausted`.
    FinishExhausted,
    /// Drop the record/source and return `BatchEnd::Failed`.
    FinishFailed,
}

/// Pure 36-pair transition table for stream batch continuation, matching
/// `BatchTransition(srcKind, ev)` in `crates/artemis-core/spec/StreamLocal.tla`.
/// Returns `None` for impossible `(StreamSourceKind, StreamBatchEvent)` pairs.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn stream_batch_transition(
    source: StreamSourceKind,
    event: StreamBatchEvent,
) -> Option<StreamBatchOutcome> {
    use StreamBatchEvent as E;
    use StreamBatchOutcome as O;
    use StreamSourceKind as S;

    Some(match source {
        S::Empty => match event {
            E::SyncItems { item_failed: false } | E::WrapShortCircuit | E::WrapCancelled => {
                O::FinishExhausted
            }
            E::SyncItems { item_failed: true }
            | E::AsyncPending
            | E::AsyncExhausted
            | E::AsyncSourceError
            | E::AsyncItem { .. } => return None,
        },
        S::Sync | S::SyncScoped => match event {
            E::SyncItems { item_failed: false } | E::WrapShortCircuit | E::WrapCancelled => {
                O::FinishExhausted
            }
            E::SyncItems { item_failed: true } => O::FinishFailed,
            E::AsyncPending | E::AsyncExhausted | E::AsyncSourceError | E::AsyncItem { .. } => {
                return None;
            }
        },
        S::Async => match event {
            E::AsyncExhausted | E::WrapShortCircuit | E::WrapCancelled => O::FinishExhausted,
            E::AsyncSourceError | E::AsyncItem { item_failed: true } => O::FinishFailed,
            E::AsyncPending => O::HandoffToAsync,
            E::AsyncItem { item_failed: false } => O::ContinueAsync,
            E::SyncItems { .. } => return None,
        },
    })
}

// ---------------------------------------------------------------------------
// Explicit stream batch handoff & hook reconciliation across `wrap_execute`
// (model-checked in crates/artemis-core/spec/StreamBatchHandoff.tla)
// ---------------------------------------------------------------------------

/// Abstract ending produced by `run_stream_batch_body` before hook
/// reconciliation, used by [`stream_batch_handoff_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamBodyEndKind {
    /// Live async continuation (`StreamRecord` still held, `next_index`
    /// unincremented until post-hook collection).
    More,
    /// Source finished cleanly without terminal failure.
    Exhausted,
    /// Source error or non-null item failure ended the stream; terminal errors
    /// travel in `ExecutionResponse::errors` so hooks observe and can transform
    /// them.
    Failed,
}

/// Abstract shape of the final `ExecutionResponse::data` returned by
/// `run_execute_chain` for a stream batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamResponseDataKind {
    /// `Some(Value::List(items))` with `!items.is_empty()`.
    ListNonEmpty,
    /// `Some(Value::List(items))` with `items.is_empty()`.
    ListEmpty,
    /// `None`, `Some(Value::Null)`, or any non-list `Some(Value::_)`.
    NonList,
}

impl StreamResponseDataKind {
    #[inline]
    const fn of(data: Option<&Value>) -> Self {
        match data {
            Some(Value::List(items)) if !items.is_empty() => Self::ListNonEmpty,
            Some(Value::List(_)) => Self::ListEmpty,
            _ => Self::NonList,
        }
    }
}

/// Whether the final `ExecutionResponse::errors` returned by
/// `run_execute_chain` for a stream batch is empty or non-empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamResponseErrorsKind {
    Empty,
    NonEmpty,
}

impl StreamResponseErrorsKind {
    #[inline]
    const fn of(errors: &[GraphQLError]) -> Self {
        if errors.is_empty() {
            Self::Empty
        } else {
            Self::NonEmpty
        }
    }
}

/// Abstract lifecycle phase of [`StreamBatchHandoff`], used by
/// [`stream_batch_handoff_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamBatchHandoffPhase {
    /// Holds the live `Box<StreamRecord>` before the base batch future has been
    /// polled.
    Pending,
    /// The base batch future took ownership of `Box<StreamRecord>` and is
    /// executing (or was cancelled/unwound before writing its completion).
    Running,
    /// The base batch future completed with a live async continuation
    /// (`record.next_index` still at `start_index`) and discovered records.
    CompletedMore,
    /// The base batch future completed cleanly (`Exhausted`) with discovered
    /// records.
    CompletedExhausted,
    /// The base batch future completed with a terminal failure (`Failed`) and
    /// discovered records; terminal errors travel in `ExecutionResponse::errors`.
    CompletedFailed,
    /// Post-`run_execute_chain` collection (or outer future drop) has consumed
    /// the handoff state.
    Collected,
}

/// Event driving [`stream_batch_handoff_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamBatchHandoffEvent {
    /// Base batch future entered its first poll and takes `Box<StreamRecord>`.
    BodyStart,
    /// `run_stream_batch_body` completed with the given ending kind.
    BodyFinish(StreamBodyEndKind),
    /// `run_execute_chain` returned and `run_stream_batch_instrumented`
    /// reconciles the batch outcome against the final `ExecutionResponse`.
    Collect {
        data: StreamResponseDataKind,
        errors: StreamResponseErrorsKind,
    },
    /// The outer `run_stream_batch_instrumented` future was dropped before
    /// `Collect` ran.
    OuterDrop,
}

/// Pure decision returned by [`stream_batch_handoff_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamBatchHandoffAction {
    /// Move `Box<StreamRecord>` out of `Pending` into `run_stream_batch_body`
    /// and record its [`StreamSourceKind`] in `Running`.
    TakeRecord,
    /// Store completion metadata, body ending, and discovered records into
    /// `CompletedMore`, `CompletedExhausted`, or `CompletedFailed`.
    StoreCompletion,
    /// `wrap_execute` short-circuited without polling the body, returning a
    /// non-empty list: drop `StreamRecord` via `WrapShortCircuit`, deliver
    /// `(items, response.errors, [])`, and end `Exhausted`.
    CollectShortCircuitedDeliver,
    /// `wrap_execute` short-circuited with empty/non-list data and no errors:
    /// drop `StreamRecord`, deliver no items, and end `Exhausted`.
    CollectShortCircuitedExhausted,
    /// `wrap_execute` short-circuited with empty/non-list data and errors:
    /// drop `StreamRecord`, deliver no items, and end `Failed(response.errors)`.
    CollectShortCircuitedFailed,
    /// `wrap_execute` started polling the body and cancelled/unwound it,
    /// returning a non-empty list: run `WrapCancelled`, deliver
    /// `(items, response.errors, [])`, and end `Exhausted`.
    CollectCancelledDeliver,
    /// `wrap_execute` cancelled/unwound the running body with empty/non-list
    /// data and no errors: deliver no items and end `Exhausted`.
    CollectCancelledExhausted,
    /// `wrap_execute` cancelled/unwound the running body with empty/non-list
    /// data and errors: deliver no items and end `Failed(response.errors)`.
    CollectCancelledFailed,
    /// Body completed `More(record)` and final data is a non-empty list:
    /// re-filter `records` against final `items` at `(stream_path, start_index)`,
    /// advance `record.next_index = start_index + items.len()`, deliver
    /// `(items, response.errors, records)`, and end `More(record)`.
    CollectMoreFilterAndAdvance,
    /// Body completed `More(record)` and final data is `Some(Value::List([]))`
    /// with no errors: drop unreachable `records`, keep
    /// `record.next_index = start_index`, deliver no items, and end `More(record)`.
    CollectMoreEmptyContinue,
    /// Body completed `Exhausted` (or `Failed` with all errors cleared by hooks)
    /// and final data is a non-empty list: re-filter `records` against final
    /// `items` at `(stream_path, start_index)`, deliver
    /// `(items, response.errors, records)`, and end `Exhausted`.
    CollectExhaustedFilterRecords,
    /// Body completed `Failed { failed_at }` and final data is a non-empty list
    /// with non-empty errors: re-filter `records` against final `items`, split
    /// `response.errors` around `failed_at`, deliver `(items, item_errors, records)`,
    /// and end `Failed(terminal)` (or `Exhausted` if `terminal` is empty).
    CollectFailedFilterAndSplit,
    /// Body completed (`More` / `Exhausted` / `Failed`), final data is
    /// empty/non-list (for `More`, `NonList`) with no errors: drop `records`
    /// and any continuation `StreamRecord`, deliver no items, and end `Exhausted`.
    CollectDropAndExhaust,
    /// Body completed (`More` / `Exhausted` / `Failed`), final data is
    /// empty/non-list with errors: drop `records` and any continuation
    /// `StreamRecord`, deliver no items, and end `Failed(response.errors)`.
    CollectDropAndFail,
    /// Outer future dropped: drop whatever the current state owns.
    DropOwned,
}

/// Pure 66-pair transition table for the [`StreamBatchHandoff`] state machine,
/// matching `HandoffTransition(phase, ev)` in
/// `crates/artemis-core/spec/StreamBatchHandoff.tla`.
/// Returns `None` for impossible `(StreamBatchHandoffPhase, StreamBatchHandoffEvent)` pairs.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn stream_batch_handoff_transition(
    phase: StreamBatchHandoffPhase,
    event: StreamBatchHandoffEvent,
) -> Option<(StreamBatchHandoffPhase, StreamBatchHandoffAction)> {
    use StreamBatchHandoffAction as A;
    use StreamBatchHandoffEvent as E;
    use StreamBatchHandoffPhase as P;
    use StreamBodyEndKind as B;
    use StreamResponseDataKind as D;
    use StreamResponseErrorsKind as R;

    Some(match phase {
        P::Pending => match event {
            E::BodyStart => (P::Running, A::TakeRecord),
            E::Collect { data, errors } => match data {
                D::ListNonEmpty => match errors {
                    R::Empty | R::NonEmpty => (P::Collected, A::CollectShortCircuitedDeliver),
                },
                D::ListEmpty | D::NonList => match errors {
                    R::Empty => (P::Collected, A::CollectShortCircuitedExhausted),
                    R::NonEmpty => (P::Collected, A::CollectShortCircuitedFailed),
                },
            },
            E::OuterDrop => (P::Collected, A::DropOwned),
            E::BodyFinish(_) => return None,
        },
        P::Running => match event {
            E::BodyFinish(kind) => match kind {
                B::More => (P::CompletedMore, A::StoreCompletion),
                B::Exhausted => (P::CompletedExhausted, A::StoreCompletion),
                B::Failed => (P::CompletedFailed, A::StoreCompletion),
            },
            E::Collect { data, errors } => match data {
                D::ListNonEmpty => match errors {
                    R::Empty | R::NonEmpty => (P::Collected, A::CollectCancelledDeliver),
                },
                D::ListEmpty | D::NonList => match errors {
                    R::Empty => (P::Collected, A::CollectCancelledExhausted),
                    R::NonEmpty => (P::Collected, A::CollectCancelledFailed),
                },
            },
            E::OuterDrop => (P::Collected, A::DropOwned),
            E::BodyStart => return None,
        },
        P::CompletedMore => match event {
            E::Collect { data, errors } => match data {
                D::ListNonEmpty => match errors {
                    R::Empty | R::NonEmpty => (P::Collected, A::CollectMoreFilterAndAdvance),
                },
                D::ListEmpty => match errors {
                    R::Empty => (P::Collected, A::CollectMoreEmptyContinue),
                    R::NonEmpty => (P::Collected, A::CollectDropAndFail),
                },
                D::NonList => match errors {
                    R::Empty => (P::Collected, A::CollectDropAndExhaust),
                    R::NonEmpty => (P::Collected, A::CollectDropAndFail),
                },
            },
            E::OuterDrop => (P::Collected, A::DropOwned),
            E::BodyStart | E::BodyFinish(_) => return None,
        },
        P::CompletedExhausted => match event {
            E::Collect { data, errors } => match data {
                D::ListNonEmpty => match errors {
                    R::Empty | R::NonEmpty => (P::Collected, A::CollectExhaustedFilterRecords),
                },
                D::ListEmpty | D::NonList => match errors {
                    R::Empty => (P::Collected, A::CollectDropAndExhaust),
                    R::NonEmpty => (P::Collected, A::CollectDropAndFail),
                },
            },
            E::OuterDrop => (P::Collected, A::DropOwned),
            E::BodyStart | E::BodyFinish(_) => return None,
        },
        P::CompletedFailed => match event {
            E::Collect { data, errors } => match data {
                D::ListNonEmpty => match errors {
                    R::Empty => (P::Collected, A::CollectExhaustedFilterRecords),
                    R::NonEmpty => (P::Collected, A::CollectFailedFilterAndSplit),
                },
                D::ListEmpty | D::NonList => match errors {
                    R::Empty => (P::Collected, A::CollectDropAndExhaust),
                    R::NonEmpty => (P::Collected, A::CollectDropAndFail),
                },
            },
            E::OuterDrop => (P::Collected, A::DropOwned),
            E::BodyStart | E::BodyFinish(_) => return None,
        },
        P::Collected => match event {
            E::BodyStart | E::BodyFinish(_) | E::Collect { .. } | E::OuterDrop => return None,
        },
    })
}

/// How `run_stream_batch_body` ended before post-hook reconciliation.
enum StreamBodyEnd<'a> {
    /// Async stream has a live continuation; `record.next_index` stays at
    /// `start_index` until final delivered items are known.
    More(Box<StreamRecord<'a>>),
    /// Source finished cleanly without terminal failure.
    Exhausted,
    /// Non-null item failure (`failed_at: Some(idx)`) or async source error
    /// (`failed_at: None`). Terminal errors travel in `ExecutionResponse::errors`.
    Failed { failed_at: Option<usize> },
}

impl StreamBodyEnd<'_> {
    #[inline]
    const fn kind(&self) -> StreamBodyEndKind {
        match self {
            Self::More(_) => StreamBodyEndKind::More,
            Self::Exhausted => StreamBodyEndKind::Exhausted,
            Self::Failed { .. } => StreamBodyEndKind::Failed,
        }
    }
}

/// Inner payload of [`StreamBatchHandoff`], separated so [`StreamBatchHandoff`]
/// can implement [`Drop`] while moving owned payloads out of `self.0`.
enum StreamBatchHandoffState<'a> {
    Pending(Box<StreamRecord<'a>>),
    Running(StreamSourceKind),
    CompletedMore {
        stream_path: Vec<PathSegment>,
        start_index: usize,
        record: Box<StreamRecord<'a>>,
        records: Vec<NewRecord<'a>>,
    },
    CompletedExhausted {
        stream_path: Vec<PathSegment>,
        start_index: usize,
        records: Vec<NewRecord<'a>>,
    },
    CompletedFailed {
        stream_path: Vec<PathSegment>,
        start_index: usize,
        failed_at: Option<usize>,
        records: Vec<NewRecord<'a>>,
    },
    Collected,
}

/// Explicit single-owner handoff state for `run_stream_batch_instrumented`
/// across `run_execute_chain(...).await`.
struct StreamBatchHandoff<'a>(StreamBatchHandoffState<'a>);

impl<'a> StreamBatchHandoff<'a> {
    const fn pending(record: Box<StreamRecord<'a>>) -> Self {
        Self(StreamBatchHandoffState::Pending(record))
    }

    const fn phase(&self) -> StreamBatchHandoffPhase {
        match &self.0 {
            StreamBatchHandoffState::Pending(_) => StreamBatchHandoffPhase::Pending,
            StreamBatchHandoffState::Running(_) => StreamBatchHandoffPhase::Running,
            StreamBatchHandoffState::CompletedMore { .. } => StreamBatchHandoffPhase::CompletedMore,
            StreamBatchHandoffState::CompletedExhausted { .. } => {
                StreamBatchHandoffPhase::CompletedExhausted
            }
            StreamBatchHandoffState::CompletedFailed { .. } => {
                StreamBatchHandoffPhase::CompletedFailed
            }
            StreamBatchHandoffState::Collected => StreamBatchHandoffPhase::Collected,
        }
    }

    fn take_record(&mut self) -> Box<StreamRecord<'a>> {
        let phase = self.phase();
        let (next_phase, action) =
            stream_batch_handoff_transition(phase, StreamBatchHandoffEvent::BodyStart)
                .unwrap_or_else(|| panic!("invalid stream batch handoff: {phase:?} on BodyStart"));
        debug_assert_eq!(next_phase, StreamBatchHandoffPhase::Running);
        debug_assert_eq!(action, StreamBatchHandoffAction::TakeRecord);
        let source_kind = match &self.0 {
            StreamBatchHandoffState::Pending(rec) => rec.source.kind(),
            _ => unreachable!("verified Pending by stream_batch_handoff_transition"),
        };
        match std::mem::replace(&mut self.0, StreamBatchHandoffState::Running(source_kind)) {
            StreamBatchHandoffState::Pending(rec) => rec,
            _ => unreachable!("verified Pending by stream_batch_handoff_transition"),
        }
    }

    fn store_completion(
        &mut self,
        stream_path: Vec<PathSegment>,
        start_index: usize,
        body_end: StreamBodyEnd<'a>,
        records: Vec<NewRecord<'a>>,
    ) {
        let phase = self.phase();
        let kind = body_end.kind();
        let (next_phase, action) =
            stream_batch_handoff_transition(phase, StreamBatchHandoffEvent::BodyFinish(kind))
                .unwrap_or_else(|| {
                    panic!("invalid stream batch handoff: {phase:?} on BodyFinish({kind:?})")
                });
        debug_assert_eq!(action, StreamBatchHandoffAction::StoreCompletion);
        self.0 = match body_end {
            StreamBodyEnd::More(record) => {
                debug_assert_eq!(next_phase, StreamBatchHandoffPhase::CompletedMore);
                StreamBatchHandoffState::CompletedMore {
                    stream_path,
                    start_index,
                    record,
                    records,
                }
            }
            StreamBodyEnd::Exhausted => {
                debug_assert_eq!(next_phase, StreamBatchHandoffPhase::CompletedExhausted);
                StreamBatchHandoffState::CompletedExhausted {
                    stream_path,
                    start_index,
                    records,
                }
            }
            StreamBodyEnd::Failed { failed_at } => {
                debug_assert_eq!(next_phase, StreamBatchHandoffPhase::CompletedFailed);
                StreamBatchHandoffState::CompletedFailed {
                    stream_path,
                    start_index,
                    failed_at,
                    records,
                }
            }
        };
    }

    #[allow(clippy::too_many_lines)]
    fn collect(mut self, response: ExecutionResponse) -> StreamDone<'a> {
        let phase = self.phase();
        let data_kind = StreamResponseDataKind::of(response.data.as_ref());
        let errors_kind = StreamResponseErrorsKind::of(&response.errors);
        let (next_phase, action) = stream_batch_handoff_transition(
            phase,
            StreamBatchHandoffEvent::Collect {
                data: data_kind,
                errors: errors_kind,
            },
        )
        .unwrap_or_else(|| {
            panic!(
                "invalid stream batch handoff: {phase:?} on Collect({data_kind:?}, {errors_kind:?})"
            )
        });
        debug_assert_eq!(next_phase, StreamBatchHandoffPhase::Collected);

        let ExecutionResponse {
            data,
            errors,
            extensions,
            ..
        } = response;

        let state = std::mem::replace(&mut self.0, StreamBatchHandoffState::Collected);
        match (state, action) {
            (
                StreamBatchHandoffState::Pending(rec),
                StreamBatchHandoffAction::CollectShortCircuitedDeliver,
            ) => {
                let outcome =
                    stream_batch_transition(rec.source.kind(), StreamBatchEvent::WrapShortCircuit)
                        .expect("WrapShortCircuit is valid for every source kind");
                debug_assert_eq!(outcome, StreamBatchOutcome::FinishExhausted);
                drop(rec);
                let Some(Value::List(items)) = data else {
                    unreachable!("ListNonEmpty requires Value::List");
                };
                StreamDone {
                    delivered: Some(StreamDeliveredItems {
                        items,
                        errors,
                        records: Vec::new(),
                    }),
                    extensions,
                    end: BatchEnd::Exhausted,
                }
            }
            (
                StreamBatchHandoffState::Pending(rec),
                StreamBatchHandoffAction::CollectShortCircuitedExhausted,
            ) => {
                let outcome =
                    stream_batch_transition(rec.source.kind(), StreamBatchEvent::WrapShortCircuit)
                        .expect("WrapShortCircuit is valid for every source kind");
                debug_assert_eq!(outcome, StreamBatchOutcome::FinishExhausted);
                drop(rec);
                StreamDone {
                    delivered: None,
                    extensions,
                    end: BatchEnd::Exhausted,
                }
            }
            (
                StreamBatchHandoffState::Pending(rec),
                StreamBatchHandoffAction::CollectShortCircuitedFailed,
            ) => {
                let outcome =
                    stream_batch_transition(rec.source.kind(), StreamBatchEvent::WrapShortCircuit)
                        .expect("WrapShortCircuit is valid for every source kind");
                debug_assert_eq!(outcome, StreamBatchOutcome::FinishExhausted);
                drop(rec);
                StreamDone {
                    delivered: None,
                    extensions,
                    end: BatchEnd::Failed(errors),
                }
            }
            (
                StreamBatchHandoffState::Running(source_kind),
                StreamBatchHandoffAction::CollectCancelledDeliver,
            ) => {
                let outcome = stream_batch_transition(source_kind, StreamBatchEvent::WrapCancelled)
                    .expect("WrapCancelled is valid for every source kind");
                debug_assert_eq!(outcome, StreamBatchOutcome::FinishExhausted);
                let Some(Value::List(items)) = data else {
                    unreachable!("ListNonEmpty requires Value::List");
                };
                StreamDone {
                    delivered: Some(StreamDeliveredItems {
                        items,
                        errors,
                        records: Vec::new(),
                    }),
                    extensions,
                    end: BatchEnd::Exhausted,
                }
            }
            (
                StreamBatchHandoffState::Running(source_kind),
                StreamBatchHandoffAction::CollectCancelledExhausted,
            ) => {
                let outcome = stream_batch_transition(source_kind, StreamBatchEvent::WrapCancelled)
                    .expect("WrapCancelled is valid for every source kind");
                debug_assert_eq!(outcome, StreamBatchOutcome::FinishExhausted);
                StreamDone {
                    delivered: None,
                    extensions,
                    end: BatchEnd::Exhausted,
                }
            }
            (
                StreamBatchHandoffState::Running(source_kind),
                StreamBatchHandoffAction::CollectCancelledFailed,
            ) => {
                let outcome = stream_batch_transition(source_kind, StreamBatchEvent::WrapCancelled)
                    .expect("WrapCancelled is valid for every source kind");
                debug_assert_eq!(outcome, StreamBatchOutcome::FinishExhausted);
                StreamDone {
                    delivered: None,
                    extensions,
                    end: BatchEnd::Failed(errors),
                }
            }
            (
                StreamBatchHandoffState::CompletedMore {
                    stream_path,
                    start_index,
                    mut record,
                    mut records,
                },
                StreamBatchHandoffAction::CollectMoreFilterAndAdvance,
            ) => {
                let Some(items_val @ Value::List(_)) = data else {
                    unreachable!("ListNonEmpty requires Value::List");
                };
                filter_reachable_records(
                    &mut records,
                    &stream_path,
                    Some(&items_val),
                    Some(start_index),
                );
                let Value::List(items) = items_val else {
                    unreachable!("checked Value::List above");
                };
                record.next_index = start_index.saturating_add(items.len());
                StreamDone {
                    delivered: Some(StreamDeliveredItems {
                        items,
                        errors,
                        records,
                    }),
                    extensions,
                    end: BatchEnd::More(record),
                }
            }
            (
                StreamBatchHandoffState::CompletedMore {
                    start_index,
                    mut record,
                    records,
                    ..
                },
                StreamBatchHandoffAction::CollectMoreEmptyContinue,
            ) => {
                drop(records);
                record.next_index = start_index;
                StreamDone {
                    delivered: None,
                    extensions,
                    end: BatchEnd::More(record),
                }
            }
            (
                StreamBatchHandoffState::CompletedExhausted {
                    stream_path,
                    start_index,
                    mut records,
                }
                | StreamBatchHandoffState::CompletedFailed {
                    stream_path,
                    start_index,
                    mut records,
                    ..
                },
                StreamBatchHandoffAction::CollectExhaustedFilterRecords,
            ) => {
                let Some(items_val @ Value::List(_)) = data else {
                    unreachable!("ListNonEmpty requires Value::List");
                };
                filter_reachable_records(
                    &mut records,
                    &stream_path,
                    Some(&items_val),
                    Some(start_index),
                );
                let Value::List(items) = items_val else {
                    unreachable!("checked Value::List above");
                };
                StreamDone {
                    delivered: Some(StreamDeliveredItems {
                        items,
                        errors,
                        records,
                    }),
                    extensions,
                    end: BatchEnd::Exhausted,
                }
            }
            (
                StreamBatchHandoffState::CompletedFailed {
                    stream_path,
                    start_index,
                    failed_at,
                    mut records,
                },
                StreamBatchHandoffAction::CollectFailedFilterAndSplit,
            ) => {
                let Some(items_val @ Value::List(_)) = data else {
                    unreachable!("ListNonEmpty requires Value::List");
                };
                filter_reachable_records(
                    &mut records,
                    &stream_path,
                    Some(&items_val),
                    Some(start_index),
                );
                let Value::List(items) = items_val else {
                    unreachable!("checked Value::List above");
                };
                let (item_errors, terminal) =
                    split_terminal_errors(stream_path.len(), failed_at, errors);
                let end = if terminal.is_empty() {
                    BatchEnd::Exhausted
                } else {
                    BatchEnd::Failed(terminal)
                };
                StreamDone {
                    delivered: Some(StreamDeliveredItems {
                        items,
                        errors: item_errors,
                        records,
                    }),
                    extensions,
                    end,
                }
            }
            (
                StreamBatchHandoffState::CompletedMore {
                    record, records, ..
                },
                StreamBatchHandoffAction::CollectDropAndExhaust,
            ) => {
                drop(records);
                drop(record);
                StreamDone {
                    delivered: None,
                    extensions,
                    end: BatchEnd::Exhausted,
                }
            }
            (
                StreamBatchHandoffState::CompletedExhausted { records, .. }
                | StreamBatchHandoffState::CompletedFailed { records, .. },
                StreamBatchHandoffAction::CollectDropAndExhaust,
            ) => {
                drop(records);
                StreamDone {
                    delivered: None,
                    extensions,
                    end: BatchEnd::Exhausted,
                }
            }
            (
                StreamBatchHandoffState::CompletedMore {
                    record, records, ..
                },
                StreamBatchHandoffAction::CollectDropAndFail,
            ) => {
                drop(records);
                drop(record);
                StreamDone {
                    delivered: None,
                    extensions,
                    end: BatchEnd::Failed(errors),
                }
            }
            (
                StreamBatchHandoffState::CompletedExhausted { records, .. }
                | StreamBatchHandoffState::CompletedFailed { records, .. },
                StreamBatchHandoffAction::CollectDropAndFail,
            ) => {
                drop(records);
                StreamDone {
                    delivered: None,
                    extensions,
                    end: BatchEnd::Failed(errors),
                }
            }
            _ => unreachable!("phase and action verified by stream_batch_handoff_transition"),
        }
    }
}

impl Drop for StreamBatchHandoff<'_> {
    fn drop(&mut self) {
        let phase = self.phase();
        if phase != StreamBatchHandoffPhase::Collected {
            let (next_phase, action) =
                stream_batch_handoff_transition(phase, StreamBatchHandoffEvent::OuterDrop)
                    .unwrap_or_else(|| {
                        panic!("invalid stream batch handoff: {phase:?} on OuterDrop")
                    });
            debug_assert_eq!(next_phase, StreamBatchHandoffPhase::Collected);
            debug_assert_eq!(action, StreamBatchHandoffAction::DropOwned);
            self.0 = StreamBatchHandoffState::Collected;
        }
    }
}

// ---------------------------------------------------------------------------
// Explicit initial/group execute handoff across `wrap_execute` `.await`
// (model-checked in crates/artemis-core/spec/IncrementalExecuteHandoff.tla)
// ---------------------------------------------------------------------------

/// Which incremental execution unit is crossing `run_execute_chain`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExecuteUnitKind {
    /// Root operation initial result (`run_initial`).
    Initial,
    /// Deferred grouped field set (`run_group_instrumented`).
    Group,
}

/// Abstract lifecycle phase of [`IncrementalExecuteHandoff`], used by
/// [`execute_handoff_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExecuteHandoffPhase {
    /// Before the base execution future has started polling.
    Pending,
    /// The base execution future started polling and has not finished yet (or
    /// was cancelled/unwound before storing its records).
    Running,
    /// The base execution future completed and deposited its discovered
    /// `Vec<NewRecord>`.
    Completed,
    /// Post-`run_execute_chain` collection (or outer future drop) has consumed
    /// the handoff state.
    Collected,
}

/// Whether the final `ExecutionResponse::data` returned by `run_execute_chain`
/// is a GraphQL object (`Some(Value::Object(_))`) or not (`None`,
/// `Some(Value::Null)`, or any other non-object `Value`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExecuteResponseDataKind {
    /// `Some(Value::Object(_))`.
    Object,
    /// `None`, `Some(Value::Null)`, or any non-object `Some(Value::_)`.
    NonObject,
}

impl ExecuteResponseDataKind {
    #[inline]
    const fn of(data: Option<&Value>) -> Self {
        match data {
            Some(Value::Object(_)) => Self::Object,
            _ => Self::NonObject,
        }
    }
}

/// Event driving [`execute_handoff_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExecuteHandoffEvent {
    /// Base execution future entered its first poll.
    BodyStart,
    /// Base execution body finished and deposits `Vec<NewRecord>`.
    BodyFinish,
    /// `run_execute_chain` returned and the unit reconciles records and
    /// response shape against the final `ExecutionResponse::data`.
    Collect {
        unit: ExecuteUnitKind,
        data: ExecuteResponseDataKind,
    },
    /// The outer `run_initial` / `run_group_instrumented` future was dropped
    /// before `Collect` ran.
    OuterDrop,
}

/// Pure decision returned by [`execute_handoff_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExecuteHandoffAction {
    /// Mark the body as actively executing (`Pending -> Running`).
    MarkRunning,
    /// Store discovered `Vec<NewRecord>` into `Completed`.
    StoreRecords,
    /// `wrap_execute` short-circuited without polling the body: deliver empty
    /// records (failing a `Group` with `None` data when `fail_group` is set).
    CollectShortCircuited { fail_group: bool },
    /// `wrap_execute` started polling the body and cancelled/dropped it (or
    /// caught an unwind) before completion: deliver empty records (failing a
    /// `Group` with `None` data when `fail_group` is set).
    CollectCancelled { fail_group: bool },
    /// Body completed and final `response.data` is `Some(Value::Object(_))`:
    /// re-filter stored `Vec<NewRecord>` against the final `response.data` so
    /// only records reachable with matching JSON value kinds survive.
    CollectFilterRecords,
    /// Body completed, but `wrap_execute` replaced/cleared `response.data` to
    /// `None`, `Some(Value::Null)`, or a non-object value: drop all stored
    /// records (and any live `ItemStream`s) and fail a `Group` when
    /// `fail_group` is set.
    CollectDropRecords { fail_group: bool },
    /// Outer future dropped: drop whatever the current state owns.
    DropOwned,
}

/// Pure 28-pair transition table for the [`IncrementalExecuteHandoff`] state
/// machine, matching `HandoffTransition(phase, ev)` in
/// `crates/artemis-core/spec/IncrementalExecuteHandoff.tla`.
/// Returns `None` for impossible `(ExecuteHandoffPhase, ExecuteHandoffEvent)` pairs.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn execute_handoff_transition(
    phase: ExecuteHandoffPhase,
    event: ExecuteHandoffEvent,
) -> Option<(ExecuteHandoffPhase, ExecuteHandoffAction)> {
    use ExecuteHandoffAction as A;
    use ExecuteHandoffEvent as E;
    use ExecuteHandoffPhase as P;
    use ExecuteResponseDataKind as D;
    use ExecuteUnitKind as U;

    Some(match phase {
        P::Pending => match event {
            E::BodyStart => (P::Running, A::MarkRunning),
            E::Collect { unit, data } => (
                P::Collected,
                A::CollectShortCircuited {
                    fail_group: matches!((unit, data), (U::Group, D::NonObject)),
                },
            ),
            E::OuterDrop => (P::Collected, A::DropOwned),
            E::BodyFinish => return None,
        },
        P::Running => match event {
            E::BodyFinish => (P::Completed, A::StoreRecords),
            E::Collect { unit, data } => (
                P::Collected,
                A::CollectCancelled {
                    fail_group: matches!((unit, data), (U::Group, D::NonObject)),
                },
            ),
            E::OuterDrop => (P::Collected, A::DropOwned),
            E::BodyStart => return None,
        },
        P::Completed => match event {
            E::Collect {
                unit: U::Initial | U::Group,
                data: D::Object,
            } => (P::Collected, A::CollectFilterRecords),
            E::Collect {
                unit,
                data: D::NonObject,
            } => (
                P::Collected,
                A::CollectDropRecords {
                    fail_group: matches!(unit, U::Group),
                },
            ),
            E::OuterDrop => (P::Collected, A::DropOwned),
            E::BodyStart | E::BodyFinish => return None,
        },
        P::Collected => match event {
            E::BodyStart | E::BodyFinish | E::Collect { .. } | E::OuterDrop => return None,
        },
    })
}

/// Inner payload of [`IncrementalExecuteHandoff`], separated so
/// [`IncrementalExecuteHandoff`] can implement [`Drop`] while moving owned
/// payloads out of `self.0`.
enum ExecuteHandoffState<'a> {
    Pending,
    Running,
    Completed(Vec<NewRecord<'a>>),
    Collected,
}

/// Explicit single-owner handoff state for `run_initial` and
/// `run_group_instrumented` across `run_execute_chain(...).await`.
struct IncrementalExecuteHandoff<'a>(ExecuteHandoffState<'a>);

impl<'a> IncrementalExecuteHandoff<'a> {
    const fn pending() -> Self {
        Self(ExecuteHandoffState::Pending)
    }

    const fn phase(&self) -> ExecuteHandoffPhase {
        match &self.0 {
            ExecuteHandoffState::Pending => ExecuteHandoffPhase::Pending,
            ExecuteHandoffState::Running => ExecuteHandoffPhase::Running,
            ExecuteHandoffState::Completed(_) => ExecuteHandoffPhase::Completed,
            ExecuteHandoffState::Collected => ExecuteHandoffPhase::Collected,
        }
    }

    fn mark_running(&mut self) {
        let phase = self.phase();
        let (next_phase, action) =
            execute_handoff_transition(phase, ExecuteHandoffEvent::BodyStart)
                .unwrap_or_else(|| panic!("invalid execute handoff: {phase:?} on BodyStart"));
        debug_assert_eq!(next_phase, ExecuteHandoffPhase::Running);
        debug_assert_eq!(action, ExecuteHandoffAction::MarkRunning);
        self.0 = ExecuteHandoffState::Running;
    }

    fn store_records(&mut self, records: Vec<NewRecord<'a>>) {
        let phase = self.phase();
        let (next_phase, action) =
            execute_handoff_transition(phase, ExecuteHandoffEvent::BodyFinish)
                .unwrap_or_else(|| panic!("invalid execute handoff: {phase:?} on BodyFinish"));
        debug_assert_eq!(next_phase, ExecuteHandoffPhase::Completed);
        debug_assert_eq!(action, ExecuteHandoffAction::StoreRecords);
        self.0 = ExecuteHandoffState::Completed(records);
    }

    fn collect_initial(mut self, response: &mut ExecutionResponse) -> Vec<NewRecord<'a>> {
        let phase = self.phase();
        let data_kind = ExecuteResponseDataKind::of(response.data.as_ref());
        let (next_phase, action) = execute_handoff_transition(
            phase,
            ExecuteHandoffEvent::Collect {
                unit: ExecuteUnitKind::Initial,
                data: data_kind,
            },
        )
        .unwrap_or_else(|| {
            panic!("invalid execute handoff: {phase:?} on Collect(Initial, {data_kind:?})")
        });
        debug_assert_eq!(next_phase, ExecuteHandoffPhase::Collected);
        // Clear any placeholder `IncrementalParts { has_next: true }` set by
        // `run_initial_body` for `on_execute_end` (e.g. `CacheControlInstrumentation`).
        // `publish` builds the real `IncrementalParts` via `PayloadBuilder::initial`
        // iff `graph.has_next()` is true; otherwise `InitialComplete` must have
        // `incremental == None`.
        response.incremental = None;
        match (
            std::mem::replace(&mut self.0, ExecuteHandoffState::Collected),
            action,
        ) {
            (
                ExecuteHandoffState::Completed(mut records),
                ExecuteHandoffAction::CollectFilterRecords,
            ) => {
                filter_reachable_records(&mut records, &[], response.data.as_ref(), None);
                records
            }
            (
                ExecuteHandoffState::Completed(records),
                ExecuteHandoffAction::CollectDropRecords { fail_group },
            ) => {
                debug_assert!(!fail_group);
                drop(records);
                Vec::new()
            }
            (
                ExecuteHandoffState::Pending,
                ExecuteHandoffAction::CollectShortCircuited { fail_group },
            )
            | (
                ExecuteHandoffState::Running,
                ExecuteHandoffAction::CollectCancelled { fail_group },
            ) => {
                debug_assert!(!fail_group);
                Vec::new()
            }
            _ => unreachable!("phase and action verified by execute_handoff_transition"),
        }
    }

    fn collect_group(
        mut self,
        root_path: &[PathSegment],
        data: Option<Value>,
    ) -> (Option<OrderedMap<String, Value>>, Vec<NewRecord<'a>>) {
        let phase = self.phase();
        let data_kind = ExecuteResponseDataKind::of(data.as_ref());
        let (next_phase, action) = execute_handoff_transition(
            phase,
            ExecuteHandoffEvent::Collect {
                unit: ExecuteUnitKind::Group,
                data: data_kind,
            },
        )
        .unwrap_or_else(|| {
            panic!("invalid execute handoff: {phase:?} on Collect(Group, {data_kind:?})")
        });
        debug_assert_eq!(next_phase, ExecuteHandoffPhase::Collected);
        match (
            std::mem::replace(&mut self.0, ExecuteHandoffState::Collected),
            action,
        ) {
            (
                ExecuteHandoffState::Completed(mut records),
                ExecuteHandoffAction::CollectFilterRecords,
            ) => {
                filter_reachable_records(&mut records, root_path, data.as_ref(), None);
                let Some(Value::Object(map)) = data else {
                    unreachable!("CollectFilterRecords requires Value::Object data");
                };
                (Some(map), records)
            }
            (
                ExecuteHandoffState::Completed(records),
                ExecuteHandoffAction::CollectDropRecords { fail_group },
            ) => {
                debug_assert!(fail_group);
                drop(records);
                (None, Vec::new())
            }
            (
                ExecuteHandoffState::Pending,
                ExecuteHandoffAction::CollectShortCircuited { fail_group },
            )
            | (
                ExecuteHandoffState::Running,
                ExecuteHandoffAction::CollectCancelled { fail_group },
            ) => {
                let obj = if fail_group {
                    None
                } else {
                    match data {
                        Some(Value::Object(map)) => Some(map),
                        _ => unreachable!("!fail_group requires Value::Object data"),
                    }
                };
                (obj, Vec::new())
            }
            _ => unreachable!("phase and action verified by execute_handoff_transition"),
        }
    }
}

impl Drop for IncrementalExecuteHandoff<'_> {
    fn drop(&mut self) {
        let phase = self.phase();
        if phase != ExecuteHandoffPhase::Collected {
            let (next_phase, action) =
                execute_handoff_transition(phase, ExecuteHandoffEvent::OuterDrop)
                    .unwrap_or_else(|| panic!("invalid execute handoff: {phase:?} on OuterDrop"));
            debug_assert_eq!(next_phase, ExecuteHandoffPhase::Collected);
            debug_assert_eq!(action, ExecuteHandoffAction::DropOwned);
            self.0 = ExecuteHandoffState::Collected;
        }
    }
}

/// A stream discovered by a unit: a `@stream` list field past its
/// `initialCount`.
pub(crate) struct StreamRecord<'a> {
    pub(crate) path: Vec<PathSegment>,
    pub(crate) label: Option<String>,
    pub(crate) source: StreamSource,
    pub(crate) local_context: LocalContext,
    /// Index of the next item in the list.
    pub(crate) next_index: usize,
    pub(crate) item_type: &'a TypeRef,
    pub(crate) parent_type_name: &'a str,
    pub(crate) field_name: &'a str,
    pub(crate) nodes: Vec<&'a ast::Field>,
    /// `true` if items need the incremental executor (their subtree has an
    /// active `@defer` / `@stream`).
    pub(crate) item_spine: bool,
    /// Pre-compiled item completion plan when `!item_spine`.
    pub(crate) item_plan: Option<CompiledItemPlan<'a>>,
}

impl StreamRecord<'_> {
    fn take_source(&mut self) -> StreamSource {
        std::mem::replace(&mut self.source, StreamSource::Empty)
    }
}

/// Work discovered by a unit.
pub(crate) enum NewRecord<'a> {
    Fragment(FragmentRecord),
    Group(GroupRecord<'a>),
    Stream(StreamRecord<'a>),
}

impl NewRecord<'_> {
    fn path(&self) -> &[PathSegment] {
        match self {
            Self::Fragment(f) => &f.path,
            Self::Group(g) => &g.path,
            Self::Stream(s) => &s.path,
        }
    }
}

/// One execution unit in progress.
struct Unit<'a> {
    op: &'a OpCtx<'a>,
    ctx: ExecCtx<'a>,
    records: Mutex<Vec<NewRecord<'a>>>,
    is_followup: bool,
}

impl<'a> Unit<'a> {
    fn new(op: &'a OpCtx<'a>) -> Self {
        Self::with_kind(op, false)
    }

    fn new_followup(op: &'a OpCtx<'a>) -> Self {
        Self::with_kind(op, true)
    }

    fn with_kind(op: &'a OpCtx<'a>, is_followup: bool) -> Self {
        let execution_id = if op.execute_instrumentations.is_empty() && !op.has_field_hooks {
            ExecutionId::NONE
        } else {
            ExecutionId::next()
        };
        Self {
            op,
            ctx: ExecCtx {
                schema: op.schema,
                source: op.source,
                operation: op.operation,
                fragments: op.fragments,
                variables: op.variables,
                data: op.data,
                root_field_local: None,
                extensions: op.extensions,
                request_resolvers: op.resolvers,
                instrumentations: op.field_instrumentations,
                request_states: op.request_states,
                field_mask: op.field_mask,
                field_cb_mask: op.field_cb_mask,
                has_field_hooks: op.has_field_hooks,
                has_field_callbacks: op.has_field_callbacks,
                has_field_wrappers: op.has_field_wrappers,
                execution_id,
                errors: ErrorSink::new(op.source),
                response_headers: crate::ResponseHeaderSink::with_execution_id(execution_id),
                cancellation: op.data.get::<Cancellation>(),
            },
            records: Mutex::new(Vec::new()),
            is_followup,
        }
    }

    fn info(&self) -> ExecutionInfo<'a> {
        ExecutionInfo {
            execution_id: self.ctx.execution_id,
            schema: self.op.schema,
            document: self.op.document,
            operation_name: self.op.operation_name,
            operation_type: self.op.operation.operation_type,
            operation: self.op.operation,
            data: self.op.data,
            extensions: self.op.extensions,
            request_state: None,
            is_incremental_followup: self.is_followup,
        }
    }

    fn record(&self, record: NewRecord<'a>) {
        self.records
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(record);
    }

    fn located(&self, err: FieldError, node: &ast::Field, path: Vec<PathSegment>) -> GraphQLError {
        err.into_graphql_error(self.ctx.location(node.span), path)
    }

    /// Finish the unit, returning its errors, drained response headers, and
    /// reachable records.
    fn finish_with_headers(
        self,
        root_path: &[PathSegment],
        root: Option<&Value>,
        item_offset: Option<usize>,
    ) -> (
        Vec<GraphQLError>,
        crate::ResponseHeaders,
        Vec<NewRecord<'a>>,
    ) {
        let mut records = self
            .records
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        filter_reachable_records(&mut records, root_path, root, item_offset);
        (
            self.ctx.errors.into_errors(),
            self.ctx.response_headers.into_headers(),
            records,
        )
    }

    /// Finish the unit: its errors and the records still reachable from
    /// `root` (the unit's data, rooted at `root_path`; for a stream batch the
    /// items, starting at list index `item_offset`).
    fn finish(
        self,
        root_path: &[PathSegment],
        root: Option<&Value>,
        item_offset: Option<usize>,
    ) -> (Vec<GraphQLError>, Vec<NewRecord<'a>>) {
        let (errors, _headers, records) = self.finish_with_headers(root_path, root, item_offset);
        (errors, records)
    }
}

/// `true` iff `records` discovered by `run_initial_body` will produce at least
/// one follow-up incremental payload (`Graph::has_next() == true`).
#[inline]
fn has_pending_incremental(records: &[NewRecord<'_>]) -> bool {
    records
        .iter()
        .any(|r| matches!(r, NewRecord::Group(_) | NewRecord::Stream(_)))
}

/// Filter `records` in place, retaining only records whose path is reachable
/// from `root` (rooted at `root_path`, with optional list `item_offset`) and
/// resolves to a matching GraphQL container kind (`Value::Object` for deferred
/// fragments/groups, `Value::List` for streams). Unreachable records (and any
/// live `ItemStream`s they own) are dropped immediately.
fn filter_reachable_records(
    records: &mut Vec<NewRecord<'_>>,
    root_path: &[PathSegment],
    root: Option<&Value>,
    item_offset: Option<usize>,
) {
    if records.is_empty() {
        return;
    }
    let Some(data) = root else {
        records.clear();
        return;
    };
    records.retain(|r| record_reachable(data, r, root_path, item_offset));
}

fn record_reachable(
    root: &Value,
    record: &NewRecord<'_>,
    root_path: &[PathSegment],
    item_offset: Option<usize>,
) -> bool {
    let Some(rel) = record.path().get(root_path.len()..) else {
        return false;
    };
    let Some(target) = resolve_path(root, rel, item_offset) else {
        return false;
    };
    match record {
        NewRecord::Fragment(_) | NewRecord::Group(_) => matches!(target, Value::Object(_)),
        NewRecord::Stream(_) => matches!(target, Value::List(_)),
    }
}

/// Resolve `rel` from `root` (the first segment indexes stream items from
/// `item_offset` when set).
fn resolve_path<'v>(
    root: &'v Value,
    rel: &[PathSegment],
    item_offset: Option<usize>,
) -> Option<&'v Value> {
    let mut cur = root;
    for (i, seg) in rel.iter().enumerate() {
        let next = match (seg, cur) {
            (PathSegment::Field(name), Value::Object(map)) => map.get(name),
            (PathSegment::Index(idx), Value::List(items)) => {
                let idx = match item_offset {
                    Some(offset) if i == 0 => idx.checked_sub(offset),
                    _ => Some(*idx),
                };
                idx.and_then(|idx| items.get(idx))
            }
            _ => None,
        };
        cur = next?;
    }
    Some(cur)
}

fn with_field(path: &[PathSegment], name: &str) -> Vec<PathSegment> {
    let mut out = Vec::with_capacity(path.len() + 1);
    out.extend_from_slice(path);
    out.push(PathSegment::Field(name.to_owned()));
    out
}

fn with_index(path: &[PathSegment], idx: usize) -> Vec<PathSegment> {
    let mut out = Vec::with_capacity(path.len() + 1);
    out.extend_from_slice(path);
    out.push(PathSegment::Index(idx));
    out
}

const fn null_or_bubble(field_def: &FieldDef) -> FieldOutcome {
    if field_def.ty.is_non_null() {
        FieldOutcome::NullBubble
    } else {
        FieldOutcome::Value(Value::Null)
    }
}

async fn next_item(stream: &mut ItemStream) -> Option<Result<ResolvedValue, FieldError>> {
    std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await
}

/// Canonicalize a per-item local-context slice for a list slice of length
/// `len`: truncates any out-of-bounds trailing entries beyond `len`,
/// canonicalizes every entry (dropping no-op trees), and collapses all-`None`
/// slices to `None`.
fn canonicalize_item_locals(
    mut locals: Vec<Option<LocalContextTree>>,
    len: usize,
) -> Option<Vec<Option<LocalContextTree>>> {
    locals.truncate(len);
    let mut any_some = false;
    for slot in &mut locals {
        if let Some(tree) = slot.take()
            && let Some(canon) = tree.canonicalize()
        {
            any_some = true;
            *slot = Some(canon);
        }
    }
    any_some.then_some(locals)
}

/// Canonicalize a single async item's optional [`LocalContextTree`] into a
/// 1-element `item_locals` vec (or `None` when absent or a no-op).
fn canonicalize_single_item_local(
    local_context: Option<Box<LocalContextTree>>,
) -> Option<Vec<Option<LocalContextTree>>> {
    local_context
        .and_then(|tree| (*tree).canonicalize())
        .map(|tree| vec![Some(tree)])
}

// ---------------------------------------------------------------------------
// Units
// ---------------------------------------------------------------------------

/// Outcome of one incremental execution unit (`run_initial`, `start_group_step`,
/// `start_stream_batch`, and their async runners).
///
/// Mirrors [`ExecuteOutcome`] across both instrumented and uninstrumented
/// incremental units so [`publish`](super::publisher::publish) never treats an
/// aborted unit as completed work and never discards a committed terminal unit
/// into a timeout response.
pub(crate) enum UnitOutcome<T> {
    /// The unit committed before cancellation (and ran `on_execute_end` if
    /// `EXECUTE` instrumentation was active).
    Committed(T),
    /// The unit aborted cooperatively on cancellation (and cancelled any open
    /// `EXECUTE` hooks via `on_execute_cancelled`).
    TimedOut,
}

impl<T> UnitOutcome<T> {
    /// Apply `f` to a committed unit's result.
    #[inline]
    pub(crate) fn map<U>(self, f: impl FnOnce(T) -> U) -> UnitOutcome<U> {
        match self {
            Self::Committed(done) => UnitOutcome::Committed(f(done)),
            Self::TimedOut => UnitOutcome::TimedOut,
        }
    }
}

/// The initial result: the operation's root selection set.
pub(crate) struct InitialDone<'a> {
    pub(crate) response: ExecutionResponse,
    pub(crate) records: Vec<NewRecord<'a>>,
}

/// Execute the initial result.
pub(crate) async fn run_initial<'a>(
    op: &'a OpCtx<'a>,
    root_value: &'a Value,
) -> UnitOutcome<InitialDone<'a>> {
    let unit = Unit::new(op);
    if op.execute_instrumentations.is_empty() {
        if op.abort_if_cancelled() {
            return UnitOutcome::TimedOut;
        }
        let done = run_initial_body(unit, root_value).await;
        if op.abort_if_cancelled() {
            return UnitOutcome::TimedOut;
        }
        return UnitOutcome::Committed(done);
    }
    let exec_ctx = ExecuteContext {
        info: unit.info(),
        variables: op.variables,
    };
    let handoff = Mutex::new(IncrementalExecuteHandoff::pending());
    let handoff_ref = &handoff;
    let outcome = run_execute_chain(
        op.execute_instrumentations,
        op.request_states,
        op.execute_mask,
        exec_ctx,
        move || async move {
            handoff_ref
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .mark_running();
            let done = run_initial_body(unit, root_value).await;
            handoff_ref
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .store_records(done.records);
            done.response
        },
    )
    .await;
    let mut response = match outcome {
        ExecuteOutcome::Committed(resp) => resp,
        ExecuteOutcome::TimedOut => return UnitOutcome::TimedOut,
    };
    let records = handoff
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .collect_initial(&mut response);
    UnitOutcome::Committed(InitialDone { response, records })
}

async fn run_initial_body<'a>(unit: Unit<'a>, root_value: &'a Value) -> InitialDone<'a> {
    let op = unit.op;
    let root_type = op
        .schema
        .root_type(op.operation.operation_type)
        .expect("prepare_operation checked the root type");
    let serial = op.operation.operation_type == ast::OperationType::Mutation;
    let result = match execute_root_selection_step(
        &unit,
        root_type,
        root_value,
        &[(&op.operation.selection_set, None)],
        &[],
        op.local_context,
        &DeferSet::default(),
        DeferMap::default(),
        serial,
    ) {
        StepResult::Ready(r) => r,
        StepResult::Pending(fut) => fut.await,
    };
    let data = match result {
        Ok(map) => Value::Object(map),
        Err(NullBubble) => Value::Null,
    };
    let (errors, headers, records) = unit.finish_with_headers(&[], Some(&data), None);
    let has_pending = has_pending_incremental(&records);
    let incremental = (has_pending && !op.execute_instrumentations.is_empty()).then(|| {
        Box::new(crate::incremental::IncrementalParts {
            pending: Vec::new(),
            incremental: Vec::new(),
            completed: Vec::new(),
            has_next: true,
        })
    });
    let response = ExecutionResponse {
        data: Some(data),
        errors,
        extensions: OrderedMap::new(),
        incremental,
        headers: if has_pending {
            crate::ResponseHeaders::new()
        } else {
            headers
        },
    };
    InitialDone { response, records }
}

/// A finished deferred grouped field set.
pub(crate) struct GroupDone<'a> {
    /// Path of the group's parent object, returned from `GroupRecord` so
    /// `Graph` never clones it up front.
    pub(crate) path: Vec<PathSegment>,
    /// The fields' object data, or `None` if a null bubbled to the fragment
    /// boundary (or `wrap_execute` returned non-object data; the fragments fail
    /// with `errors`).
    pub(crate) data: Option<OrderedMap<String, Value>>,
    pub(crate) errors: Vec<GraphQLError>,
    pub(crate) extensions: OrderedMap<String, Value>,
    pub(crate) records: Vec<NewRecord<'a>>,
}

/// Start a deferred grouped field set, running synchronously without boxing
/// when uninstrumented and its fields cannot suspend (no custom resolvers in
/// the selected subtree, or a single leaf field whose resolver returns
/// `ResolveFuture::Ready` via `resolve_detached_borrowed`).
#[allow(clippy::too_many_lines)]
pub(crate) fn start_group_step<'a>(
    op: &'a OpCtx<'a>,
    mut record: GroupRecord<'a>,
) -> StepResult<'a, UnitOutcome<GroupDone<'a>>> {
    if op.abort_if_cancelled() {
        return StepResult::Ready(UnitOutcome::TimedOut);
    }
    if op.general
        || !op.execute_instrumentations.is_empty()
        || !op.field_instrumentations.is_empty()
    {
        return StepResult::Pending(if op.execute_instrumentations.is_empty() {
            Box::pin(run_group_uninstrumented(op, record))
        } else {
            Box::pin(run_group_instrumented(op, record))
        });
    }

    if group_has_no_custom_resolvers(op, record.parent_type, &record.fields) {
        op.hit(FastPath::InlineGroup);
        let ctx = ExecCtx {
            schema: op.schema,
            source: op.source,
            operation: op.operation,
            fragments: op.fragments,
            variables: op.variables,
            data: op.data,
            root_field_local: None,
            extensions: op.extensions,
            request_resolvers: op.resolvers,
            instrumentations: &[],
            request_states: op.request_states,
            field_mask: 0,
            field_cb_mask: 0,
            has_field_hooks: false,
            has_field_callbacks: false,
            has_field_wrappers: false,
            execution_id: ExecutionId::NONE,
            errors: ErrorSink::new(op.source),
            response_headers: crate::ResponseHeaderSink::new(),
            cancellation: op.data.get::<Cancellation>(),
        };
        let mut entries: Vec<(String, Value)> = Vec::with_capacity(record.fields.len());
        let mut bubbled = false;
        for (key, group) in record.fields {
            if ctx.is_cancelled() {
                if let Some(cancel) = ctx.cancellation {
                    cancel.trigger();
                }
                return StepResult::Ready(UnitOutcome::TimedOut);
            }
            let outcome = if let [only] = group.as_slice() {
                delegate_field_step(
                    &ctx,
                    record.parent_type,
                    record.parent_value.as_ref(),
                    key,
                    std::slice::from_ref(&only.node),
                    &record.path,
                    &record.local_context,
                )
            } else {
                let nodes: Vec<&'a ast::Field> = group.iter().map(|d| d.node).collect();
                delegate_field_step(
                    &ctx,
                    record.parent_type,
                    record.parent_value.as_ref(),
                    key,
                    &nodes,
                    &record.path,
                    &record.local_context,
                )
            };
            match outcome {
                StepResult::Ready(FieldOutcome::Value(v)) => entries.push((key.to_owned(), v)),
                StepResult::Ready(FieldOutcome::Omit) => {}
                StepResult::Ready(FieldOutcome::NullBubble) => bubbled = true,
                StepResult::Pending(_) => {
                    unreachable!("resolver-free delegable group suspended")
                }
            }
        }
        if op.abort_if_cancelled() {
            return StepResult::Ready(UnitOutcome::TimedOut);
        }
        let data = (!bubbled).then(|| OrderedMap::from_unique_entries(entries));
        return StepResult::Ready(UnitOutcome::Committed(GroupDone {
            path: record.path,
            data,
            errors: ctx.errors.into_errors(),
            extensions: OrderedMap::new(),
            records: Vec::new(),
        }));
    }

    // Single delegable leaf field with a custom resolver: call
    // `resolve_detached_borrowed` so synchronous resolvers (e.g.
    // `artemis-server`'s `SyncFn`) complete without boxing a `GroupDone`
    // future, while async resolvers hand off their future directly.
    if record.fields.len() == 1 && record.fields[0].1.len() == 1 {
        let (key, ref group) = record.fields[0];
        let node = group[0].node;
        let field_name = node.name.as_str();
        if !op.analysis.subtree_active(node)
            && active_stream(node, op.variables).is_none()
            && let Some(field_def) = op
                .schema
                .get_object_field_def(record.parent_type, field_name)
            && matches!(field_def.ty.nullable_type(), TypeRef::Named(_))
            && let Some(type_def) = op.schema.type_def(field_def.ty.type_name())
            && matches!(type_def, TypeDef::Scalar(_) | TypeDef::Enum(_))
            && let Some(resolver) = op
                .resolvers
                .and_then(|r| r.field_resolver(&record.parent_type.name, field_name))
                .or_else(|| {
                    op.schema
                        .resolvers()
                        .field_resolver(&record.parent_type.name, field_name)
                })
        {
            let field_path = with_field(&record.path, key);
            let arguments = if field_def.arguments.is_empty() {
                OrderedMap::new()
            } else {
                match coerce_argument_values(
                    op.schema,
                    &field_def.arguments,
                    &node.arguments,
                    op.variables,
                    op.source,
                ) {
                    Ok(args) => args,
                    Err(mut err) => {
                        err.path = field_path;
                        if err.locations.is_empty()
                            && let Some(src) = op.source
                        {
                            err.locations
                                .push(SourceLocation::from_span(src, node.span));
                        }
                        let data = (!field_def.ty.is_non_null()).then(|| {
                            let mut map = OrderedMap::with_capacity(1);
                            map.push_unique(key.to_owned(), Value::Null);
                            map
                        });
                        return StepResult::Ready(UnitOutcome::Committed(GroupDone {
                            path: record.path,
                            data,
                            errors: vec![*err],
                            extensions: OrderedMap::new(),
                            records: Vec::new(),
                        }));
                    }
                }
            };

            let errors = ErrorSink::new(op.source);
            let response_headers = crate::ResponseHeaderSink::new();
            let rctx = ResolveContext {
                schema: op.schema,
                parent: record.parent_value.as_ref(),
                parent_type: record.parent_type,
                field_def,
                field_node: node,
                field_nodes: std::slice::from_ref(&node),
                arguments: &arguments,
                variables: op.variables,
                extensions: op.extensions,
                path: &field_path,
                data: op.data,
                local_context: &record.local_context,
                operation: op.operation,
                fragments: op.fragments,
                errors: &errors,
                response_headers: &response_headers,
            };
            if let Some(resolved) = resolver.resolve_detached_borrowed(rctx) {
                op.hit(FastPath::SingleLeafGroup);
                let parent_type_name = record.parent_type.name.as_str();
                let path = std::mem::take(&mut record.path);
                let span = node.span;
                return match resolved {
                    ResolveFuture::Ready(res) => {
                        if op.abort_if_cancelled() {
                            return StepResult::Ready(UnitOutcome::TimedOut);
                        }
                        StepResult::Ready(UnitOutcome::Committed(finish_single_leaf_group(
                            op.source,
                            errors,
                            path,
                            field_path,
                            parent_type_name,
                            field_def,
                            type_def,
                            key,
                            span,
                            res,
                        )))
                    }
                    ResolveFuture::Pending(fut) => StepResult::Pending(Box::pin(async move {
                        let res = fut.await;
                        if op.abort_if_cancelled() {
                            return UnitOutcome::TimedOut;
                        }
                        UnitOutcome::Committed(finish_single_leaf_group(
                            op.source,
                            errors,
                            path,
                            field_path,
                            parent_type_name,
                            field_def,
                            type_def,
                            key,
                            span,
                            res,
                        ))
                    })),
                };
            }
        }
    }

    StepResult::Pending(Box::pin(run_group_uninstrumented(op, record)))
}

#[allow(clippy::too_many_arguments)]
fn finish_single_leaf_group<'a>(
    source: Option<&str>,
    errors: ErrorSink<'_>,
    path: Vec<PathSegment>,
    field_path: Vec<PathSegment>,
    parent_type_name: &str,
    field_def: &FieldDef,
    type_def: &TypeDef,
    key: &str,
    span: ast::Span,
    resolved: Result<ResolvedValue, FieldError>,
) -> GroupDone<'a> {
    let mut all_errors = errors.into_errors();
    let non_null = field_def.ty.is_non_null();
    let outcome = match resolved.map(|rv| rv.value) {
        Err(err) => {
            let loc = source.map(|src| SourceLocation::from_span(src, span));
            all_errors.push(err.into_graphql_error(loc, field_path));
            if non_null { None } else { Some(Value::Null) }
        }
        Ok(Value::Null) => {
            if non_null {
                let mut err = GraphQLError::new(format!(
                    "Cannot return null for non-nullable field {parent_type_name}.{}.",
                    field_def.name
                ))
                .with_path(field_path);
                if let Some(src) = source {
                    err = err.with_location(SourceLocation::from_span(src, span));
                }
                all_errors.push(err);
                None
            } else {
                Some(Value::Null)
            }
        }
        Ok(val) => match serialize_leaf_value_owned(type_def, val) {
            Ok(serialized) => Some(serialized),
            Err(err) => {
                let loc = source.map(|src| SourceLocation::from_span(src, span));
                all_errors.push(err.into_graphql_error(loc, field_path));
                if non_null { None } else { Some(Value::Null) }
            }
        },
    };
    let data = outcome.map(|v| {
        let mut map = OrderedMap::with_capacity(1);
        map.push_unique(key.to_owned(), v);
        map
    });
    GroupDone {
        path,
        data,
        errors: all_errors,
        extensions: OrderedMap::new(),
        records: Vec::new(),
    }
}

fn has_custom_field_resolver(op: &OpCtx<'_>, type_name: &str, field_name: &str) -> bool {
    op.resolvers
        .and_then(|r| r.field_resolver(type_name, field_name))
        .is_some()
        || op
            .schema
            .resolvers()
            .field_resolver(type_name, field_name)
            .is_some()
}

fn group_has_no_custom_resolvers(
    op: &OpCtx<'_>,
    parent_type: &ObjectType,
    fields: &GroupedFields<'_>,
) -> bool {
    fields.iter().all(|(_, group)| {
        let first = &group[0];
        for d in group {
            if op.analysis.subtree_active(d.node)
                || active_stream(d.node, op.variables).is_some()
                || !same_tag(d.tag.as_ref(), first.tag.as_ref())
            {
                return false;
            }
        }
        let field_name = first.node.name.as_str();
        if field_name.starts_with("__") {
            return field_name == "__typename";
        }
        if has_custom_field_resolver(op, &parent_type.name, field_name) {
            return false;
        }
        let Some(field_def) = op.schema.get_object_field_def(parent_type, field_name) else {
            return true;
        };
        let Some(target) = op.schema.type_def(field_def.ty.type_name()) else {
            return false;
        };
        match target {
            TypeDef::Scalar(_) | TypeDef::Enum(_) => true,
            TypeDef::Object(child_obj) => group.iter().all(|d| {
                d.node
                    .selection_set
                    .as_ref()
                    .is_none_or(|ss| selection_set_has_no_custom_resolvers(op, child_obj, ss, 0))
            }),
            _ => false,
        }
    })
}

fn selection_set_has_no_custom_resolvers(
    op: &OpCtx<'_>,
    parent_type: &ObjectType,
    ss: &ast::SelectionSet,
    depth: usize,
) -> bool {
    if depth >= 4 {
        return false;
    }
    if op
        .resolvers
        .and_then(|r| r.get_type_fields(&parent_type.name))
        .is_some()
        || op
            .schema
            .resolvers()
            .get_type_fields(&parent_type.name)
            .is_some()
    {
        return false;
    }
    for sel in &ss.selections {
        match sel {
            ast::Selection::Field(field) => {
                let fname = field.name.as_str();
                if fname.starts_with("__") {
                    if fname != "__typename" {
                        return false;
                    }
                    continue;
                }
                let Some(fd) = op.schema.get_object_field_def(parent_type, fname) else {
                    continue;
                };
                match op.schema.type_def(fd.ty.type_name()) {
                    Some(TypeDef::Scalar(_) | TypeDef::Enum(_)) => {}
                    Some(TypeDef::Object(child_obj)) => {
                        if let Some(sub) = &field.selection_set
                            && !selection_set_has_no_custom_resolvers(op, child_obj, sub, depth + 1)
                        {
                            return false;
                        }
                    }
                    _ => return false,
                }
            }
            ast::Selection::InlineFragment(inline) => {
                if !selection_set_has_no_custom_resolvers(
                    op,
                    parent_type,
                    &inline.selection_set,
                    depth + 1,
                ) {
                    return false;
                }
            }
            ast::Selection::FragmentSpread(spread) => {
                let Some(frag) = op.fragments.get(spread.name.as_str()) else {
                    return false;
                };
                if !selection_set_has_no_custom_resolvers(
                    op,
                    parent_type,
                    &frag.selection_set,
                    depth + 1,
                ) {
                    return false;
                }
            }
        }
    }
    true
}

/// Execute a deferred grouped field set without `EXECUTE` hooks (small future).
async fn run_group_uninstrumented<'a>(
    op: &'a OpCtx<'a>,
    record: GroupRecord<'a>,
) -> UnitOutcome<GroupDone<'a>> {
    if op.abort_if_cancelled() {
        return UnitOutcome::TimedOut;
    }
    let unit = Unit::new(op);
    let done = run_group_body(unit, record).await;
    if op.abort_if_cancelled() {
        return UnitOutcome::TimedOut;
    }
    UnitOutcome::Committed(done)
}

/// Execute a deferred grouped field set with `EXECUTE` instrumentation hooks.
#[cold]
async fn run_group_instrumented<'a>(
    op: &'a OpCtx<'a>,
    record: GroupRecord<'a>,
) -> UnitOutcome<GroupDone<'a>> {
    let unit = Unit::new_followup(op);
    let exec_ctx = ExecuteContext {
        info: unit.info(),
        variables: op.variables,
    };
    let GroupRecord {
        path,
        parent_type,
        parent_value,
        local_context,
        fields,
        defer_set,
        defer_map,
        ..
    } = record;
    let handoff = Mutex::new(IncrementalExecuteHandoff::pending());
    let handoff_ref = &handoff;
    let path_ref = &path;
    let outcome = run_execute_chain(
        op.execute_instrumentations,
        op.request_states,
        op.execute_mask,
        exec_ctx,
        move || async move {
            handoff_ref
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .mark_running();
            let result = match execute_fields_step(
                &unit,
                parent_type,
                parent_value.as_ref(),
                fields,
                path_ref,
                &local_context,
                &defer_set,
                &defer_map,
                false,
            ) {
                StepResult::Ready(r) => r,
                StepResult::Pending(fut) => fut.await,
            };
            let data = result.ok().map(Value::Object);
            let (errors, records) = unit.finish(path_ref, data.as_ref(), None);
            handoff_ref
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .store_records(records);
            ExecutionResponse::new(data, errors)
        },
    )
    .await;
    let response = match outcome {
        ExecuteOutcome::Committed(resp) => resp,
        ExecuteOutcome::TimedOut => return UnitOutcome::TimedOut,
    };
    let (data, records) = handoff
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .collect_group(&path, response.data);
    UnitOutcome::Committed(GroupDone {
        path,
        data,
        errors: response.errors,
        extensions: response.extensions,
        records,
    })
}

async fn run_group_body<'a>(unit: Unit<'a>, record: GroupRecord<'a>) -> GroupDone<'a> {
    let GroupRecord {
        path,
        parent_type,
        parent_value,
        local_context,
        fields,
        defer_set,
        defer_map,
        ..
    } = record;
    let result = match execute_fields_step(
        &unit,
        parent_type,
        parent_value.as_ref(),
        fields,
        &path,
        &local_context,
        &defer_set,
        &defer_map,
        false,
    ) {
        StepResult::Ready(r) => r,
        StepResult::Pending(fut) => fut.await,
    };
    let data = result.ok().map(Value::Object);
    let (errors, records) = unit.finish(&path, data.as_ref(), None);
    let data = match data {
        Some(Value::Object(map)) => Some(map),
        _ => None,
    };
    GroupDone {
        path,
        data,
        errors,
        extensions: OrderedMap::new(),
        records,
    }
}

/// How a stream batch ended.
pub(crate) enum BatchEnd<'a> {
    /// More items may follow: carries the live [`StreamRecord`] back to the
    /// publisher (only possible for `StreamSource::Async`).
    More(Box<StreamRecord<'a>>),
    /// The source has no more items; the record and any async stream have
    /// already been dropped.
    Exhausted,
    /// The stream ended with these errors (a non-null item error or a
    /// source error); the record and any async stream have already been dropped.
    Failed(Vec<GraphQLError>),
}

/// Non-empty items delivered by one stream batch, paired with their item-level
/// errors and reachable nested incremental records.
///
/// Bundling these under `Option<StreamDeliveredItems>` on [`StreamDone`] makes
/// empty-items delivery with dangling item errors or orphaned nested records
/// unrepresentable.
pub(crate) struct StreamDeliveredItems<'a> {
    pub(crate) items: Vec<Value>,
    pub(crate) errors: Vec<GraphQLError>,
    pub(crate) records: Vec<NewRecord<'a>>,
}

/// A finished stream item batch.
pub(crate) struct StreamDone<'a> {
    /// Delivered items, item-level errors, and reachable nested records
    /// (`None` when the batch delivers no items).
    pub(crate) delivered: Option<StreamDeliveredItems<'a>>,
    pub(crate) extensions: OrderedMap<String, Value>,
    pub(crate) end: BatchEnd<'a>,
}

/// Split `errors` into `(item_errors, terminal_errors)` for a failed stream
/// batch (`failed_at == None` for an async source error; `failed_at == Some(idx)`
/// for a non-null item failure at list index `idx`).
fn split_terminal_errors(
    depth: usize,
    failed_at: Option<usize>,
    errors: Vec<GraphQLError>,
) -> (Vec<GraphQLError>, Vec<GraphQLError>) {
    let Some(failed) = failed_at else {
        return (Vec::new(), errors);
    };
    let mut item_errors = Vec::new();
    let mut terminal = Vec::new();
    for err in errors {
        match err.path.get(depth) {
            Some(PathSegment::Index(idx)) if *idx == failed => terminal.push(err),
            _ => item_errors.push(err),
        }
    }
    (item_errors, terminal)
}

/// Discard errors belonging to items past `failed_at` (those items were
/// dropped when the non-null error bubbled).
fn filter_errors_up_to_failed(
    depth: usize,
    failed: usize,
    all_errors: Vec<GraphQLError>,
) -> Vec<GraphQLError> {
    all_errors
        .into_iter()
        .filter(
            |err| !matches!(err.path.get(depth), Some(PathSegment::Index(idx)) if *idx > failed),
        )
        .collect()
}

/// Raw outcome of `run_stream_batch_body` before hook reconciliation.
struct StreamBatchBodyResult<'a> {
    stream_path: Vec<PathSegment>,
    start_index: usize,
    items: Vec<Value>,
    errors: Vec<GraphQLError>,
    body_end: StreamBodyEnd<'a>,
    records: Vec<NewRecord<'a>>,
}

impl<'a> StreamBatchBodyResult<'a> {
    /// Finalize an uninstrumented batch directly into [`StreamDone`].
    fn into_stream_done(self) -> StreamDone<'a> {
        let Self {
            stream_path,
            start_index,
            items,
            errors,
            body_end,
            records,
        } = self;
        match body_end {
            StreamBodyEnd::More(mut record) => {
                if !items.is_empty() {
                    record.next_index = start_index.saturating_add(items.len());
                    StreamDone {
                        delivered: Some(StreamDeliveredItems {
                            items,
                            errors,
                            records,
                        }),
                        extensions: OrderedMap::new(),
                        end: BatchEnd::More(record),
                    }
                } else if errors.is_empty() {
                    drop(records);
                    record.next_index = start_index;
                    StreamDone {
                        delivered: None,
                        extensions: OrderedMap::new(),
                        end: BatchEnd::More(record),
                    }
                } else {
                    drop(records);
                    drop(record);
                    StreamDone {
                        delivered: None,
                        extensions: OrderedMap::new(),
                        end: BatchEnd::Failed(errors),
                    }
                }
            }
            StreamBodyEnd::Exhausted => {
                if !items.is_empty() {
                    StreamDone {
                        delivered: Some(StreamDeliveredItems {
                            items,
                            errors,
                            records,
                        }),
                        extensions: OrderedMap::new(),
                        end: BatchEnd::Exhausted,
                    }
                } else if errors.is_empty() {
                    drop(records);
                    StreamDone {
                        delivered: None,
                        extensions: OrderedMap::new(),
                        end: BatchEnd::Exhausted,
                    }
                } else {
                    drop(records);
                    StreamDone {
                        delivered: None,
                        extensions: OrderedMap::new(),
                        end: BatchEnd::Failed(errors),
                    }
                }
            }
            StreamBodyEnd::Failed { failed_at } => {
                if items.is_empty() {
                    drop(records);
                    StreamDone {
                        delivered: None,
                        extensions: OrderedMap::new(),
                        end: BatchEnd::Failed(errors),
                    }
                } else {
                    let (item_errors, terminal) =
                        split_terminal_errors(stream_path.len(), failed_at, errors);
                    StreamDone {
                        delivered: Some(StreamDeliveredItems {
                            items,
                            errors: item_errors,
                            records,
                        }),
                        extensions: OrderedMap::new(),
                        end: BatchEnd::Failed(terminal),
                    }
                }
            }
        }
    }
}

/// Result of extracting one batch from a [`StreamSource`], shared between
/// `start_stream_batch` (inline fast path) and `run_stream_batch_body`
/// (async/general path).
enum BatchPull {
    /// Items ready to complete (`next_stream` is `Some` iff the source was
    /// `StreamSource::Async` and more items may follow).
    Items {
        source_kind: StreamSourceKind,
        raw: Vec<Value>,
        item_locals: Option<Vec<Option<LocalContextTree>>>,
        next_stream: Option<ItemStream>,
    },
    /// `StreamSource::Async` returned `None`.
    Exhausted,
    /// `StreamSource::Async` returned `Some(Err(error))`.
    SourceError(FieldError),
}

/// Extract a synchronous [`StreamSource`] directly, or hand back the owned
/// [`ItemStream`] for polling/awaiting.
fn pull_sync_source(source: StreamSource) -> Result<BatchPull, ItemStream> {
    match source {
        StreamSource::Empty => Ok(BatchPull::Items {
            source_kind: StreamSourceKind::Empty,
            raw: Vec::new(),
            item_locals: None,
            next_stream: None,
        }),
        StreamSource::Sync(values) => Ok(BatchPull::Items {
            source_kind: StreamSourceKind::Sync,
            raw: values,
            item_locals: None,
            next_stream: None,
        }),
        StreamSource::SyncScoped { values, locals } => Ok(BatchPull::Items {
            source_kind: StreamSourceKind::SyncScoped,
            raw: values,
            item_locals: Some(locals),
            next_stream: None,
        }),
        StreamSource::Async(stream) => Err(stream),
    }
}

/// Turn a resolved [`ItemStream`] poll into a [`BatchPull`], canonicalizing
/// any per-item [`LocalContextTree`].
fn pull_async_ready(
    next: Option<Result<ResolvedValue, FieldError>>,
    stream: ItemStream,
) -> BatchPull {
    match next {
        None => BatchPull::Exhausted,
        Some(Err(error)) => BatchPull::SourceError(error),
        Some(Ok(ResolvedValue {
            value,
            local_updates,
        })) => BatchPull::Items {
            source_kind: StreamSourceKind::Async,
            raw: vec![value],
            item_locals: canonicalize_single_item_local(local_updates),
            next_stream: Some(stream),
        },
    }
}

/// Apply [`stream_batch_transition`] to a completed batch, split errors around
/// `failed_at`, advance `next_index`, and either reuse the live `Box<StreamRecord>`
/// (`BatchEnd::More`) or drop the record/source on terminal endings.
fn finish_stream_batch<'a>(
    mut record: Box<StreamRecord<'a>>,
    source_kind: StreamSourceKind,
    next_stream: Option<ItemStream>,
    items: Vec<Value>,
    failed_at: Option<usize>,
    all_errors: Vec<GraphQLError>,
    records: Vec<NewRecord<'a>>,
) -> StreamDone<'a> {
    let event = match source_kind {
        StreamSourceKind::Async => StreamBatchEvent::AsyncItem {
            item_failed: failed_at.is_some(),
        },
        StreamSourceKind::Empty | StreamSourceKind::Sync | StreamSourceKind::SyncScoped => {
            StreamBatchEvent::SyncItems {
                item_failed: failed_at.is_some(),
            }
        }
    };
    let outcome = stream_batch_transition(source_kind, event)
        .unwrap_or_else(|| panic!("invalid stream batch transition {source_kind:?} on {event:?}"));

    let (errors, terminal) = if let Some(failed) = failed_at {
        // Errors of the failed item end the stream; errors of earlier items
        // go with them; later items were dropped.
        let filtered = filter_errors_up_to_failed(record.path.len(), failed, all_errors);
        split_terminal_errors(record.path.len(), Some(failed), filtered)
    } else {
        (all_errors, Vec::new())
    };

    let (delivered, end) = match outcome {
        StreamBatchOutcome::ContinueAsync => {
            let stream = next_stream.expect("ContinueAsync requires live async ItemStream");
            record.next_index = record.next_index.saturating_add(items.len());
            record.source = StreamSource::Async(stream);
            if !items.is_empty() {
                (
                    Some(StreamDeliveredItems {
                        items,
                        errors,
                        records,
                    }),
                    BatchEnd::More(record),
                )
            } else if errors.is_empty() {
                drop(records);
                (None, BatchEnd::More(record))
            } else {
                drop(records);
                drop(record);
                (None, BatchEnd::Failed(errors))
            }
        }
        StreamBatchOutcome::FinishExhausted => {
            if !items.is_empty() {
                (
                    Some(StreamDeliveredItems {
                        items,
                        errors,
                        records,
                    }),
                    BatchEnd::Exhausted,
                )
            } else if errors.is_empty() {
                drop(records);
                (None, BatchEnd::Exhausted)
            } else {
                drop(records);
                (None, BatchEnd::Failed(errors))
            }
        }
        StreamBatchOutcome::FinishFailed => {
            if items.is_empty() {
                drop(records);
                let mut combined = errors;
                combined.extend(terminal);
                (None, BatchEnd::Failed(combined))
            } else {
                (
                    Some(StreamDeliveredItems {
                        items,
                        errors,
                        records,
                    }),
                    BatchEnd::Failed(terminal),
                )
            }
        }
        StreamBatchOutcome::HandoffToAsync => {
            unreachable!("HandoffToAsync is handled before item completion")
        }
    };

    StreamDone {
        delivered,
        extensions: OrderedMap::new(),
        end,
    }
}

/// Poll the next batch of a stream inline when uninstrumented, its item plan
/// is statically synchronous, and its source is already ready (zero `BoxFuture`
/// allocation). Returns `StepResult::Ready(done)` on immediate completion, or
/// `StepResult::Pending(fut)` when the source is pending or items may suspend.
#[allow(clippy::too_many_lines)]
pub(crate) fn start_stream_batch<'a>(
    op: &'a OpCtx<'a>,
    mut record: Box<StreamRecord<'a>>,
    cx: &mut Context<'_>,
) -> StepResult<'a, UnitOutcome<StreamDone<'a>>> {
    if op.abort_if_cancelled() {
        return StepResult::Ready(UnitOutcome::TimedOut);
    }
    if !op.inline_stream_batch(&record) {
        return StepResult::Pending(if op.execute_instrumentations.is_empty() {
            if record.item_plan.is_some() && !op.has_field_hooks {
                Box::pin(run_stream_batch_compiled_uninstrumented(op, record))
            } else {
                Box::pin(run_stream_batch_uninstrumented(op, record))
            }
        } else {
            Box::pin(run_stream_batch_instrumented(op, record))
        });
    }

    let source = record.take_source();
    let pulled = match pull_sync_source(source) {
        Ok(batch) => batch,
        Err(mut stream) => match stream.as_mut().poll_next(cx) {
            Poll::Pending => {
                let outcome = stream_batch_transition(
                    StreamSourceKind::Async,
                    StreamBatchEvent::AsyncPending,
                )
                .expect("Async + AsyncPending is valid");
                debug_assert_eq!(outcome, StreamBatchOutcome::HandoffToAsync);
                // Keep the registered waker and hand execution off to the
                // boxed future.
                record.source = StreamSource::Async(stream);
                return StepResult::Pending(Box::pin(run_stream_batch_compiled_uninstrumented(
                    op, record,
                )));
            }
            Poll::Ready(next) => pull_async_ready(next, stream),
        },
    };
    if op.abort_if_cancelled() {
        return StepResult::Ready(UnitOutcome::TimedOut);
    }

    let plan = record
        .item_plan
        .as_ref()
        .expect("checked always-sync plan above");
    op.hit(FastPath::InlineStreamBatch);
    let is_leaf = plan.is_leaf();
    if is_leaf {
        op.hit(FastPath::LeafItems);
    }

    let (source_kind, raw, item_locals, next_stream) = match pulled {
        BatchPull::Exhausted => {
            let outcome =
                stream_batch_transition(StreamSourceKind::Async, StreamBatchEvent::AsyncExhausted)
                    .expect("Async + AsyncExhausted is valid");
            debug_assert_eq!(outcome, StreamBatchOutcome::FinishExhausted);
            return StepResult::Ready(UnitOutcome::Committed(StreamDone {
                delivered: None,
                extensions: OrderedMap::new(),
                end: BatchEnd::Exhausted,
            }));
        }
        BatchPull::SourceError(err) => {
            let outcome = stream_batch_transition(
                StreamSourceKind::Async,
                StreamBatchEvent::AsyncSourceError,
            )
            .expect("Async + AsyncSourceError is valid");
            debug_assert_eq!(outcome, StreamBatchOutcome::FinishFailed);
            let loc = op
                .source
                .map(|src| SourceLocation::from_span(src, record.nodes[0].span));
            let err = err.into_graphql_error(loc, std::mem::take(&mut record.path));
            return StepResult::Ready(UnitOutcome::Committed(StreamDone {
                delivered: None,
                extensions: OrderedMap::new(),
                end: BatchEnd::Failed(vec![err]),
            }));
        }
        BatchPull::Items {
            source_kind,
            raw,
            item_locals,
            next_stream,
        } => (source_kind, raw, item_locals, next_stream),
    };

    if raw.is_empty() {
        return StepResult::Ready(UnitOutcome::Committed(finish_stream_batch(
            record,
            source_kind,
            next_stream,
            Vec::new(),
            None,
            Vec::new(),
            Vec::new(),
        )));
    }

    let start = record.next_index;
    let mut all_errors = Vec::new();
    let StreamItemsCompleted { items, failed_at } = if is_leaf {
        plan.complete_leaf_items(
            op.source,
            record.parent_type_name,
            record.field_name,
            record.nodes[0].span,
            &record.path,
            start,
            raw,
            &mut all_errors,
        )
    } else {
        // Non-leaf sync plan: needs `ExecCtx` (for `complete_stream_items_step`),
        // but not `Unit.records` since `!item_spine`.
        let ctx = ExecCtx {
            schema: op.schema,
            source: op.source,
            operation: op.operation,
            fragments: op.fragments,
            variables: op.variables,
            data: op.data,
            root_field_local: None,
            extensions: op.extensions,
            request_resolvers: op.resolvers,
            instrumentations: &[],
            request_states: op.request_states,
            field_mask: 0,
            field_cb_mask: 0,
            has_field_hooks: false,
            has_field_callbacks: false,
            has_field_wrappers: false,
            execution_id: ExecutionId::NONE,
            errors: ErrorSink::new(op.source),
            response_headers: crate::ResponseHeaderSink::new(),
            cancellation: op.data.get::<Cancellation>(),
        };
        let done = match complete_stream_items_step(
            &ctx,
            plan,
            record.item_type,
            record.parent_type_name,
            record.field_name,
            &record.nodes,
            &record.path,
            &record.local_context,
            item_locals,
            start,
            raw,
        ) {
            StepResult::Ready(done) => done,
            StepResult::Pending(_) => unreachable!("always-sync item plan suspended"),
        };
        all_errors = ctx.errors.into_errors();
        done
    };
    if op.abort_if_cancelled() {
        return StepResult::Ready(UnitOutcome::TimedOut);
    }

    StepResult::Ready(UnitOutcome::Committed(finish_stream_batch(
        record,
        source_kind,
        next_stream,
        items,
        failed_at,
        all_errors,
        Vec::new(),
    )))
}

/// Lean async stream batch runner for uninstrumented streams with a compiled
/// item plan (no `Unit`/`Mutex` records, no `EXECUTE` hook state, and awaits a
/// single item future directly without an extra `finalize_stream_items` box).
#[allow(clippy::too_many_lines)]
async fn run_stream_batch_compiled_uninstrumented<'a>(
    op: &'a OpCtx<'a>,
    mut record: Box<StreamRecord<'a>>,
) -> UnitOutcome<StreamDone<'a>> {
    if op.abort_if_cancelled() {
        return UnitOutcome::TimedOut;
    }
    let source = record.take_source();
    let pulled = match pull_sync_source(source) {
        Ok(batch) => batch,
        Err(mut stream) => {
            let next = next_item(&mut stream).await;
            pull_async_ready(next, stream)
        }
    };
    if op.abort_if_cancelled() {
        return UnitOutcome::TimedOut;
    }

    let (source_kind, raw, item_locals, next_stream) = match pulled {
        BatchPull::Exhausted => {
            let outcome =
                stream_batch_transition(StreamSourceKind::Async, StreamBatchEvent::AsyncExhausted)
                    .expect("Async + AsyncExhausted is valid");
            debug_assert_eq!(outcome, StreamBatchOutcome::FinishExhausted);
            return UnitOutcome::Committed(StreamDone {
                delivered: None,
                extensions: OrderedMap::new(),
                end: BatchEnd::Exhausted,
            });
        }
        BatchPull::SourceError(err) => {
            let outcome = stream_batch_transition(
                StreamSourceKind::Async,
                StreamBatchEvent::AsyncSourceError,
            )
            .expect("Async + AsyncSourceError is valid");
            debug_assert_eq!(outcome, StreamBatchOutcome::FinishFailed);
            let loc = op
                .source
                .map(|src| SourceLocation::from_span(src, record.nodes[0].span));
            let err = err.into_graphql_error(loc, std::mem::take(&mut record.path));
            return UnitOutcome::Committed(StreamDone {
                delivered: None,
                extensions: OrderedMap::new(),
                end: BatchEnd::Failed(vec![err]),
            });
        }
        BatchPull::Items {
            source_kind,
            raw,
            item_locals,
            next_stream,
        } => (source_kind, raw, item_locals, next_stream),
    };

    if raw.is_empty() {
        return UnitOutcome::Committed(finish_stream_batch(
            record,
            source_kind,
            next_stream,
            Vec::new(),
            None,
            Vec::new(),
            Vec::new(),
        ));
    }

    let start = record.next_index;
    let ctx = ExecCtx {
        schema: op.schema,
        source: op.source,
        operation: op.operation,
        fragments: op.fragments,
        variables: op.variables,
        data: op.data,
        root_field_local: None,
        extensions: op.extensions,
        request_resolvers: op.resolvers,
        instrumentations: &[],
        request_states: op.request_states,
        field_mask: 0,
        field_cb_mask: 0,
        has_field_hooks: false,
        has_field_callbacks: false,
        has_field_wrappers: false,
        execution_id: ExecutionId::NONE,
        errors: ErrorSink::new(op.source),
        response_headers: crate::ResponseHeaderSink::new(),
        cancellation: op.data.get::<Cancellation>(),
    };
    let plan = record
        .item_plan
        .as_ref()
        .expect("compiled uninstrumented runner requires item_plan");
    op.hit(FastPath::CompiledItems);
    let StreamItemsCompleted { items, failed_at } = crate::executor::complete_stream_items_async(
        &ctx,
        plan,
        record.item_type,
        record.parent_type_name,
        record.field_name,
        &record.nodes,
        &record.path,
        &record.local_context,
        item_locals,
        start,
        raw,
    )
    .await;
    if op.abort_if_cancelled() {
        return UnitOutcome::TimedOut;
    }
    let all_errors = ctx.errors.into_errors();
    UnitOutcome::Committed(finish_stream_batch(
        record,
        source_kind,
        next_stream,
        items,
        failed_at,
        all_errors,
        Vec::new(),
    ))
}

/// Execute the next batch of a stream without `EXECUTE` hooks.
async fn run_stream_batch_uninstrumented<'a>(
    op: &'a OpCtx<'a>,
    record: Box<StreamRecord<'a>>,
) -> UnitOutcome<StreamDone<'a>> {
    if op.abort_if_cancelled() {
        return UnitOutcome::TimedOut;
    }
    let unit = Unit::new(op);
    let body = run_stream_batch_body(unit, record).await;
    if op.abort_if_cancelled() {
        return UnitOutcome::TimedOut;
    }
    UnitOutcome::Committed(body.into_stream_done())
}

/// Execute the next batch of a stream with `EXECUTE` instrumentation hooks.
#[cold]
#[allow(clippy::too_many_lines)]
async fn run_stream_batch_instrumented<'a>(
    op: &'a OpCtx<'a>,
    record: Box<StreamRecord<'a>>,
) -> UnitOutcome<StreamDone<'a>> {
    let unit = Unit::new_followup(op);
    let exec_ctx = ExecuteContext {
        info: unit.info(),
        variables: op.variables,
    };
    let handoff = Mutex::new(StreamBatchHandoff::pending(record));
    let handoff_ref = &handoff;
    let outcome = run_execute_chain(
        op.execute_instrumentations,
        op.request_states,
        op.execute_mask,
        exec_ctx,
        move || async move {
            let rec = handoff_ref
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take_record();
            let body = run_stream_batch_body(unit, rec).await;
            let data =
                if body.items.is_empty() && matches!(body.body_end, StreamBodyEnd::Failed { .. }) {
                    None
                } else {
                    Some(Value::List(body.items))
                };
            handoff_ref
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .store_completion(
                    body.stream_path,
                    body.start_index,
                    body.body_end,
                    body.records,
                );
            ExecutionResponse::new(data, body.errors)
        },
    )
    .await;
    let response = match outcome {
        ExecuteOutcome::Committed(resp) => resp,
        ExecuteOutcome::TimedOut => return UnitOutcome::TimedOut,
    };
    let done = handoff
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .collect(response);
    UnitOutcome::Committed(done)
}

#[allow(clippy::too_many_lines)]
async fn run_stream_batch_body<'a>(
    unit: Unit<'a>,
    mut record: Box<StreamRecord<'a>>,
) -> StreamBatchBodyResult<'a> {
    if unit.ctx.is_cancelled() {
        let start_index = record.next_index;
        return StreamBatchBodyResult {
            stream_path: record.path,
            start_index,
            items: Vec::new(),
            errors: Vec::new(),
            body_end: StreamBodyEnd::Exhausted,
            records: Vec::new(),
        };
    }
    let op = unit.op;
    let source = record.take_source();
    let pulled = match pull_sync_source(source) {
        Ok(batch) => batch,
        Err(mut stream) => {
            let next = next_item(&mut stream).await;
            pull_async_ready(next, stream)
        }
    };

    let (source_kind, raw, mut item_locals, next_stream) = match pulled {
        BatchPull::Exhausted => {
            let outcome =
                stream_batch_transition(StreamSourceKind::Async, StreamBatchEvent::AsyncExhausted)
                    .expect("Async + AsyncExhausted is valid");
            debug_assert_eq!(outcome, StreamBatchOutcome::FinishExhausted);
            let start_index = record.next_index;
            return StreamBatchBodyResult {
                stream_path: record.path,
                start_index,
                items: Vec::new(),
                errors: Vec::new(),
                body_end: StreamBodyEnd::Exhausted,
                records: Vec::new(),
            };
        }
        BatchPull::SourceError(err) => {
            let outcome = stream_batch_transition(
                StreamSourceKind::Async,
                StreamBatchEvent::AsyncSourceError,
            )
            .expect("Async + AsyncSourceError is valid");
            debug_assert_eq!(outcome, StreamBatchOutcome::FinishFailed);
            let start_index = record.next_index;
            let stream_path = record.path.clone();
            let err = unit.located(err, record.nodes[0], record.path);
            return StreamBatchBodyResult {
                stream_path,
                start_index,
                items: Vec::new(),
                errors: vec![err],
                body_end: StreamBodyEnd::Failed { failed_at: None },
                records: Vec::new(),
            };
        }
        BatchPull::Items {
            source_kind,
            raw,
            item_locals,
            next_stream,
        } => (source_kind, raw, item_locals, next_stream),
    };
    if unit.ctx.is_cancelled() {
        let start_index = record.next_index;
        return StreamBatchBodyResult {
            stream_path: record.path,
            start_index,
            items: Vec::new(),
            errors: Vec::new(),
            body_end: StreamBodyEnd::Exhausted,
            records: Vec::new(),
        };
    }

    let start = record.next_index;
    let StreamItemsCompleted { items, failed_at } = if let Some(plan) = record.item_plan.as_ref() {
        op.hit(FastPath::CompiledItems);
        crate::executor::complete_stream_items_async(
            &unit.ctx,
            plan,
            record.item_type,
            record.parent_type_name,
            record.field_name,
            &record.nodes,
            &record.path,
            &record.local_context,
            item_locals,
            start,
            raw,
        )
        .await
    } else if raw.is_empty() {
        StreamItemsCompleted {
            items: raw,
            failed_at: None,
        }
    } else if !record.item_spine {
        let paths: Vec<Vec<PathSegment>> = (0..raw.len())
            .map(|i| with_index(&record.path, start + i))
            .collect();
        let results = complete_delegated_items(
            &unit.ctx,
            record.item_type,
            record.parent_type_name,
            record.field_name,
            &record.nodes,
            &paths,
            &record.local_context,
            item_locals,
            raw,
        )
        .await;
        let mut items = Vec::with_capacity(results.len());
        let mut failed_at = None;
        for (i, result) in results.into_iter().enumerate() {
            if let Ok(v) = result {
                items.push(v);
            } else {
                failed_at = Some(start + i);
                break;
            }
        }
        StreamItemsCompleted { items, failed_at }
    } else {
        let group: FieldGroup<'a> = record
            .nodes
            .iter()
            .map(|node| crate::incremental::plan::FieldDetail { node, tag: None })
            .collect();
        let futs: Vec<BoxFuture<'_, Result<Value, NullBubble>>> = raw
            .into_iter()
            .enumerate()
            .map(|(i, item)| {
                let item_tree = item_locals
                    .as_mut()
                    .and_then(|arr| arr.get_mut(i))
                    .and_then(Option::take)
                    .map(Box::new);
                complete_item(
                    &unit,
                    record.item_type,
                    record.parent_type_name,
                    record.field_name,
                    &group,
                    &record.nodes,
                    record.item_spine,
                    with_index(&record.path, start + i),
                    &record.local_context,
                    ResolvedValue::with_local_updates(item, item_tree),
                    DeferSet::default(),
                    DeferMap::default(),
                )
            })
            .collect();
        let results = JoinAll::new(futs).await;
        let mut items = Vec::with_capacity(results.len());
        let mut failed_at = None;
        for (i, result) in results.into_iter().enumerate() {
            if let Ok(v) = result {
                items.push(v);
            } else {
                failed_at = Some(start + i);
                break;
            }
        }
        StreamItemsCompleted { items, failed_at }
    };

    let items_value = Value::List(items);
    let (all_errors, records) = unit.finish(&record.path, Some(&items_value), Some(start));
    let Value::List(items) = items_value else {
        unreachable!("built as a list")
    };

    let event = match source_kind {
        StreamSourceKind::Async => StreamBatchEvent::AsyncItem {
            item_failed: failed_at.is_some(),
        },
        StreamSourceKind::Empty | StreamSourceKind::Sync | StreamSourceKind::SyncScoped => {
            StreamBatchEvent::SyncItems {
                item_failed: failed_at.is_some(),
            }
        }
    };
    let outcome = stream_batch_transition(source_kind, event)
        .unwrap_or_else(|| panic!("invalid stream batch transition {source_kind:?} on {event:?}"));

    let errors = if let Some(failed) = failed_at {
        filter_errors_up_to_failed(record.path.len(), failed, all_errors)
    } else {
        all_errors
    };

    let (stream_path, body_end) = match outcome {
        StreamBatchOutcome::ContinueAsync => {
            let stream = next_stream.expect("ContinueAsync requires live async ItemStream");
            // Keep `record.next_index == start` until post-hook collection knows
            // the final delivered item count.
            record.source = StreamSource::Async(stream);
            let stream_path = record.path.clone();
            (stream_path, StreamBodyEnd::More(record))
        }
        StreamBatchOutcome::FinishExhausted => (record.path, StreamBodyEnd::Exhausted),
        StreamBatchOutcome::FinishFailed => (record.path, StreamBodyEnd::Failed { failed_at }),
        StreamBatchOutcome::HandoffToAsync => {
            unreachable!("HandoffToAsync is handled before item completion")
        }
    };

    StreamBatchBodyResult {
        stream_path,
        start_index: start,
        items,
        errors,
        body_end,
        records,
    }
}

// ---------------------------------------------------------------------------
// The spine
// ---------------------------------------------------------------------------

impl<'a> Unit<'a> {
    fn collect_env(&self) -> CollectEnv<'a, 'a> {
        CollectEnv {
            schema: self.op.schema,
            source: self.op.source,
            fragments: self.op.fragments,
            variables: self.op.variables,
            operation: self.op.operation,
            general: self.op.general,
        }
    }

    /// `true` if the general executor can run this response key whole: no
    /// node's subtree has an active directive, no node streams, and every
    /// node is deferred the same way (so its subfields would all land in the
    /// current unit). Introspection fields are always delegated
    /// (`@defer`/`@stream` inside them are ignored).
    fn delegable(&self, group: &FieldGroup<'a>) -> bool {
        let first = &group[0];
        if first.node.name.as_str().starts_with("__") {
            return true;
        }
        let analysis = self.op.analysis;
        group.iter().all(|d| {
            !analysis.subtree_active(d.node)
                && active_stream(d.node, self.op.variables).is_none()
                && same_tag(d.tag.as_ref(), first.tag.as_ref())
        })
    }

    /// `true` if the items of this list field need the incremental executor.
    fn items_need_spine(&self, group: &FieldGroup<'a>) -> bool {
        let first = &group[0];
        group.iter().any(|d| {
            self.op.analysis.subtree_active(d.node) || !same_tag(d.tag.as_ref(), first.tag.as_ref())
        })
    }
}

fn same_tag(a: Option<&Usage>, b: Option<&Usage>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        _ => false,
    }
}

/// Collect `inputs` for `object_type` at the operation root (borrowing
/// `root_value` with lifetime `'a`), record deferred fragments and grouped
/// field sets, and execute the current unit's fields synchronously when
/// possible.
#[allow(clippy::too_many_arguments)]
fn execute_root_selection_step<'x, 'a: 'x>(
    u: &'x Unit<'a>,
    object_type: &'a ObjectType,
    root_value: &'a Value,
    inputs: &[(&'a ast::SelectionSet, Option<Usage>)],
    path: &'x [PathSegment],
    local: &'x LocalContext,
    defer_set: &DeferSet,
    mut defer_map: DeferMap,
    serial: bool,
) -> StepResult<'x, Result<OrderedMap<String, Value>, NullBubble>> {
    if u.ctx.is_cancelled() {
        return StepResult::Ready(Err(NullBubble));
    }
    let env = u.collect_env();
    let collected = collect_tagged(&env, object_type, inputs);
    let plan = build_plan(collected.fields, defer_set, u.op.general);
    for usage in collected.new_usages {
        let key = u.op.next_key.fetch_add(1, Ordering::Relaxed);
        let parent = usage.parent.as_ref().and_then(|p| defer_map.get(p));
        u.record(NewRecord::Fragment(FragmentRecord {
            key,
            path: path.to_vec(),
            label: usage.label.clone(),
            parent,
        }));
        defer_map.insert(usage, key);
    }
    for (set, fields) in plan.deferred {
        let fragments = if let [only] = set.as_slice() {
            defer_map.get(only).map_or_else(Vec::new, |k| vec![k])
        } else {
            let mut frags: Vec<usize> = set
                .iter()
                .filter_map(|usage| defer_map.get(usage))
                .collect();
            frags.sort_unstable();
            frags
        };
        debug_assert!(
            !fragments.is_empty(),
            "a deferred grouped field set has fragments"
        );
        let has_spine = u.op.general || fields.iter().any(|(_, fg)| !u.delegable(fg));
        let (group_defer_set, group_defer_map) = if has_spine {
            (set, defer_map.clone())
        } else {
            (DeferSet::default(), DeferMap::default())
        };
        u.record(NewRecord::Group(GroupRecord {
            fragments,
            path: path.to_vec(),
            parent_type: object_type,
            parent_value: if u.op.general {
                ParentValue::Shared(Arc::new(root_value.clone()))
            } else {
                u.op.hit(FastPath::BorrowedParent);
                ParentValue::Borrowed(root_value)
            },
            local_context: local.clone(),
            fields,
            defer_set: group_defer_set,
            defer_map: group_defer_map,
        }));
    }
    execute_fields_step(
        u,
        object_type,
        root_value,
        plan.current,
        path,
        local,
        defer_set,
        &defer_map,
        serial,
    )
}

/// Collect `inputs` for a nested `object_type` owning `value`, sharing `value`
/// via `Arc` only when deferred grouped field sets are created, and executing
/// the current unit's fields without an extra nested `BoxFuture`.
#[allow(clippy::too_many_arguments)]
async fn execute_owned_selection<'x, 'a: 'x>(
    u: &'x Unit<'a>,
    object_type: &'a ObjectType,
    value: Value,
    inputs: &[(&'a ast::SelectionSet, Option<Usage>)],
    path: &'x [PathSegment],
    local: &'x LocalContext,
    defer_set: &'x DeferSet,
    mut defer_map: DeferMap,
) -> Result<OrderedMap<String, Value>, NullBubble> {
    if u.ctx.is_cancelled() {
        return Err(NullBubble);
    }
    let env = u.collect_env();
    let collected = collect_tagged(&env, object_type, inputs);
    let plan = build_plan(collected.fields, defer_set, u.op.general);
    for usage in collected.new_usages {
        let key = u.op.next_key.fetch_add(1, Ordering::Relaxed);
        let parent = usage.parent.as_ref().and_then(|p| defer_map.get(p));
        u.record(NewRecord::Fragment(FragmentRecord {
            key,
            path: path.to_vec(),
            label: usage.label.clone(),
            parent,
        }));
        defer_map.insert(usage, key);
    }
    if plan.deferred.is_empty() {
        return match execute_fields_step(
            u,
            object_type,
            &value,
            plan.current,
            path,
            local,
            defer_set,
            &defer_map,
            false,
        ) {
            StepResult::Ready(r) => r,
            StepResult::Pending(fut) => fut.await,
        };
    }
    let shared = Arc::new(value);
    for (set, fields) in plan.deferred {
        let fragments = if let [only] = set.as_slice() {
            defer_map.get(only).map_or_else(Vec::new, |k| vec![k])
        } else {
            let mut frags: Vec<usize> = set
                .iter()
                .filter_map(|usage| defer_map.get(usage))
                .collect();
            frags.sort_unstable();
            frags
        };
        debug_assert!(
            !fragments.is_empty(),
            "a deferred grouped field set has fragments"
        );
        let has_spine = u.op.general || fields.iter().any(|(_, fg)| !u.delegable(fg));
        let (group_defer_set, group_defer_map) = if has_spine {
            (set, defer_map.clone())
        } else {
            (DeferSet::default(), DeferMap::default())
        };
        u.record(NewRecord::Group(GroupRecord {
            fragments,
            path: path.to_vec(),
            parent_type: object_type,
            parent_value: ParentValue::Shared(Arc::clone(&shared)),
            local_context: local.clone(),
            fields,
            defer_set: group_defer_set,
            defer_map: group_defer_map,
        }));
    }
    if plan.current.is_empty() {
        return Ok(OrderedMap::new());
    }
    match execute_fields_step(
        u,
        object_type,
        &shared,
        plan.current,
        path,
        local,
        defer_set,
        &defer_map,
        false,
    ) {
        StepResult::Ready(r) => r,
        StepResult::Pending(fut) => fut.await,
    }
}

/// Execute grouped fields of one object (concurrently, or serially for a
/// mutation's root fields), completing synchronously without boxing when
/// every field resolves synchronously.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn execute_fields_step<'x, 'a: 'x>(
    u: &'x Unit<'a>,
    object_type: &'a ObjectType,
    parent_value: &'x Value,
    fields: GroupedFields<'a>,
    path: &'x [PathSegment],
    local: &'x LocalContext,
    defer_set: &DeferSet,
    defer_map: &DeferMap,
    serial: bool,
) -> StepResult<'x, Result<OrderedMap<String, Value>, NullBubble>> {
    if fields.is_empty() {
        return StepResult::Ready(Ok(OrderedMap::new()));
    }
    let mut entries: Vec<(String, Value)> = Vec::with_capacity(fields.len());
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'x, FieldOutcome>> = Vec::new();
    let mut bubbled = false;

    let mut iter = fields.into_iter();
    while let Some((key, group)) = iter.next() {
        if u.ctx.is_cancelled() {
            return StepResult::Ready(Err(NullBubble));
        }
        let step = if u.delegable(&group) {
            if let [only] = group.as_slice() {
                delegate_field_step(
                    &u.ctx,
                    object_type,
                    parent_value,
                    key,
                    std::slice::from_ref(&only.node),
                    path,
                    local,
                )
            } else {
                let nodes: Vec<&'a ast::Field> = group.iter().map(|d| d.node).collect();
                delegate_field_step(&u.ctx, object_type, parent_value, key, &nodes, path, local)
            }
        } else {
            let field_path = with_field(path, key);
            let ds = defer_set.clone();
            let dm = defer_map.clone();
            StepResult::Pending(Box::pin(async move {
                let nodes: Vec<&'a ast::Field> = group.iter().map(|d| d.node).collect();
                spine_field(
                    u,
                    object_type,
                    parent_value,
                    key,
                    &group,
                    &nodes,
                    field_path,
                    local,
                    ds,
                    dm,
                )
                .await
            }))
        };

        match step {
            StepResult::Ready(FieldOutcome::Value(v)) => entries.push((key.to_owned(), v)),
            StepResult::Ready(FieldOutcome::Omit) => {}
            StepResult::Ready(FieldOutcome::NullBubble) => {
                if serial {
                    return StepResult::Ready(Err(NullBubble));
                }
                bubbled = true;
            }
            StepResult::Pending(fut) => {
                if serial {
                    let rest: GroupedFields<'a> = iter.collect();
                    let ds = defer_set.clone();
                    let dm = defer_map.clone();
                    return StepResult::Pending(Box::pin(async move {
                        match fut.await {
                            FieldOutcome::Value(v) => entries.push((key.to_owned(), v)),
                            FieldOutcome::Omit => {}
                            FieldOutcome::NullBubble => return Err(NullBubble),
                        }
                        for (rkey, rgroup) in rest {
                            if u.ctx.is_cancelled() {
                                return Err(NullBubble);
                            }
                            let outcome = if u.delegable(&rgroup) {
                                let step = if let [only] = rgroup.as_slice() {
                                    delegate_field_step(
                                        &u.ctx,
                                        object_type,
                                        parent_value,
                                        rkey,
                                        std::slice::from_ref(&only.node),
                                        path,
                                        local,
                                    )
                                } else {
                                    let nodes: Vec<&'a ast::Field> =
                                        rgroup.iter().map(|d| d.node).collect();
                                    delegate_field_step(
                                        &u.ctx,
                                        object_type,
                                        parent_value,
                                        rkey,
                                        &nodes,
                                        path,
                                        local,
                                    )
                                };
                                match step {
                                    StepResult::Ready(o) => o,
                                    StepResult::Pending(f) => f.await,
                                }
                            } else {
                                let nodes: Vec<&'a ast::Field> =
                                    rgroup.iter().map(|d| d.node).collect();
                                spine_field(
                                    u,
                                    object_type,
                                    parent_value,
                                    rkey,
                                    &rgroup,
                                    &nodes,
                                    with_field(path, rkey),
                                    local,
                                    ds.clone(),
                                    dm.clone(),
                                )
                                .await
                            };
                            match outcome {
                                FieldOutcome::Value(v) => entries.push((rkey.to_owned(), v)),
                                FieldOutcome::Omit => {}
                                FieldOutcome::NullBubble => return Err(NullBubble),
                            }
                        }
                        Ok(OrderedMap::from_unique_entries(entries))
                    }));
                }
                pending_slots.push(entries.len());
                entries.push((key.to_owned(), Value::Null));
                pending_futs.push(fut);
            }
        }
    }

    if pending_futs.is_empty() {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(OrderedMap::from_unique_entries(entries))
        });
    }

    if u.ctx.is_cancelled() {
        return StepResult::Ready(Err(NullBubble));
    }

    StepResult::Pending(Box::pin(async move {
        let outcomes = JoinAll::new(pending_futs).await;
        let mut omitted: Vec<usize> = Vec::new();
        for (slot, outcome) in pending_slots.into_iter().zip(outcomes) {
            match outcome {
                FieldOutcome::Value(v) => entries[slot].1 = v,
                FieldOutcome::Omit => omitted.push(slot),
                FieldOutcome::NullBubble => bubbled = true,
            }
        }
        if bubbled {
            return Err(NullBubble);
        }
        for slot in omitted.into_iter().rev() {
            entries.remove(slot);
        }
        Ok(OrderedMap::from_unique_entries(entries))
    }))
}

/// A field's resolved value before completion.
enum Resolved {
    Value(ResolvedValue),
    Stream(ItemStream),
}

/// An active `@stream` on a list field.
struct StreamUsage {
    label: Option<String>,
    initial_count: usize,
}

/// graphql-js `getStreamUsage`: the field's active `@stream`, if any.
fn stream_usage(
    u: &Unit<'_>,
    node: &ast::Field,
    field_def: &FieldDef,
    path: &[PathSegment],
) -> Result<Option<StreamUsage>, Box<GraphQLError>> {
    let op = u.op;
    let Some(directive) = node.directives.iter().find(|d| d.name.as_str() == "stream") else {
        return Ok(None);
    };
    if op.operation.operation_type == ast::OperationType::Subscription
        || !matches!(field_def.ty.nullable_type(), TypeRef::List(_))
    {
        return Ok(None);
    }
    let Some(def) = op.schema.directive("stream") else {
        return Ok(None);
    };
    let args = coerce_argument_values(
        op.schema,
        &def.arguments,
        &directive.arguments,
        op.variables,
        op.source,
    )
    .map_err(|mut err| {
        err.path = path.to_vec();
        err
    })?;
    if args.get("if").and_then(Value::as_bool) == Some(false) {
        return Ok(None);
    }
    let count = args
        .get("initialCount")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let Ok(initial_count) = usize::try_from(count) else {
        let mut err =
            GraphQLError::new("initialCount must be a positive integer").with_path(path.to_vec());
        if let Some(loc) = u.ctx.location(node.span) {
            err = err.with_location(loc);
        }
        return Err(Box::new(err));
    };
    Ok(Some(StreamUsage {
        label: directive_label(directive, op.variables),
        initial_count,
    }))
}

/// Execute a spine field: resolve it here and complete it with the spine.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn spine_field<'x, 'a: 'x>(
    u: &'x Unit<'a>,
    parent_type: &'a ObjectType,
    parent_value: &'x Value,
    key: &'a str,
    group: &FieldGroup<'a>,
    nodes: &[&'a ast::Field],
    path: Vec<PathSegment>,
    local: &'x LocalContext,
    defer_set: DeferSet,
    defer_map: DeferMap,
) -> FieldOutcome {
    let ctx = &u.ctx;
    if ctx.is_cancelled() {
        return FieldOutcome::NullBubble;
    }
    let node = nodes[0];
    let field_name = node.name.as_str();
    let Some(field_def) = ctx.schema.get_object_field_def(parent_type, field_name) else {
        return FieldOutcome::Omit;
    };

    let arguments = if field_def.arguments.is_empty() {
        OrderedMap::new()
    } else {
        match coerce_argument_values(
            ctx.schema,
            &field_def.arguments,
            &node.arguments,
            ctx.variables,
            ctx.source,
        ) {
            Ok(args) => args,
            Err(mut err) => {
                err.path = path;
                if err.locations.is_empty()
                    && let Some(loc) = ctx.location(node.span)
                {
                    err.locations.push(loc);
                }
                ctx.push_error(*err);
                return null_or_bubble(field_def);
            }
        }
    };

    let stream = match stream_usage(u, node, field_def, &path) {
        Ok(stream) => stream,
        Err(err) => {
            ctx.push_error(*err);
            return null_or_bubble(field_def);
        }
    };

    let resolved_resolvers = ctx
        .get_type_resolvers(&parent_type.name)
        .resolve_for_stream(field_name, stream.is_some());
    let custom_resolver = resolved_resolvers.field;
    let list_stream = resolved_resolvers.list_stream;
    let has_custom_resolver = custom_resolver.is_some();
    let use_wrappers = ctx.has_field_wrappers
        && list_stream.is_none()
        && crate::executor::any_wrapper_wraps_field(
            ctx.instrumentations,
            ctx.request_states,
            ctx.field_mask,
            parent_type,
            field_def,
            has_custom_resolver,
            crate::instrumentation::field_depth_of_path(&path),
            parent_value,
        );

    let inst_states = if !ctx.has_field_callbacks || use_wrappers {
        InstStates::None
    } else {
        let mut inst_ctx = FieldInstrumentationContext {
            execution_id: ctx.execution_id,
            parent_type,
            field_def,
            response_name: key,
            path: &path,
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
    };

    let resolved = {
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: parent_value,
            parent_type,
            field_def,
            field_node: node,
            field_nodes: nodes,
            arguments: &arguments,
            variables: ctx.variables,
            extensions: ctx.extensions,
            path: &path,
            data: ctx.data,
            local_context: local,
            operation: ctx.operation,
            fragments: ctx.fragments,
            errors: &ctx.errors,
            response_headers: &ctx.response_headers,
        };
        if let Some(list_stream) = list_stream {
            match list_stream.resolve_stream(rctx) {
                ListStreamFuture::Ready(r) => r.map(Resolved::Stream),
                ListStreamFuture::Pending(fut) => fut.await.map(Resolved::Stream),
            }
        } else if use_wrappers {
            let wrap_ctx = FieldWrapContext {
                execution_id: ctx.execution_id,
                response_name: key,
                has_custom_resolver,
                resolve: rctx,
                extensions: ctx.extensions,
                request_resolvers: ctx.request_resolvers,
                request_state: None,
            };
            let mut base = crate::executor::WrappedFieldBase {
                field_name,
                is_introspection: false,
                resolver: custom_resolver,
                root_field_local: None,
            };
            let location = ctx.location(node.span);
            let res = match run_field_layer_root(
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
                            key,
                            has_custom_resolver,
                            &path,
                            ctx.data,
                            local,
                            ctx.extensions,
                            &res,
                        );
                    }
                    res
                }
            };
            res.map(Resolved::Value)
        } else if let Some(resolver) = custom_resolver {
            match resolver.resolve(rctx) {
                ResolveFuture::Ready(r) => r.map(Resolved::Value),
                ResolveFuture::Pending(fut) => fut.await.map(Resolved::Value),
            }
        } else {
            Ok(Resolved::Value(ResolvedValue::new(match parent_value {
                Value::Object(map) => map.get(field_name).cloned().unwrap_or(Value::Null),
                Value::Typed(obj) => obj
                    .field(field_name)
                    .map_or(Value::Null, crate::value::ObjectField::into_value),
                _ => Value::Null,
            })))
        }
    };

    let resolved = match resolved {
        Ok(resolved) => {
            if !matches!(inst_states, InstStates::None) {
                let value = match &resolved {
                    Resolved::Value(v) => &v.value,
                    Resolved::Stream(_) => &Value::Null,
                };
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name: key,
                    path: &path,
                    has_custom_resolver,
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
                    Ok(value),
                );
            }
            resolved
        }
        Err(field_err) => {
            let err = u.located(field_err, node, path);
            if !matches!(inst_states, InstStates::None) {
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name: key,
                    path: &err.path,
                    has_custom_resolver,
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
                    Err(&err),
                );
            }
            ctx.push_error(err);
            return null_or_bubble(field_def);
        }
    };

    if ctx.is_cancelled() {
        return FieldOutcome::NullBubble;
    }

    match complete(
        u,
        &field_def.ty,
        &parent_type.name,
        &field_def.name,
        group,
        nodes,
        path,
        local,
        resolved,
        stream,
        defer_set,
        defer_map,
    )
    .await
    {
        Ok(v) => FieldOutcome::Value(v),
        Err(NullBubble) => FieldOutcome::NullBubble,
    }
}

/// `CompleteValue` on the spine.
#[allow(clippy::too_many_arguments)]
fn complete<'x, 'a: 'x>(
    u: &'x Unit<'a>,
    ty: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    group: &'x FieldGroup<'a>,
    nodes: &'x [&'a ast::Field],
    path: Vec<PathSegment>,
    local: &'x LocalContext,
    resolved: Resolved,
    stream: Option<StreamUsage>,
    defer_set: DeferSet,
    defer_map: DeferMap,
) -> BoxFuture<'x, Result<Value, NullBubble>> {
    Box::pin(async move {
        if u.ctx.is_cancelled() {
            return Err(NullBubble);
        }
        let is_null = matches!(resolved, Resolved::Value(ref rv) if rv.value.is_null());
        if let TypeRef::NonNull(inner) = ty {
            if is_null {
                push_non_null_error(&u.ctx, parent_type_name, field_name, nodes[0].span, path);
                return Err(NullBubble);
            }
            return complete_non_null(
                u,
                inner,
                parent_type_name,
                field_name,
                group,
                nodes,
                path,
                local,
                resolved,
                stream,
                defer_set,
                defer_map,
            )
            .await;
        }
        if is_null {
            return Ok(Value::Null);
        }
        Ok(complete_non_null(
            u,
            ty,
            parent_type_name,
            field_name,
            group,
            nodes,
            path,
            local,
            resolved,
            stream,
            defer_set,
            defer_map,
        )
        .await
        .unwrap_or(Value::Null))
    })
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn complete_non_null<'x, 'a: 'x>(
    u: &'x Unit<'a>,
    ty: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    group: &'x FieldGroup<'a>,
    nodes: &'x [&'a ast::Field],
    path: Vec<PathSegment>,
    local: &'x LocalContext,
    resolved: Resolved,
    stream: Option<StreamUsage>,
    defer_set: DeferSet,
    defer_map: DeferMap,
) -> BoxFuture<'x, Result<Value, NullBubble>> {
    Box::pin(async move {
        let ctx = &u.ctx;
        match ty {
            TypeRef::NonNull(inner) => {
                complete_non_null(
                    u,
                    inner,
                    parent_type_name,
                    field_name,
                    group,
                    nodes,
                    path,
                    local,
                    resolved,
                    stream,
                    defer_set,
                    defer_map,
                )
                .await
            }
            TypeRef::List(inner) => {
                complete_list(
                    u,
                    inner,
                    parent_type_name,
                    field_name,
                    group,
                    nodes,
                    path,
                    local,
                    resolved,
                    stream,
                    defer_set,
                    defer_map,
                )
                .await
            }
            TypeRef::Named(type_name) => {
                let Resolved::Value(ResolvedValue {
                    value,
                    local_updates: local_tree,
                }) = resolved
                else {
                    return Ok(Value::Null);
                };
                match ctx.schema.type_def(type_name) {
                    Some(TypeDef::Object(obj)) => {
                        let owned_local = local_tree.map(|t| t.split_for_value(local).0);
                        let child_local = owned_local.as_ref().unwrap_or(local);
                        complete_object(
                            u,
                            obj,
                            value,
                            group,
                            path,
                            child_local,
                            defer_set,
                            defer_map,
                        )
                        .await
                    }
                    Some(TypeDef::Interface(_) | TypeDef::Union(_)) => {
                        let obj = {
                            let Some(concrete_name) = ctx.resolve_abstract_type(type_name, &value)
                            else {
                                let mut err = GraphQLError::new(format!(
                                    "Abstract type \"{type_name}\" must resolve to an Object type at runtime for field \"{parent_type_name}.{field_name}\"."
                                ))
                                .with_path(path);
                                if let Some(loc) = ctx.location(nodes[0].span) {
                                    err = err.with_location(loc);
                                }
                                ctx.push_error(err);
                                return Err(NullBubble);
                            };
                            if !ctx.schema.is_possible_type(type_name, &concrete_name) {
                                let mut err = GraphQLError::new(format!(
                                    "Runtime Object type \"{concrete_name}\" is not a possible type for \"{type_name}\"."
                                ))
                                .with_path(path);
                                if let Some(loc) = ctx.location(nodes[0].span) {
                                    err = err.with_location(loc);
                                }
                                ctx.push_error(err);
                                return Err(NullBubble);
                            }
                            let Some(obj) = ctx
                                .schema
                                .type_def(&concrete_name)
                                .and_then(TypeDef::as_object)
                            else {
                                return Ok(Value::Null);
                            };
                            obj
                        };
                        let owned_local = local_tree.map(|t| t.split_for_value(local).0);
                        let child_local = owned_local.as_ref().unwrap_or(local);
                        complete_object(
                            u,
                            obj,
                            value,
                            group,
                            path,
                            child_local,
                            defer_set,
                            defer_map,
                        )
                        .await
                    }
                    Some(TypeDef::Scalar(_) | TypeDef::Enum(_)) => {
                        delegate_complete_value(
                            ctx,
                            ty,
                            parent_type_name,
                            field_name,
                            nodes,
                            &path,
                            local,
                            local_tree,
                            value,
                        )
                        .await
                    }
                    Some(TypeDef::InputObject(_)) | None => Ok(Value::Null),
                }
            }
        }
    })
}

/// Complete an object value: collect its subfields (with their deferral)
/// and execute those of the current unit.
#[allow(clippy::too_many_arguments)]
fn complete_object<'x, 'a: 'x>(
    u: &'x Unit<'a>,
    object_type: &'a ObjectType,
    value: Value,
    group: &'x FieldGroup<'a>,
    path: Vec<PathSegment>,
    local: &'x LocalContext,
    defer_set: DeferSet,
    defer_map: DeferMap,
) -> BoxFuture<'x, Result<Value, NullBubble>> {
    let inputs: Vec<(&'a ast::SelectionSet, Option<Usage>)> = group
        .iter()
        .filter_map(|d| d.node.selection_set.as_ref().map(|ss| (ss, d.tag.clone())))
        .collect();
    Box::pin(async move {
        execute_owned_selection(
            u,
            object_type,
            value,
            &inputs,
            &path,
            local,
            &defer_set,
            defer_map,
        )
        .await
        .map(Value::Object)
    })
}

/// Complete one list item, on the spine or delegated.
#[allow(clippy::too_many_arguments)]
fn complete_item<'x, 'a: 'x>(
    u: &'x Unit<'a>,
    item_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    group: &'x FieldGroup<'a>,
    nodes: &'x [&'a ast::Field],
    spine: bool,
    path: Vec<PathSegment>,
    local: &'x LocalContext,
    item: ResolvedValue,
    defer_set: DeferSet,
    defer_map: DeferMap,
) -> BoxFuture<'x, Result<Value, NullBubble>> {
    if spine {
        complete(
            u,
            item_type,
            parent_type_name,
            field_name,
            group,
            nodes,
            path,
            local,
            Resolved::Value(item),
            None,
            defer_set,
            defer_map,
        )
    } else {
        Box::pin(async move {
            delegate_complete_value(
                &u.ctx,
                item_type,
                parent_type_name,
                field_name,
                nodes,
                &path,
                local,
                item.local_updates,
                item.value,
            )
            .await
        })
    }
}

/// Complete list items whose subtrees are off the spine the way `execute`
/// completes a list: each item as far as it goes without waiting, in order,
/// then the suspended ones together (so errors are raised in the same order
/// as `execute`'s).
#[allow(clippy::too_many_arguments)]
async fn complete_delegated_items<'x, 'a: 'x>(
    ctx: &'x ExecCtx<'a>,
    item_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    nodes: &'x [&'a ast::Field],
    paths: &'x [Vec<PathSegment>],
    local: &'x LocalContext,
    mut item_locals: Option<Vec<Option<LocalContextTree>>>,
    items: Vec<Value>,
) -> Vec<Result<Value, NullBubble>> {
    let mut results: Vec<Result<Value, NullBubble>> = Vec::with_capacity(items.len());
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'x, Result<Value, NullBubble>>> = Vec::new();
    for (i, item) in items.into_iter().enumerate() {
        if ctx.is_cancelled() {
            return vec![Err(NullBubble)];
        }
        let item_tree = item_locals
            .as_mut()
            .and_then(|arr| arr.get_mut(i))
            .and_then(Option::take)
            .map(Box::new);
        match delegate_complete_value_step(
            ctx,
            item_type,
            parent_type_name,
            field_name,
            nodes,
            &paths[i],
            local,
            item_tree,
            item,
        ) {
            StepResult::Ready(result) => results.push(result),
            StepResult::Pending(fut) => {
                pending_slots.push(i);
                pending_futs.push(fut);
                results.push(Ok(Value::Null));
            }
        }
    }
    if !pending_futs.is_empty() {
        if ctx.is_cancelled() {
            return vec![Err(NullBubble)];
        }
        for (slot, result) in pending_slots
            .into_iter()
            .zip(JoinAll::new(pending_futs).await)
        {
            results[slot] = result;
        }
    }
    results
}

/// Complete a list on the spine, splitting off a stream at `initialCount`.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn complete_list<'x, 'a: 'x>(
    u: &'x Unit<'a>,
    item_type: &'a TypeRef,
    parent_type_name: &'a str,
    field_name: &'a str,
    group: &'x FieldGroup<'a>,
    nodes: &'x [&'a ast::Field],
    path: Vec<PathSegment>,
    local: &'x LocalContext,
    resolved: Resolved,
    stream: Option<StreamUsage>,
    defer_set: DeferSet,
    defer_map: DeferMap,
) -> BoxFuture<'x, Result<Value, NullBubble>> {
    Box::pin(async move {
        let item_spine = u.items_need_spine(group);
        let SplitListResult {
            owned_list_local,
            initial,
            mut initial_locals,
            rest,
        } = match resolved {
            Resolved::Value(ResolvedValue {
                value: Value::List(items),
                local_updates,
            }) => split_sync_list(local, items, local_updates, stream.as_ref()),
            Resolved::Value(_) => {
                let mut err = GraphQLError::new(format!(
                    "Expected Iterable, but did not find one for field \"{parent_type_name}.{field_name}\"."
                ))
                .with_path(path);
                if let Some(loc) = u.ctx.location(nodes[0].span) {
                    err = err.with_location(loc);
                }
                u.ctx.push_error(err);
                return Err(NullBubble);
            }
            Resolved::Stream(mut source) => {
                let initial_count = stream.as_ref().map_or(usize::MAX, |s| s.initial_count);
                let mut builder = ResolvedListBuilder::new();
                let mut exhausted = false;
                while builder.len() < initial_count {
                    if u.ctx.is_cancelled() {
                        return Err(NullBubble);
                    }
                    match next_item(&mut source).await {
                        Some(Ok(item)) => builder.push(item),
                        Some(Err(err)) => {
                            let err = u.located(err, nodes[0], path);
                            u.ctx.push_error(err);
                            return Err(NullBubble);
                        }
                        None => {
                            exhausted = true;
                            break;
                        }
                    }
                }
                if u.ctx.is_cancelled() {
                    return Err(NullBubble);
                }
                let (initial, initial_locals) = builder.into_parts();
                SplitListResult {
                    owned_list_local: None,
                    initial,
                    initial_locals,
                    rest: (!exhausted).then_some(StreamSource::Async(source)),
                }
            }
        };
        if u.ctx.is_cancelled() {
            return Err(NullBubble);
        }
        let list_local = owned_list_local.as_ref().unwrap_or(local);

        let will_stream = stream.is_some() && rest.is_some();
        let item_plan = (!u.op.general && !item_spine && (!initial.is_empty() || will_stream))
            .then(|| CompiledItemPlan::new(&u.ctx, item_type, nodes));
        let out = if let Some(plan) = item_plan.as_ref() {
            u.op.hit(FastPath::CompiledItems);
            let done = match complete_stream_items_step(
                &u.ctx,
                plan,
                item_type,
                parent_type_name,
                field_name,
                nodes,
                &path,
                list_local,
                initial_locals,
                0,
                initial,
            ) {
                StepResult::Ready(done) => done,
                StepResult::Pending(fut) => fut.await,
            };
            if done.failed_at.is_some() {
                return Err(NullBubble);
            }
            done.items
        } else if initial.is_empty() {
            Vec::new()
        } else if !item_spine {
            let paths: Vec<Vec<PathSegment>> =
                (0..initial.len()).map(|i| with_index(&path, i)).collect();
            let results = complete_delegated_items(
                &u.ctx,
                item_type,
                parent_type_name,
                field_name,
                nodes,
                &paths,
                list_local,
                initial_locals,
                initial,
            )
            .await;
            let mut out = Vec::with_capacity(results.len());
            for result in results {
                out.push(result?);
            }
            out
        } else {
            let futs: Vec<BoxFuture<'_, Result<Value, NullBubble>>> = initial
                .into_iter()
                .enumerate()
                .map(|(i, item)| {
                    let item_tree = initial_locals
                        .as_mut()
                        .and_then(|arr| arr.get_mut(i))
                        .and_then(Option::take)
                        .map(Box::new);
                    complete_item(
                        u,
                        item_type,
                        parent_type_name,
                        field_name,
                        group,
                        nodes,
                        item_spine,
                        with_index(&path, i),
                        list_local,
                        ResolvedValue::with_local_updates(item, item_tree),
                        defer_set.clone(),
                        defer_map.clone(),
                    )
                })
                .collect();
            let results = JoinAll::new(futs).await;
            let mut out = Vec::with_capacity(results.len());
            for result in results {
                out.push(result?);
            }
            out
        };
        if u.ctx.is_cancelled() {
            return Err(NullBubble);
        }
        if let (Some(stream), Some(source)) = (stream, rest) {
            u.record(NewRecord::Stream(StreamRecord {
                path,
                label: stream.label,
                source,
                local_context: list_local.clone(),
                next_index: out.len(),
                item_type,
                parent_type_name,
                field_name,
                nodes: nodes.to_vec(),
                item_spine,
                item_plan,
            }));
        }
        Ok(Value::List(out))
    })
}

/// Canonical output of splitting a resolved list into its initial prefix and
/// optional streamed tail.
struct SplitListResult {
    owned_list_local: Option<LocalContext>,
    initial: Vec<Value>,
    initial_locals: Option<Vec<Option<LocalContextTree>>>,
    rest: Option<StreamSource>,
}

/// Split a resolved synchronous `Value::List` + optional [`LocalContextTree`]
/// against `stream`, driven by [`stream_split_plan`] so both `initial_locals`
/// and the returned [`StreamSource`] are canonical.
fn split_sync_list(
    local: &LocalContext,
    mut items: Vec<Value>,
    local_context: Option<Box<LocalContextTree>>,
    stream: Option<&StreamUsage>,
) -> SplitListResult {
    let (owned_list_local, per_item) = match local_context {
        Some(tree) => match *tree {
            LocalContextTree::Scoped { update, items } => (
                update.canonicalize().map(|u| local.apply(u)),
                items.map(Vec::from),
            ),
            LocalContextTree::List(items) => (None, Some(Vec::from(items))),
        },
        None => (None, None),
    };

    let (split_mode, initial, rest_vals, initial_count) = match stream {
        Some(s) if items.len() > s.initial_count => {
            let ic = s.initial_count;
            let (init, rest) = if ic == 0 {
                (Vec::new(), items)
            } else {
                let rest = items.split_off(ic);
                (items, rest)
            };
            (StreamSplitMode::StreamNonEmptyTail, init, rest, ic)
        }
        Some(s) if items.len() == s.initial_count => (
            StreamSplitMode::StreamEmptyTail,
            items,
            Vec::new(),
            s.initial_count,
        ),
        _ => {
            let len = items.len();
            (StreamSplitMode::NoStream, items, Vec::new(), len)
        }
    };

    let (prefix_locals, tail_locals) = match per_item {
        None => (None, None),
        Some(mut per_item) => match split_mode {
            StreamSplitMode::NoStream | StreamSplitMode::StreamEmptyTail => {
                (canonicalize_item_locals(per_item, initial.len()), None)
            }
            StreamSplitMode::StreamNonEmptyTail => {
                let (prefix_raw, tail_raw) = if initial_count == 0 {
                    (Vec::new(), per_item)
                } else if initial_count < per_item.len() {
                    let tail = per_item.split_off(initial_count);
                    (per_item, tail)
                } else {
                    (per_item, Vec::new())
                };
                (
                    canonicalize_item_locals(prefix_raw, initial.len()),
                    canonicalize_item_locals(tail_raw, rest_vals.len()),
                )
            }
        },
    };

    let prefix_presence = if prefix_locals.is_some() {
        LocalPresence::Some
    } else {
        LocalPresence::None
    };
    let tail_presence = if tail_locals.is_some() {
        LocalPresence::Some
    } else {
        LocalPresence::None
    };
    let plan = stream_split_plan(split_mode, prefix_presence, tail_presence);

    let initial_locals = match plan.initial_locals {
        InitialLocalsPlan::None => None,
        InitialLocalsPlan::Scoped => prefix_locals,
    };
    let rest = match plan.source {
        SyncSourcePlan::NoStream => None,
        SyncSourcePlan::Empty => Some(StreamSource::Empty),
        SyncSourcePlan::Sync => Some(StreamSource::Sync(rest_vals)),
        SyncSourcePlan::SyncScoped => Some(StreamSource::SyncScoped {
            values: rest_vals,
            locals: tail_locals.expect("SyncScoped only planned when tail_locals is Some"),
        }),
    };

    SplitListResult {
        owned_list_local,
        initial,
        initial_locals,
        rest,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_context::LocalContextUpdate;

    fn noop_tree() -> LocalContextTree {
        LocalContextTree::Scoped {
            update: LocalContextUpdate::ExtendMany(OrderedMap::new()),
            items: None,
        }
    }

    #[test]
    fn canonical_initial_locals_drops_oob_and_noop_entries() {
        let base = LocalContext::new();
        // Non-streaming (initial_count > len) with only out-of-bounds Some:
        let tree = LocalContextTree::List(Box::new([
            None,
            Some(LocalContextTree::scoped(LocalContextUpdate::extend(42u32))),
        ]));
        let stream = StreamUsage {
            label: None,
            initial_count: 2,
        };
        let split = split_sync_list(
            &base,
            vec![Value::Int(0)],
            Some(Box::new(tree)),
            Some(&stream),
        );
        assert!(split.rest.is_none());
        assert!(split.initial_locals.is_none());
        assert!(split.owned_list_local.is_none());

        // No-op trees in initial prefix also collapse to None:
        let noop_list = LocalContextTree::Scoped {
            update: LocalContextUpdate::ExtendMany(OrderedMap::new()),
            items: Some(Box::new([Some(noop_tree()), Some(noop_tree())])),
        };
        let split_noop = split_sync_list(
            &base,
            vec![Value::Int(0), Value::Int(1)],
            Some(Box::new(noop_list)),
            Some(&StreamUsage {
                label: None,
                initial_count: 1,
            }),
        );
        assert!(split_noop.owned_list_local.is_none());
        assert!(split_noop.initial_locals.is_none());
        assert!(matches!(split_noop.rest, Some(StreamSource::Sync(ref v)) if v.len() == 1));
    }

    #[test]
    fn canonical_sync_source_uses_empty_or_sync_when_tail_has_no_locals() {
        let base = LocalContext::new();
        // 1. Only initial item 0 has local context; streamed tail [1, 2] has none -> Sync.
        let tree = LocalContextTree::List(Box::new([
            Some(LocalContextTree::scoped(LocalContextUpdate::extend(1u32))),
            None,
            None,
        ]));
        let split = split_sync_list(
            &base,
            vec![Value::Int(0), Value::Int(1), Value::Int(2)],
            Some(Box::new(tree)),
            Some(&StreamUsage {
                label: None,
                initial_count: 1,
            }),
        );
        assert!(split.initial_locals.is_some());
        assert!(matches!(split.rest, Some(StreamSource::Sync(ref v)) if v.len() == 2));

        // 2. initial_count == len -> Empty (even with per_item present).
        let tree_eq = LocalContextTree::List(Box::new([
            Some(LocalContextTree::scoped(LocalContextUpdate::extend(1u32))),
            Some(LocalContextTree::scoped(LocalContextUpdate::extend(2u32))),
        ]));
        let split_eq = split_sync_list(
            &base,
            vec![Value::Int(0), Value::Int(1)],
            Some(Box::new(tree_eq)),
            Some(&StreamUsage {
                label: None,
                initial_count: 2,
            }),
        );
        assert!(split_eq.initial_locals.is_some());
        assert!(matches!(split_eq.rest, Some(StreamSource::Empty)));

        // 3. Shorter per_item than initial_count -> Sync (not SyncScoped).
        let tree_short = LocalContextTree::List(Box::new([Some(LocalContextTree::scoped(
            LocalContextUpdate::extend(1u32),
        ))]));
        let split_short = split_sync_list(
            &base,
            vec![Value::Int(0), Value::Int(1), Value::Int(2)],
            Some(Box::new(tree_short)),
            Some(&StreamUsage {
                label: None,
                initial_count: 2,
            }),
        );
        assert!(split_short.initial_locals.is_some());
        assert!(matches!(split_short.rest, Some(StreamSource::Sync(ref v)) if v.len() == 1));
    }

    #[test]
    fn canonical_batch_item_locals_drops_noop_async_item_tree() {
        let locals = canonicalize_single_item_local(Some(Box::new(noop_tree())));
        assert!(locals.is_none());

        let real = LocalContextTree::scoped(LocalContextUpdate::extend(7u32));
        let locals_real = canonicalize_single_item_local(Some(Box::new(real)));
        assert!(matches!(locals_real.as_deref(), Some([Some(_)])));
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn stream_batch_handoff_transition_agrees_with_spec_on_every_pair() {
        use StreamBatchHandoffAction as A;
        use StreamBatchHandoffEvent as E;
        use StreamBatchHandoffPhase as P;
        use StreamBodyEndKind as B;
        use StreamResponseDataKind as D;
        use StreamResponseErrorsKind as R;

        let phases = [
            P::Pending,
            P::Running,
            P::CompletedMore,
            P::CompletedExhausted,
            P::CompletedFailed,
            P::Collected,
        ];
        let events = [
            E::BodyStart,
            E::BodyFinish(B::More),
            E::BodyFinish(B::Exhausted),
            E::BodyFinish(B::Failed),
            E::Collect {
                data: D::ListNonEmpty,
                errors: R::Empty,
            },
            E::Collect {
                data: D::ListNonEmpty,
                errors: R::NonEmpty,
            },
            E::Collect {
                data: D::ListEmpty,
                errors: R::Empty,
            },
            E::Collect {
                data: D::ListEmpty,
                errors: R::NonEmpty,
            },
            E::Collect {
                data: D::NonList,
                errors: R::Empty,
            },
            E::Collect {
                data: D::NonList,
                errors: R::NonEmpty,
            },
            E::OuterDrop,
        ];

        assert_eq!(phases.len() * events.len(), 66);

        for phase in phases {
            for event in events {
                let expected = match (phase, event) {
                    (P::Pending, E::BodyStart) => Some((P::Running, A::TakeRecord)),
                    (
                        P::Pending,
                        E::Collect {
                            data: D::ListNonEmpty,
                            ..
                        },
                    ) => Some((P::Collected, A::CollectShortCircuitedDeliver)),
                    (
                        P::Pending,
                        E::Collect {
                            data: D::ListEmpty | D::NonList,
                            errors: R::Empty,
                        },
                    ) => Some((P::Collected, A::CollectShortCircuitedExhausted)),
                    (
                        P::Pending,
                        E::Collect {
                            data: D::ListEmpty | D::NonList,
                            errors: R::NonEmpty,
                        },
                    ) => Some((P::Collected, A::CollectShortCircuitedFailed)),
                    (P::Running, E::BodyFinish(B::More)) => {
                        Some((P::CompletedMore, A::StoreCompletion))
                    }
                    (P::Running, E::BodyFinish(B::Exhausted)) => {
                        Some((P::CompletedExhausted, A::StoreCompletion))
                    }
                    (P::Running, E::BodyFinish(B::Failed)) => {
                        Some((P::CompletedFailed, A::StoreCompletion))
                    }
                    (
                        P::Running,
                        E::Collect {
                            data: D::ListNonEmpty,
                            ..
                        },
                    ) => Some((P::Collected, A::CollectCancelledDeliver)),
                    (
                        P::Running,
                        E::Collect {
                            data: D::ListEmpty | D::NonList,
                            errors: R::Empty,
                        },
                    ) => Some((P::Collected, A::CollectCancelledExhausted)),
                    (
                        P::Running,
                        E::Collect {
                            data: D::ListEmpty | D::NonList,
                            errors: R::NonEmpty,
                        },
                    ) => Some((P::Collected, A::CollectCancelledFailed)),
                    (
                        P::CompletedMore,
                        E::Collect {
                            data: D::ListNonEmpty,
                            ..
                        },
                    ) => Some((P::Collected, A::CollectMoreFilterAndAdvance)),
                    (
                        P::CompletedMore,
                        E::Collect {
                            data: D::ListEmpty,
                            errors: R::Empty,
                        },
                    ) => Some((P::Collected, A::CollectMoreEmptyContinue)),
                    (
                        P::CompletedExhausted,
                        E::Collect {
                            data: D::ListNonEmpty,
                            ..
                        },
                    )
                    | (
                        P::CompletedFailed,
                        E::Collect {
                            data: D::ListNonEmpty,
                            errors: R::Empty,
                        },
                    ) => Some((P::Collected, A::CollectExhaustedFilterRecords)),
                    (
                        P::CompletedFailed,
                        E::Collect {
                            data: D::ListNonEmpty,
                            errors: R::NonEmpty,
                        },
                    ) => Some((P::Collected, A::CollectFailedFilterAndSplit)),
                    (
                        P::CompletedMore,
                        E::Collect {
                            data: D::NonList,
                            errors: R::Empty,
                        },
                    )
                    | (
                        P::CompletedExhausted | P::CompletedFailed,
                        E::Collect {
                            data: D::ListEmpty | D::NonList,
                            errors: R::Empty,
                        },
                    ) => Some((P::Collected, A::CollectDropAndExhaust)),
                    (
                        P::CompletedMore | P::CompletedExhausted | P::CompletedFailed,
                        E::Collect {
                            data: D::ListEmpty | D::NonList,
                            errors: R::NonEmpty,
                        },
                    ) => Some((P::Collected, A::CollectDropAndFail)),
                    (
                        P::Pending
                        | P::Running
                        | P::CompletedMore
                        | P::CompletedExhausted
                        | P::CompletedFailed,
                        E::OuterDrop,
                    ) => Some((P::Collected, A::DropOwned)),
                    _ => None,
                };
                assert_eq!(
                    stream_batch_handoff_transition(phase, event),
                    expected,
                    "mismatch on ({phase:?}, {event:?})"
                );
            }
        }
    }
}
