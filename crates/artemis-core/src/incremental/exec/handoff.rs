//! Explicit state machines for incremental execute-hook and stream-batch handoffs.

use crate::error::{GraphQLError, PathSegment};
use crate::executor::ExecutionResponse;
use crate::incremental::list_stream::ItemStream;
use crate::local_context::LocalContextTree;
use crate::map::OrderedMap;
use crate::value::Value;

use super::stream_batch::{
    BatchEnd, NonEmptyItems, StreamDeliveredItems, StreamDone, split_terminal_errors,
};
use super::{NewRecord, StreamRecord, filter_reachable_records};

/// Where a stream's remaining items come from.
///
/// Canonical invariants enforced by [`split_sync_list`](super::split_sync_list)
/// and [`stream_split_plan`]:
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
    /// (`record.next_index` still at the batch's start) and discovered records.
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
    /// re-filter `records` against final `items` at `(record.path, record.next_index)`,
    /// advance `record.next_index` by `items.len()`, deliver
    /// `(items, response.errors, records)`, and end `More(record)`.
    CollectMoreFilterAndAdvance,
    /// Body completed `More(record)` and final data is `Some(Value::List([]))`
    /// with no errors: drop unreachable `records`, keep
    /// `record.next_index` unchanged, deliver no items, and end `More(record)`.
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
pub(super) enum StreamBodyEnd<'a> {
    /// Async stream has a live continuation; `record.next_index` stays at the
    /// batch's start index until final delivered items are known.
    More(Box<StreamRecord<'a>>),
    /// Source finished cleanly without terminal failure.
    Exhausted {
        stream_path: Vec<PathSegment>,
        start_index: usize,
    },
    /// Non-null item failure (`failed_at: Some(idx)`) or async source error
    /// (`failed_at: None`). Terminal errors travel in `ExecutionResponse::errors`.
    Failed {
        stream_path: Vec<PathSegment>,
        start_index: usize,
        failed_at: Option<usize>,
    },
}

impl StreamBodyEnd<'_> {
    #[inline]
    const fn kind(&self) -> StreamBodyEndKind {
        match self {
            Self::More(_) => StreamBodyEndKind::More,
            Self::Exhausted { .. } => StreamBodyEndKind::Exhausted,
            Self::Failed { .. } => StreamBodyEndKind::Failed,
        }
    }
}

/// Inner payload of [`StreamBatchHandoff`], separated so [`StreamBatchHandoff`]
/// can implement [`Drop`] while moving owned payloads out of `self.0`.
enum StreamBatchHandoffState<'a> {
    Pending(Box<StreamRecord<'a>>),
    Running(StreamSourceKind),
    /// `record.path` and `record.next_index` still locate the batch's items.
    CompletedMore {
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
pub(super) struct StreamBatchHandoff<'a>(StreamBatchHandoffState<'a>);

impl<'a> StreamBatchHandoff<'a> {
    pub(super) const fn pending(record: Box<StreamRecord<'a>>) -> Self {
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

    pub(super) fn take_record(&mut self) -> Box<StreamRecord<'a>> {
        let phase = self.phase();
        let (next_phase, action) =
            stream_batch_handoff_transition(phase, StreamBatchHandoffEvent::BodyStart)
                .unwrap_or_else(|| panic!("invalid stream batch handoff: {phase:?} on BodyStart"));
        debug_assert_eq!(next_phase, StreamBatchHandoffPhase::Running);
        debug_assert_eq!(action, StreamBatchHandoffAction::TakeRecord);
        let StreamBatchHandoffState::Pending(rec) =
            std::mem::replace(&mut self.0, StreamBatchHandoffState::Collected)
        else {
            unreachable!("verified Pending by stream_batch_handoff_transition");
        };
        self.0 = StreamBatchHandoffState::Running(rec.source.kind());
        rec
    }

    pub(super) fn store_completion(
        &mut self,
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
                StreamBatchHandoffState::CompletedMore { record, records }
            }
            StreamBodyEnd::Exhausted {
                stream_path,
                start_index,
            } => {
                debug_assert_eq!(next_phase, StreamBatchHandoffPhase::CompletedExhausted);
                StreamBatchHandoffState::CompletedExhausted {
                    stream_path,
                    start_index,
                    records,
                }
            }
            StreamBodyEnd::Failed {
                stream_path,
                start_index,
                failed_at,
            } => {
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

    #[deny(clippy::wildcard_enum_match_arm)]
    #[allow(clippy::too_many_lines)]
    pub(super) fn collect(mut self, response: ExecutionResponse) -> StreamDone<'a> {
        use StreamBatchHandoffAction as A;
        use StreamBatchHandoffState as S;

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

        let (delivered, end) = match std::mem::replace(&mut self.0, S::Collected) {
            S::Pending(rec) => {
                check_wrap_abort(rec.source.kind(), StreamBatchEvent::WrapShortCircuit);
                drop(rec);
                match action {
                    A::CollectShortCircuitedDeliver => (
                        Some(StreamDeliveredItems {
                            items: non_empty_items(data),
                            errors,
                            records: Vec::new(),
                        }),
                        BatchEnd::Exhausted,
                    ),
                    A::CollectShortCircuitedExhausted => (None, BatchEnd::Exhausted),
                    A::CollectShortCircuitedFailed => (None, BatchEnd::Failed(errors)),
                    A::TakeRecord
                    | A::StoreCompletion
                    | A::CollectCancelledDeliver
                    | A::CollectCancelledExhausted
                    | A::CollectCancelledFailed
                    | A::CollectMoreFilterAndAdvance
                    | A::CollectMoreEmptyContinue
                    | A::CollectExhaustedFilterRecords
                    | A::CollectFailedFilterAndSplit
                    | A::CollectDropAndExhaust
                    | A::CollectDropAndFail
                    | A::DropOwned => invalid_collect(phase, action),
                }
            }
            S::Running(source_kind) => {
                check_wrap_abort(source_kind, StreamBatchEvent::WrapCancelled);
                match action {
                    A::CollectCancelledDeliver => (
                        Some(StreamDeliveredItems {
                            items: non_empty_items(data),
                            errors,
                            records: Vec::new(),
                        }),
                        BatchEnd::Exhausted,
                    ),
                    A::CollectCancelledExhausted => (None, BatchEnd::Exhausted),
                    A::CollectCancelledFailed => (None, BatchEnd::Failed(errors)),
                    A::TakeRecord
                    | A::StoreCompletion
                    | A::CollectShortCircuitedDeliver
                    | A::CollectShortCircuitedExhausted
                    | A::CollectShortCircuitedFailed
                    | A::CollectMoreFilterAndAdvance
                    | A::CollectMoreEmptyContinue
                    | A::CollectExhaustedFilterRecords
                    | A::CollectFailedFilterAndSplit
                    | A::CollectDropAndExhaust
                    | A::CollectDropAndFail
                    | A::DropOwned => invalid_collect(phase, action),
                }
            }
            S::CompletedMore {
                mut record,
                mut records,
            } => match action {
                A::CollectMoreFilterAndAdvance => {
                    filter_reachable_records(
                        &mut records,
                        &record.path,
                        data.as_ref(),
                        Some(record.next_index),
                    );
                    let items = non_empty_items(data);
                    record.next_index = record.next_index.saturating_add(items.len());
                    (
                        Some(StreamDeliveredItems {
                            items,
                            errors,
                            records,
                        }),
                        BatchEnd::More(record),
                    )
                }
                A::CollectMoreEmptyContinue => (None, BatchEnd::More(record)),
                A::CollectDropAndExhaust => (None, BatchEnd::Exhausted),
                A::CollectDropAndFail => (None, BatchEnd::Failed(errors)),
                A::TakeRecord
                | A::StoreCompletion
                | A::CollectShortCircuitedDeliver
                | A::CollectShortCircuitedExhausted
                | A::CollectShortCircuitedFailed
                | A::CollectCancelledDeliver
                | A::CollectCancelledExhausted
                | A::CollectCancelledFailed
                | A::CollectExhaustedFilterRecords
                | A::CollectFailedFilterAndSplit
                | A::DropOwned => invalid_collect(phase, action),
            },
            S::CompletedExhausted {
                stream_path,
                start_index,
                mut records,
            } => match action {
                A::CollectExhaustedFilterRecords => {
                    filter_reachable_records(
                        &mut records,
                        &stream_path,
                        data.as_ref(),
                        Some(start_index),
                    );
                    (
                        Some(StreamDeliveredItems {
                            items: non_empty_items(data),
                            errors,
                            records,
                        }),
                        BatchEnd::Exhausted,
                    )
                }
                A::CollectDropAndExhaust => (None, BatchEnd::Exhausted),
                A::CollectDropAndFail => (None, BatchEnd::Failed(errors)),
                A::TakeRecord
                | A::StoreCompletion
                | A::CollectShortCircuitedDeliver
                | A::CollectShortCircuitedExhausted
                | A::CollectShortCircuitedFailed
                | A::CollectCancelledDeliver
                | A::CollectCancelledExhausted
                | A::CollectCancelledFailed
                | A::CollectMoreFilterAndAdvance
                | A::CollectMoreEmptyContinue
                | A::CollectFailedFilterAndSplit
                | A::DropOwned => invalid_collect(phase, action),
            },
            S::CompletedFailed {
                stream_path,
                start_index,
                failed_at,
                mut records,
            } => match action {
                A::CollectExhaustedFilterRecords => {
                    filter_reachable_records(
                        &mut records,
                        &stream_path,
                        data.as_ref(),
                        Some(start_index),
                    );
                    (
                        Some(StreamDeliveredItems {
                            items: non_empty_items(data),
                            errors,
                            records,
                        }),
                        BatchEnd::Exhausted,
                    )
                }
                A::CollectFailedFilterAndSplit => {
                    filter_reachable_records(
                        &mut records,
                        &stream_path,
                        data.as_ref(),
                        Some(start_index),
                    );
                    let (item_errors, terminal) =
                        split_terminal_errors(stream_path.len(), failed_at, errors);
                    let end = if terminal.is_empty() {
                        BatchEnd::Exhausted
                    } else {
                        BatchEnd::Failed(terminal)
                    };
                    (
                        Some(StreamDeliveredItems {
                            items: non_empty_items(data),
                            errors: item_errors,
                            records,
                        }),
                        end,
                    )
                }
                A::CollectDropAndExhaust => (None, BatchEnd::Exhausted),
                A::CollectDropAndFail => (None, BatchEnd::Failed(errors)),
                A::TakeRecord
                | A::StoreCompletion
                | A::CollectShortCircuitedDeliver
                | A::CollectShortCircuitedExhausted
                | A::CollectShortCircuitedFailed
                | A::CollectCancelledDeliver
                | A::CollectCancelledExhausted
                | A::CollectCancelledFailed
                | A::CollectMoreFilterAndAdvance
                | A::CollectMoreEmptyContinue
                | A::DropOwned => invalid_collect(phase, action),
            },
            S::Collected => invalid_collect(phase, action),
        };
        StreamDone {
            delivered,
            extensions,
            end,
        }
    }
}

/// Assert that aborting a `source` batch from `wrap_execute` ends the stream.
pub(super) fn check_wrap_abort(source: StreamSourceKind, event: StreamBatchEvent) {
    let outcome = stream_batch_transition(source, event)
        .unwrap_or_else(|| panic!("invalid stream batch transition {source:?} on {event:?}"));
    debug_assert_eq!(outcome, StreamBatchOutcome::FinishExhausted);
}

/// Items of a response classified [`StreamResponseDataKind::ListNonEmpty`].
pub(super) fn non_empty_items(data: Option<Value>) -> NonEmptyItems {
    let Some(Value::List(items)) = data else {
        unreachable!("ListNonEmpty requires Value::List");
    };
    NonEmptyItems::new(items).expect("ListNonEmpty requires a non-empty list")
}

#[cold]
fn invalid_collect(phase: StreamBatchHandoffPhase, action: StreamBatchHandoffAction) -> ! {
    unreachable!("stream_batch_handoff_transition never pairs {phase:?} with {action:?}")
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
pub(super) struct IncrementalExecuteHandoff<'a>(ExecuteHandoffState<'a>);

impl<'a> IncrementalExecuteHandoff<'a> {
    pub(super) const fn pending() -> Self {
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

    pub(super) fn mark_running(&mut self) {
        let phase = self.phase();
        let (next_phase, action) =
            execute_handoff_transition(phase, ExecuteHandoffEvent::BodyStart)
                .unwrap_or_else(|| panic!("invalid execute handoff: {phase:?} on BodyStart"));
        debug_assert_eq!(next_phase, ExecuteHandoffPhase::Running);
        debug_assert_eq!(action, ExecuteHandoffAction::MarkRunning);
        self.0 = ExecuteHandoffState::Running;
    }

    pub(super) fn store_records(&mut self, records: Vec<NewRecord<'a>>) {
        let phase = self.phase();
        let (next_phase, action) =
            execute_handoff_transition(phase, ExecuteHandoffEvent::BodyFinish)
                .unwrap_or_else(|| panic!("invalid execute handoff: {phase:?} on BodyFinish"));
        debug_assert_eq!(next_phase, ExecuteHandoffPhase::Completed);
        debug_assert_eq!(action, ExecuteHandoffAction::StoreRecords);
        self.0 = ExecuteHandoffState::Completed(records);
    }

    pub(super) fn collect_initial(
        mut self,
        response: &mut ExecutionResponse,
    ) -> Vec<NewRecord<'a>> {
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

    pub(super) fn collect_group(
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
