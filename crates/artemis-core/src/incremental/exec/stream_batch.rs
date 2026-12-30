//! Stream batch pulling, item completion, sync list splitting, and delivery state.

use std::sync::Mutex;
use std::task::{Context, Poll};

use crate::dispatch::JoinAll;
use crate::error::{ErrorSink, FieldError, GraphQLError, PathSegment, SourceLocation};
use crate::executor::{
    ExecCtx, ExecuteOutcome, ExecutionResponse, NullBubble, StepResult, StreamItemsCompleted,
    complete_stream_items_step,
};
use crate::incremental::__private::FastPath;
use crate::incremental::list_stream::ItemStream;
use crate::incremental::plan::{DeferMap, DeferSet, FieldGroup};
use crate::instrumentation::{ExecuteContext, ExecutionId, run_execute_chain};
use crate::local_context::{LocalContext, LocalContextTree, ResolvedValue};
use crate::map::OrderedMap;
use crate::resolver::BoxFuture;
use crate::timeout::Cancellation;
use crate::value::Value;

use super::handoff::{
    InitialLocalsPlan, LocalPresence, StreamBatchEvent, StreamBatchHandoff, StreamBatchOutcome,
    StreamBodyEnd, StreamSource, StreamSourceKind, StreamSplitMode, SyncSourcePlan,
    stream_batch_transition, stream_split_plan,
};
use super::spine::{
    DelegatedItemsMeta, SpineFieldCtx, StreamUsage, complete_delegated_items, complete_item,
};
use super::{NewRecord, OpCtx, StreamRecord, Unit, UnitOutcome, with_index};

pub(super) async fn next_item(
    stream: &mut ItemStream,
) -> Option<Result<ResolvedValue, FieldError>> {
    std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await
}

/// Canonicalize a per-item local-context slice for a list slice of length
/// `len`: truncates any out-of-bounds trailing entries beyond `len`,
/// canonicalizes every entry (dropping no-op trees), and collapses all-`None`
/// slices to `None`.
pub(super) fn canonicalize_item_locals(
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
pub(super) fn canonicalize_single_item_local(
    local_context: Option<Box<LocalContextTree>>,
) -> Option<Vec<Option<LocalContextTree>>> {
    local_context
        .and_then(|tree| (*tree).canonicalize())
        .map(|tree| vec![Some(tree)])
}

// ---------------------------------------------------------------------------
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

mod non_empty {
    use crate::value::Value;

    /// Stream items known to be non-empty (the field is private to this module,
    /// so [`NonEmptyItems::new`] is the only way to build one).
    pub(crate) struct NonEmptyItems(Vec<Value>);

    impl NonEmptyItems {
        /// `None` when `items` is empty.
        pub(crate) fn new(items: Vec<Value>) -> Option<Self> {
            (!items.is_empty()).then_some(Self(items))
        }

        #[allow(clippy::len_without_is_empty)]
        pub(crate) fn len(&self) -> usize {
            self.0.len()
        }

        pub(crate) fn into_vec(self) -> Vec<Value> {
            self.0
        }
    }
}
pub(super) use non_empty::NonEmptyItems;

/// Non-empty items delivered by one stream batch, paired with their item-level
/// errors and reachable nested incremental records.
///
/// Bundling these under `Option<StreamDeliveredItems>` on [`StreamDone`] makes
/// empty-items delivery with dangling item errors or orphaned nested records
/// unrepresentable.
pub(crate) struct StreamDeliveredItems<'a> {
    pub(crate) items: NonEmptyItems,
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
///
/// When no error is located at `idx` (a hook rebuilt the errors without their
/// paths, e.g. to mask them), errors not located at any list item are terminal
/// instead, so the failed stream is not reported as completed successfully.
pub(super) fn split_terminal_errors(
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
    if terminal.is_empty() {
        (item_errors, terminal) = item_errors
            .into_iter()
            .partition(|err| matches!(err.path.get(depth), Some(PathSegment::Index(_))));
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
pub(super) struct StreamBatchBodyResult<'a> {
    items: Vec<Value>,
    errors: Vec<GraphQLError>,
    body_end: StreamBodyEnd<'a>,
    records: Vec<NewRecord<'a>>,
}

impl<'a> StreamBatchBodyResult<'a> {
    /// Finalize an uninstrumented batch directly into [`StreamDone`].
    fn into_stream_done(self) -> StreamDone<'a> {
        let Self {
            items,
            errors,
            body_end,
            records,
        } = self;
        let (delivered, end) = if let Some(items) = NonEmptyItems::new(items) {
            let (errors, end) = match body_end {
                StreamBodyEnd::More(mut record) => {
                    record.next_index = record.next_index.saturating_add(items.len());
                    (errors, BatchEnd::More(record))
                }
                StreamBodyEnd::Exhausted { .. } => (errors, BatchEnd::Exhausted),
                StreamBodyEnd::Failed {
                    stream_path,
                    failed_at,
                    ..
                } => {
                    let (item_errors, terminal) =
                        split_terminal_errors(stream_path.len(), failed_at, errors);
                    (item_errors, BatchEnd::Failed(terminal))
                }
            };
            (
                Some(StreamDeliveredItems {
                    items,
                    errors,
                    records,
                }),
                end,
            )
        } else {
            let end = match body_end {
                StreamBodyEnd::More(record) if errors.is_empty() => BatchEnd::More(record),
                StreamBodyEnd::Exhausted { .. } if errors.is_empty() => BatchEnd::Exhausted,
                StreamBodyEnd::More(_)
                | StreamBodyEnd::Exhausted { .. }
                | StreamBodyEnd::Failed { .. } => BatchEnd::Failed(errors),
            };
            (None, end)
        };
        StreamDone {
            delivered,
            extensions: OrderedMap::new(),
            end,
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

    let (delivered, end) = if let Some(items) = NonEmptyItems::new(items) {
        let end = match outcome {
            StreamBatchOutcome::ContinueAsync => {
                let stream = next_stream.expect("ContinueAsync requires live async ItemStream");
                record.next_index = record.next_index.saturating_add(items.len());
                record.source = StreamSource::Async(stream);
                BatchEnd::More(record)
            }
            StreamBatchOutcome::FinishExhausted => BatchEnd::Exhausted,
            StreamBatchOutcome::FinishFailed => BatchEnd::Failed(terminal),
            StreamBatchOutcome::HandoffToAsync => {
                unreachable!("HandoffToAsync is handled before item completion")
            }
        };
        (
            Some(StreamDeliveredItems {
                items,
                errors,
                records,
            }),
            end,
        )
    } else {
        let mut errors = errors;
        errors.extend(terminal);
        let end = match outcome {
            StreamBatchOutcome::ContinueAsync if errors.is_empty() => {
                let stream = next_stream.expect("ContinueAsync requires live async ItemStream");
                record.source = StreamSource::Async(stream);
                BatchEnd::More(record)
            }
            StreamBatchOutcome::FinishExhausted if errors.is_empty() => BatchEnd::Exhausted,
            StreamBatchOutcome::ContinueAsync
            | StreamBatchOutcome::FinishExhausted
            | StreamBatchOutcome::FinishFailed => BatchEnd::Failed(errors),
            StreamBatchOutcome::HandoffToAsync => {
                unreachable!("HandoffToAsync is handled before item completion")
            }
        };
        (None, end)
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
            if record.item_plan.is_some() && !op.has_field_hooks() {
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
                .store_completion(body.body_end, body.records);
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
        return StreamBatchBodyResult {
            items: Vec::new(),
            errors: Vec::new(),
            body_end: StreamBodyEnd::Exhausted {
                start_index: record.next_index,
                stream_path: record.path,
            },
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
            return StreamBatchBodyResult {
                items: Vec::new(),
                errors: Vec::new(),
                body_end: StreamBodyEnd::Exhausted {
                    start_index: record.next_index,
                    stream_path: record.path,
                },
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
                items: Vec::new(),
                errors: vec![err],
                body_end: StreamBodyEnd::Failed {
                    stream_path,
                    start_index,
                    failed_at: None,
                },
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
        return StreamBatchBodyResult {
            items: Vec::new(),
            errors: Vec::new(),
            body_end: StreamBodyEnd::Exhausted {
                start_index: record.next_index,
                stream_path: record.path,
            },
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
            DelegatedItemsMeta {
                ctx: &unit.ctx,
                item_type: record.item_type,
                parent_type_name: record.parent_type_name,
                field_name: record.field_name,
                nodes: &record.nodes,
                local: &record.local_context,
            },
            &paths,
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
        let field = SpineFieldCtx {
            u: &unit,
            parent_type_name: record.parent_type_name,
            field_name: record.field_name,
            group: &group,
            nodes: &record.nodes,
            local: &record.local_context,
        };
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
                    field,
                    record.item_type,
                    record.item_spine,
                    with_index(&record.path, start + i),
                    ResolvedValue::with_local_updates(item, item_tree),
                    (DeferSet::default(), DeferMap::default()),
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

    let body_end = match outcome {
        StreamBatchOutcome::ContinueAsync => {
            let stream = next_stream.expect("ContinueAsync requires live async ItemStream");
            // Keep `record.next_index == start` until post-hook collection knows
            // the final delivered item count.
            record.source = StreamSource::Async(stream);
            StreamBodyEnd::More(record)
        }
        StreamBatchOutcome::FinishExhausted => StreamBodyEnd::Exhausted {
            stream_path: record.path,
            start_index: start,
        },
        StreamBatchOutcome::FinishFailed => StreamBodyEnd::Failed {
            stream_path: record.path,
            start_index: start,
            failed_at,
        },
        StreamBatchOutcome::HandoffToAsync => {
            unreachable!("HandoffToAsync is handled before item completion")
        }
    };

    StreamBatchBodyResult {
        items,
        errors,
        body_end,
        records,
    }
}

/// Canonical output of splitting a resolved list into its initial prefix and
/// optional streamed tail.
pub(super) struct SplitListResult {
    pub(super) owned_list_local: Option<LocalContext>,
    pub(super) initial: Vec<Value>,
    pub(super) initial_locals: Option<Vec<Option<LocalContextTree>>>,
    pub(super) rest: Option<StreamSource>,
}

/// Split a resolved synchronous `Value::List` + optional [`LocalContextTree`]
/// against `stream`, driven by [`stream_split_plan`] so both `initial_locals`
/// and the returned [`StreamSource`] are canonical.
pub(super) fn split_sync_list(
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
}
