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

mod groups;
mod handoff;
mod spine;
mod stream_batch;

pub(crate) use self::groups::{GroupDone, start_group_step};
pub(crate) use self::handoff::StreamSource;
pub(crate) use self::stream_batch::{
    BatchEnd, StreamDeliveredItems, StreamDone, start_stream_batch,
};

use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use artemis_parser as ast;

use crate::error::{ErrorSink, FieldError, GraphQLError, PathSegment};
use crate::executor::{
    CompiledItemPlan, ExecCtx, ExecuteOutcome, ExecutionResponse, FieldOutcome, NullBubble,
    StepResult,
};
use crate::incremental::__private::{FastPath, IncrementalPathProbe};
use crate::incremental::plan::{Analysis, DeferMap, DeferSet, GroupedFields};
use crate::instrumentation::{
    DocumentCacheStatus, ExecuteContext, ExecutionId, ExecutionInfo, Instrumentation,
    RequestStates, run_execute_chain,
};
use crate::local_context::LocalContext;
use crate::map::OrderedMap;
use crate::resolver::{RequestData, ResolverRegistry};
use crate::timeout::Cancellation;
use crate::types::{FieldDef, ObjectType, Schema, TypeRef};
use crate::value::Value;

use self::handoff::IncrementalExecuteHandoff;
use self::spine::{SpineObjectCtx, execute_root_selection_step};

/// Everything the incremental execution of one operation shares: borrowed by
/// every unit for the life of the response.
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
    pub(crate) has_field_callbacks: bool,
    pub(crate) has_field_wrappers: bool,
    pub(crate) operation_name: Option<&'a str>,
    pub(crate) document_cache: DocumentCacheStatus,
    pub(crate) analysis: &'a Analysis,
    /// Allocates deferred fragment keys (unique within the response).
    pub(crate) next_key: AtomicUsize,
    /// Every fast path off (test support: `__private::IncrementalPathProbe`).
    pub(crate) general: bool,
    pub(crate) probe: Option<&'a IncrementalPathProbe>,
}

impl OpCtx<'_> {
    #[inline]
    pub(crate) const fn has_field_hooks(&self) -> bool {
        self.has_field_callbacks || self.has_field_wrappers
    }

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
pub(super) struct Unit<'a> {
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
        let execution_id =
            if op.execute_instrumentations.is_empty() && op.field_instrumentations.is_empty() {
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
            document_cache_status: self.op.document_cache,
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
pub(super) fn has_pending_incremental(records: &[NewRecord<'_>]) -> bool {
    records
        .iter()
        .any(|r| matches!(r, NewRecord::Group(_) | NewRecord::Stream(_)))
}

/// Filter `records` in place, retaining only records whose path is reachable
/// from `root` (rooted at `root_path`, with optional list `item_offset`) and
/// resolves to a matching GraphQL container kind (`Value::Object` for deferred
/// fragments/groups, `Value::List` for streams). Unreachable records (and any
/// live `ItemStream`s they own) are dropped immediately.
pub(super) fn filter_reachable_records(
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

pub(super) fn with_field(path: &[PathSegment], name: &str) -> Vec<PathSegment> {
    let mut out = Vec::with_capacity(path.len() + 1);
    out.extend_from_slice(path);
    out.push(PathSegment::Field(name.to_owned()));
    out
}

pub(super) fn with_index(path: &[PathSegment], idx: usize) -> Vec<PathSegment> {
    let mut out = Vec::with_capacity(path.len() + 1);
    out.extend_from_slice(path);
    out.push(PathSegment::Index(idx));
    out
}

pub(super) const fn null_or_bubble(field_def: &FieldDef) -> FieldOutcome {
    if field_def.ty.is_non_null() {
        FieldOutcome::NullBubble
    } else {
        FieldOutcome::Value(Value::Null)
    }
}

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
        SpineObjectCtx {
            u: &unit,
            object_type: root_type,
            path: &[],
            local: op.local_context,
        },
        root_value,
        &[(&op.operation.selection_set, None)],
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
