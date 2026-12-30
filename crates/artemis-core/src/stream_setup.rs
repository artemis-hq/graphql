//! Shared request-setup, hook-lifecycle, and timeout-handoff helpers for
//! streaming entry points (`execute_incremental` and `subscribe`).

use std::future::Future;
use std::ops::Deref;
use std::sync::Arc;

use crate::dispatch::BatchDispatcher;
use crate::executor::{
    ExecuteOutcome, ExecutionRequest, ExecutionResponse, OperationEnv, ParsedDoc,
    PreparedOperation, TimedExecuteTracker, ValueInput, execute_operation_body_outcome,
    execute_operation_with_phases_outcome, parse_request, prepare_operation, resolve_timed_entry,
};
use crate::incremental::{Analysis, StreamTimeout, response_stream};
use crate::instrumentation::{
    DocumentCacheStatus, ExecutionId, InstrumentationPhases, OwnedRequestHooks, PhaseMasks,
    RequestHookHandoff, RequestHooks, RequestOutcome, RequestStates, narrow_started_masks,
    resolved_operation_name, start_request_mut,
};
use crate::local_context::LocalContext;
use crate::map::OrderedMap;
use crate::resolver::ResolverRegistry;
use crate::subscription::{EventScope, ResponseStream};
use crate::timeout::{
    CancelGuard, CancelHandoff, Cancellation, TimeoutBudget, TimeoutFuture, Timer,
    request_timeout_response,
};
use crate::types::Schema;
use crate::value::Value;

pub(crate) type BoxedStreamResult<'s> = Result<ResponseStream<'s>, Box<ExecutionResponse>>;

/// Timeout budget + cancellation handoff passed from a timed streaming entry
/// point into its inner setup future so an incremental [`ResponseStream`] can
/// claim ownership of the setup-phase [`CancelGuard`] without disarming it.
pub(crate) struct StreamTimeoutHandoff {
    budget: TimeoutBudget,
    timer: Option<Arc<dyn Timer>>,
    cancel_handoff: CancelHandoff,
}

impl StreamTimeoutHandoff {
    pub(crate) fn into_stream_timeout(self) -> Option<StreamTimeout> {
        self.cancel_handoff
            .take()
            .map(|cancel| StreamTimeout::new(self.budget, self.timer, cancel))
    }
}

/// Run a streaming setup future under [`TimeoutFuture::with_cancel_slot`],
/// inserting a fresh [`crate::timeout::Cancellation`] into `request.data` and
/// passing a [`StreamTimeoutHandoff`] to `build_setup`.
pub(crate) async fn run_timed_stream_setup<'s, F, Fut>(
    mut request: ExecutionRequest,
    budget: TimeoutBudget,
    build_setup: F,
) -> BoxedStreamResult<'s>
where
    F: FnOnce(ExecutionRequest, StreamTimeoutHandoff) -> Fut,
    Fut: Future<Output = BoxedStreamResult<'s>>,
{
    let Some(budget) = resolve_timed_entry(budget, &request.data) else {
        return Err(Box::new(request_timeout_response()));
    };
    let timer = request.timer.clone();
    let (cancel_guard, cancellation) = CancelGuard::new(Some(budget.deadline));
    request.data.insert(cancellation);
    // Hand the owning `CancelSlot` to `TimeoutFuture` so timeout, drop, or
    // unwind cancels BEFORE dropping `setup` (resolvers & `RequestHooks`),
    // while `cancel_handoff` lets the incremental branch claim the guard for
    // `StreamTimeout` without disarming it.
    let (cancel_slot, cancel_handoff) = cancel_guard.into_slot();
    let handoff = StreamTimeoutHandoff {
        budget,
        timer: timer.clone(),
        cancel_handoff,
    };
    let setup = build_setup(request, handoff);
    TimeoutFuture::with_cancel_slot(setup, budget, timer, cancel_slot)
        .await
        .unwrap_or_else(|_| Err(Box::new(request_timeout_response())))
}

/// Normalize `request`'s instrumentations and compute their [`PhaseMasks`].
pub(crate) fn compute_phase_masks(request: &mut ExecutionRequest) -> PhaseMasks {
    if request.has_instrumentations() {
        PhaseMasks::from_slice(request.normalize_instrumentations())
    } else {
        PhaseMasks::EMPTY
    }
}

/// Active request-hook state after `on_request_start` completes without
/// short-circuiting.
pub(crate) struct StartedRequest {
    pub(crate) states: RequestStates,
    pub(crate) masks: PhaseMasks,
    pub(crate) started: usize,
}

impl StartedRequest {
    pub(crate) fn hooks<'a>(
        &'a self,
        schema: &'a Schema,
        request: &'a ExecutionRequest,
    ) -> Option<RequestHooks<'a>> {
        // `masks` only keeps `REQUEST` while a started request hook is active
        // (every one may have returned `RequestAction::Skip`).
        let has_open_hooks = self.masks.active.contains(InstrumentationPhases::REQUEST);
        has_open_hooks.then(|| {
            RequestHooks::new(
                schema,
                &request.data,
                &request.extensions,
                request.effective_instrumentations(),
                &self.states,
                self.masks.request,
                self.started,
            )
        })
    }
}

/// Non-hook fields of [`ExecutionRequest`] separated during atomic handoff to
/// [`OwnedRequestHooks`] so that none of their user-controlled `Drop` impls
/// (such as `Value::Typed`, `Arc<dyn Timer>`, `Arc<dyn EventScope>`, or
/// `Arc<dyn BatchDispatcher>`) execute before [`OwnedRequestHooks`] is armed.
pub(crate) struct RequestHandoffParts {
    pub(crate) query: String,
    pub(crate) operation_name: Option<String>,
    pub(crate) root_value: Value,
    pub(crate) raw_variables: OrderedMap<String, Value>,
    pub(crate) local_context: LocalContext,
    pub(crate) resolvers: Option<Arc<ResolverRegistry>>,
    pub(crate) dispatcher: Option<Arc<dyn BatchDispatcher>>,
    pub(crate) event_scope: Option<Arc<dyn EventScope>>,
    pub(crate) timer: Option<Arc<dyn Timer>>,
}

/// Atomically transfer ownership from a disarmed [`RequestHookHandoff`] into
/// an armed [`OwnedRequestHooks`] (`HookOwnerPhase::SetupGuard` ->
/// `HookOwnerPhase::OwnedGuard` in `spec/HookClose.tla`).
///
/// Destructures every field of [`ExecutionRequest`] exhaustively (no `..`) so
/// zero user-controlled `Drop` impls run before `OwnedRequestHooks` is live on
/// the stack and `request` has no remaining drop glue at the caller's scope
/// exit.
#[allow(clippy::too_many_arguments)]
pub(crate) fn handoff_to_owned_hooks<S: Deref<Target = Schema>>(
    schema: S,
    request: ExecutionRequest,
    states: RequestStates,
    request_mask: u64,
    document_cache: DocumentCacheStatus,
    handoff: RequestHookHandoff,
) -> (OwnedRequestHooks<S>, RequestHandoffParts) {
    let (data, extensions, owned_instrumentations, parts, document_id) =
        request.into_handoff_parts();
    let owned_hooks = OwnedRequestHooks::from_handoff(
        schema,
        data,
        extensions,
        owned_instrumentations,
        states,
        request_mask,
        document_cache,
        handoff,
    );
    drop(document_id);
    (owned_hooks, parts)
}

/// Outcome of running `on_request_start` for a streaming request.
pub(crate) enum RequestStartOutcome<'s> {
    Started(StartedRequest),
    Finished(BoxedStreamResult<'s>),
}

/// Run `on_request_start` (when `REQUEST` hooks are present), filter `masks`
/// by the active states, and return either the started state or the
/// short-circuit response.
pub(crate) fn start_stream_request<'s>(
    schema: &Schema,
    request: &mut ExecutionRequest,
    masks: PhaseMasks,
) -> RequestStartOutcome<'s> {
    if TimedExecuteTracker::new_parsing(request.data.get::<Cancellation>())
        .abort_if_cancelled(&mut None)
    {
        return RequestStartOutcome::Finished(Err(Box::new(request_timeout_response())));
    }
    let has_request = masks.active.contains(InstrumentationPhases::REQUEST);
    let mut states = RequestStates::EMPTY;
    let started = if has_request {
        match start_request_mut(schema, request, &mut states, masks.request) {
            Ok(started) => started,
            Err(response) => {
                return RequestStartOutcome::Finished(response_to_stream(response));
            }
        }
    } else {
        0
    };
    let effective_masks = if has_request {
        narrow_started_masks(
            schema,
            &request.data,
            &request.extensions,
            request.effective_instrumentations(),
            &states,
            masks,
            started,
        )
    } else {
        masks
    };
    RequestStartOutcome::Started(StartedRequest {
        states,
        masks: effective_masks,
        started,
    })
}

/// Parse `request` under `tracker` and `request_hooks`.
pub(crate) fn parse_stream_document(
    schema: &Schema,
    request: &ExecutionRequest,
    states: &RequestStates,
    masks: PhaseMasks,
    tracker: &mut TimedExecuteTracker<'_>,
    request_hooks: &mut Option<RequestHooks<'_>>,
) -> Result<(ParsedDoc, Option<usize>, DocumentCacheStatus), Box<ExecutionResponse>> {
    if tracker.abort_if_cancelled(request_hooks) {
        return Err(Box::new(request_timeout_response()));
    }
    let (parsed, document_cache) = parse_request(schema, request, states, masks);
    if let Some(hooks) = request_hooks.as_mut() {
        hooks.set_document_cache(document_cache);
    }
    tracker
        .on_parse_result(parsed, request_hooks)
        .map(|(doc, validated_by)| (doc, validated_by, document_cache))
        .map_err(Box::new)
}

/// Validate, select operation, and coerce variables under `tracker` and
/// `request_hooks`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare_stream_operation<'d>(
    schema: &Schema,
    document: &'d ParsedDoc,
    request: &ExecutionRequest,
    validated_by: Option<usize>,
    states: &RequestStates,
    masks: PhaseMasks,
    tracker: &mut TimedExecuteTracker<'_>,
    request_hooks: &mut Option<RequestHooks<'_>>,
) -> Result<PreparedOperation<'d>, Box<ExecutionResponse>> {
    tracker
        .on_prepare_result(
            prepare_operation(
                schema,
                document,
                document.as_arc(),
                Some(&request.query),
                request,
                validated_by,
                states,
                masks,
            ),
            request_hooks,
        )
        .map_err(Box::new)
}

/// Convert a settled single-response [`ExecutionResponse`] into a
/// [`ResponseStream`] (`Ok` when `data` is present, `Err` otherwise).
pub(crate) fn response_to_stream<'s>(response: ExecutionResponse) -> BoxedStreamResult<'s> {
    if response.data.is_some() {
        Ok(ResponseStream::once(response))
    } else {
        Err(Box::new(response))
    }
}

/// Execute an uninstrumented non-subscription operation as a single response.
pub(crate) async fn execute_single_uninstrumented<'s>(
    schema: &Schema,
    request: &ExecutionRequest,
    prepared: PreparedOperation<'_>,
    tracker: &mut TimedExecuteTracker<'_>,
) -> BoxedStreamResult<'s> {
    tracker.enter_execute();
    let root_type = schema
        .root_type(prepared.operation.operation_type)
        .expect("prepare_operation checked the root type");
    let env = OperationEnv::uninstrumented(request);
    let outcome = execute_operation_body_outcome(
        schema,
        Some(&request.query),
        prepared.operation,
        root_type,
        &prepared.fragments,
        &prepared.variables,
        &env,
        ValueInput::Borrowed(&request.root_value),
        ExecutionId::NONE,
        false,
        false,
        false,
        0,
        0,
    )
    .await;
    let request_outcome = RequestOutcome::Executed {
        operation_name: resolved_operation_name(
            prepared.operation,
            request.operation_name.as_deref(),
        ),
        operation_type: prepared.operation.operation_type,
    };
    let response = tracker
        .settle_execute(outcome, request_outcome, None)
        .map_err(Box::new)?;
    response_to_stream(response)
}

/// Execute an instrumented non-subscription operation body and return its
/// unsettled [`ExecuteOutcome`] (settled by the caller with `request_hooks`).
pub(crate) async fn execute_single_instrumented_outcome(
    schema: &Schema,
    document: &ParsedDoc,
    request: &ExecutionRequest,
    prepared: &PreparedOperation<'_>,
    started: &StartedRequest,
    document_cache: DocumentCacheStatus,
    tracker: &mut TimedExecuteTracker<'_>,
) -> ExecuteOutcome {
    tracker.enter_execute();
    let env = OperationEnv {
        data: &request.data,
        local_context: &request.local_context,
        root_field_local: None,
        extensions: &request.extensions,
        resolvers: request.resolvers.as_deref(),
        dispatcher: request.dispatcher.as_ref(),
        instrumentations: if started.masks.active.is_empty() {
            &[]
        } else {
            request.effective_instrumentations()
        },
        request_states: &started.states,
        operation_name: request.operation_name.as_deref(),
        document_cache,
    };
    execute_operation_with_phases_outcome(
        schema,
        document,
        Some(&request.query),
        prepared.operation,
        &prepared.fragments,
        &prepared.variables,
        &env,
        ValueInput::Borrowed(&request.root_value),
        started.masks.active,
        started.masks.execute,
        started.masks.field,
        started.masks.field_callbacks,
    )
    .await
}

/// Build an incremental [`ResponseStream`] from a prepared incremental branch
/// and optional [`StreamTimeoutHandoff`], keeping [`OwnedRequestHooks`] armed
/// across every unused-field drop and timeout handoff.
#[allow(clippy::too_many_arguments)]
pub(crate) fn finish_incremental_stream<'s, S>(
    schema: S,
    request: ExecutionRequest,
    document: ParsedDoc,
    index: usize,
    variables: OrderedMap<String, Value>,
    analysis: Analysis,
    states: RequestStates,
    masks: PhaseMasks,
    document_cache: DocumentCacheStatus,
    handoff: RequestHookHandoff,
    timeout_handoff: Option<StreamTimeoutHandoff>,
) -> ResponseStream<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    let (owned_hooks, parts) = handoff_to_owned_hooks(
        schema,
        request,
        states,
        masks.request,
        document_cache,
        handoff,
    );
    finish_incremental_stream_from_parts(
        owned_hooks,
        parts,
        document,
        index,
        variables,
        analysis,
        masks,
        timeout_handoff,
    )
}

/// Build an incremental [`ResponseStream`] after [`handoff_to_owned_hooks`]
/// has already armed [`OwnedRequestHooks`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn finish_incremental_stream_from_parts<'s, S>(
    owned_hooks: OwnedRequestHooks<S>,
    parts: RequestHandoffParts,
    document: ParsedDoc,
    index: usize,
    variables: OrderedMap<String, Value>,
    analysis: Analysis,
    masks: PhaseMasks,
    timeout_handoff: Option<StreamTimeoutHandoff>,
) -> ResponseStream<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    let RequestHandoffParts {
        query,
        operation_name,
        root_value,
        raw_variables,
        local_context,
        resolvers,
        dispatcher,
        event_scope,
        timer,
    } = parts;
    // Drop unused request fields and resolve `timeout_handoff` while
    // `owned_hooks` is live on the stack so any panicking `Drop` cancels all
    // started `REQUEST` hooks.
    drop(raw_variables);
    drop(event_scope);
    drop(timer);
    let timeout = timeout_handoff.and_then(StreamTimeoutHandoff::into_stream_timeout);
    response_stream(
        owned_hooks,
        query,
        operation_name,
        root_value,
        local_context,
        resolvers,
        dispatcher,
        document,
        index,
        variables,
        analysis,
        masks,
        timeout,
    )
}
