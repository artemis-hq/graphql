//! GraphQL execution engine (Section 6 of the GraphQL specification):
//! field collection, variable & argument coercion, parallel query & serial
//! mutation execution, async resolvers, null propagation, error paths,
//! introspection, instrumentation, and executor-driven `DataLoader` dispatch.

mod compile;
mod complete;
mod fields;
mod introspection;
mod path;
mod request;
mod stream_items;
mod timed;
mod wrapped;

pub use self::compile::collect_fields;
pub(crate) use self::compile::{does_fragment_type_apply, should_include_directives};
pub(crate) use self::complete::push_non_null_error;
#[cfg(test)]
pub(crate) use self::path::TypeResolvers;
pub(crate) use self::path::{
    EMPTY_REQUEST_STATES, ExecCtx, FieldOutcome, InstStates, NullBubble, ParsedDoc, RootFieldLocal,
    StepResult, ValueInput, any_wrapper_wraps_field, has_any_field_callbacks,
    has_any_field_wrapper,
};
pub use self::request::{
    DEFAULT_MAX_COMMENTS, DEFAULT_MAX_SOURCE_LENGTH, DEFAULT_MAX_TOKENS, DEFAULT_PARSE_OPTIONS,
    ExecutionRequest, ExecutionResponse, OperationTypes,
};
#[cfg(test)]
pub(crate) use self::request::{
    InstrumentationStorageAction, InstrumentationStorageEvent, InstrumentationStoragePhase,
    storage_transition,
};
pub(crate) use self::stream_items::{
    CompiledItemPlan, StreamItemsCompleted, complete_stream_items_async,
    complete_stream_items_step, delegate_complete_value, delegate_complete_value_step,
    delegate_field_step,
};
pub(crate) use self::timed::{ExecuteCommit, ExecuteOutcome, TimedExecuteTracker};
pub(crate) use self::wrapped::WrappedFieldBase;

use std::collections::HashMap;
use std::sync::Arc;

use artemis_parser as ast;

use self::fields::execute_selection_set_step;
use self::path::{ActivePathBuf, ExecPath, PathNode};
use self::request::refuse_operation;
use crate::coerce::coerce_variable_values;
use crate::dispatch::{BatchDispatcher, DispatchDriver};
use crate::error::{ErrorSink, GraphQLError};
use crate::headers::ResponseHeaderSink;
use crate::instrumentation::{
    DynExecuteBase, ExecuteAction, ExecuteContext, ExecuteHooksRange, ExecutionId, ExecutionInfo,
    Instrumentation, InstrumentationPhases, NextExecute, PhaseMasks, RequestHooks, RequestOutcome,
    RequestStates, narrow_started_masks, needs_cached_validate, next_slot_with_phase,
    resolved_operation_name, run_parse_chain, run_validate_chain, start_request_mut,
    start_request_ref,
};
use crate::local_context::LocalContext;
use crate::map::OrderedMap;
use crate::resolver::{BoxFuture, RequestData, ResolverRegistry};
use crate::timeout::{
    CancelGuard, Cancellation, TimeoutBudget, TimeoutFuture, request_timeout_response,
    resolve_timeout,
};
use crate::types::{ObjectType, Schema};
use crate::validation::validate_with_source_flags;
use crate::value::Value;

/// Shared static `Value::Null` for zero-allocation borrowed default field lookups.
const NULL_VALUE: Value = Value::Null;

/// Shared empty argument map for [`FieldResolver::resolve_taking_args`].
const EMPTY_ARGS: OrderedMap<String, Value> = OrderedMap::new();

/// Which route a request takes once its `on_request_start` hooks ran
/// (`spec/RequestEntry.tla`). Every entry path (`execute`,
/// `execute_document`) branches through [`entry_branch`]; on every branch the
/// request's edits made by `on_request_start` apply, including edits made by
/// a hook that then returned `Skip`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EntryBranch {
    /// No hook stays active: the uninstrumented fast path.
    Uninstrumented,
    /// Only parse and validate hooks stay active: the unboxed path.
    ParseValidateOnly,
    /// A request, execute or field hook stays active: the boxed path with a
    /// request and execute guard.
    Instrumented,
}

/// Pure branch decision on the phases still active after `on_request_start`.
pub(crate) const fn entry_branch(effective: InstrumentationPhases) -> EntryBranch {
    if effective.is_empty() {
        EntryBranch::Uninstrumented
    } else if !effective.intersects(
        InstrumentationPhases::REQUEST
            .union(InstrumentationPhases::EXECUTE)
            .union(InstrumentationPhases::FIELD),
    ) {
        EntryBranch::ParseValidateOnly
    } else {
        EntryBranch::Instrumented
    }
}

enum StartExecute<'a> {
    Uninstrumented(ExecutionRequest),
    ParseValidateOnly(ExecutionRequest, RequestStates, PhaseMasks),
    ShortCircuit(ExecutionResponse),
    Instrumented(BoxFuture<'a, ExecutionResponse>),
}

#[cold]
#[inline(never)]
fn start_execute_instrumented(
    schema: &Schema,
    mut request: ExecutionRequest,
    masks: PhaseMasks,
) -> StartExecute<'_> {
    let mut states = RequestStates::EMPTY;
    let has_request = masks.active.contains(InstrumentationPhases::REQUEST);
    let started = if has_request {
        match start_request_mut(schema, &mut request, &mut states, masks.request) {
            Ok(started) => started,
            Err(response) => return StartExecute::ShortCircuit(response),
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
    match entry_branch(effective_masks.active) {
        EntryBranch::Uninstrumented => return StartExecute::Uninstrumented(request),
        EntryBranch::ParseValidateOnly => {
            return StartExecute::ParseValidateOnly(request, states, effective_masks);
        }
        EntryBranch::Instrumented => {}
    }
    let has_active_request = has_request
        && effective_masks
            .active
            .contains(InstrumentationPhases::REQUEST);
    StartExecute::Instrumented(Box::pin(execute_instrumented(
        schema,
        request,
        states,
        effective_masks,
        started,
        has_active_request,
    )))
}

/// Parse, validate, and execute a GraphQL [`ExecutionRequest`] against a [`Schema`].
#[expect(clippy::too_many_lines)]
pub async fn execute(schema: &Schema, mut request: ExecutionRequest) -> ExecutionResponse {
    if let Some(budget) = resolve_timeout(request.deadline, request.timeout) {
        return execute_timed(schema, request, budget).await;
    }
    let (request, states, masks) = 'prep: {
        let fut = {
            if !request.has_instrumentations() {
                break 'prep (request, None, PhaseMasks::EMPTY);
            }
            let masks = PhaseMasks::from_slice(request.normalize_instrumentations());
            if !masks.active.intersects(
                InstrumentationPhases::REQUEST
                    .union(InstrumentationPhases::EXECUTE)
                    .union(InstrumentationPhases::FIELD),
            ) {
                break 'prep (request, None, masks);
            }
            // Extract `fut` out of this block so `StartExecute` (which holds
            // an `ExecutionRequest` in sibling variants) drops before `.await`.
            match start_execute_instrumented(schema, request, masks) {
                StartExecute::Uninstrumented(req) => break 'prep (req, None, PhaseMasks::EMPTY),
                StartExecute::ParseValidateOnly(req, states, masks) => {
                    break 'prep (req, Some(states), masks);
                }
                StartExecute::ShortCircuit(response) => return response,
                StartExecute::Instrumented(fut) => fut,
            }
        };
        return fut.await;
    };

    let states_ref = states.as_ref().unwrap_or(&EMPTY_REQUEST_STATES);
    let (doc, validated_by) = match parse_request(schema, &request, states_ref, masks) {
        Ok(ok) => ok,
        Err(response) => return response,
    };
    if let Some(cancel) = request.data.get::<Cancellation>()
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }
    let has_validate = masks.active.contains(InstrumentationPhases::VALIDATE);
    let insts = if has_validate {
        request.effective_instrumentations()
    } else {
        &[]
    };
    let prepared = match prepare_operation_parts(PrepareOpArgs {
        schema,
        document: &doc,
        document_arc: doc.as_arc(),
        source: Some(&request.query),
        operation_name: request.operation_name.as_deref(),
        raw_variables: &request.variables,
        extensions: &request.extensions,
        data: &request.data,
        instrumentations: insts,
        validate: request.validate,
        max_depth: request.max_depth,
        allowed: request.allowed_operations,
        introspection: request.introspection,
        validated_by,
        states: states_ref,
        has_validate,
        validate_mask: masks.validate,
    }) {
        Ok(prepared) => prepared,
        Err(err) => return err.response,
    };
    drop(states);
    if prepared.operation.operation_type == ast::OperationType::Subscription {
        return ExecutionResponse::from_errors(vec![GraphQLError::new(
            SUBSCRIPTION_NEEDS_STREAM_MESSAGE,
        )]);
    }
    let root_type = schema
        .root_type(prepared.operation.operation_type)
        .expect("prepare_operation checked the root type");
    let ctx = ExecCtx {
        schema,
        source: Some(&request.query),
        operation: prepared.operation,
        fragments: &prepared.fragments,
        variables: &prepared.variables,
        data: &request.data,
        root_field_local: None,
        extensions: &request.extensions,
        request_resolvers: request.resolvers.as_deref(),
        instrumentations: &[],
        request_states: &EMPTY_REQUEST_STATES,
        field_mask: 0,
        field_cb_mask: 0,
        has_field_hooks: false,
        has_field_callbacks: false,
        has_field_wrappers: false,
        execution_id: ExecutionId::NONE,
        errors: ErrorSink::new(Some(&request.query)),
        response_headers: ResponseHeaderSink::new(),
        cancellation: request.data.get::<Cancellation>(),
    };
    if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }
    let serial = prepared.operation.operation_type == ast::OperationType::Mutation;
    let data_result = {
        let mut path = ExecPath::Lazy(PathNode::Root);
        let step = execute_selection_set_step(
            &ctx,
            root_type,
            ValueInput::Borrowed(&request.root_value),
            &[&prepared.operation.selection_set],
            &mut path,
            &request.local_context,
            serial,
        );
        match step {
            StepResult::Ready(res) => res,
            StepResult::Pending(exec_fut) => {
                if let Some(dispatcher) = request.dispatcher.as_ref() {
                    DispatchDriver::new(exec_fut, Arc::clone(dispatcher))
                        .with_cancellation(ctx.cancellation.cloned())
                        .await
                } else {
                    exec_fut.await
                }
            }
        }
    };
    if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }
    let data = match data_result {
        Ok(val) => Some(val),
        Err(NullBubble) => Some(Value::Null),
    };
    ExecutionResponse {
        data,
        errors: ctx.errors.into_errors(),
        extensions: OrderedMap::new(),
        incremental: None,
        headers: ctx.response_headers.into_headers(),
    }
}

#[cold]
#[inline(never)]
fn execute_timed(
    schema: &Schema,
    mut request: ExecutionRequest,
    budget: TimeoutBudget,
) -> BoxFuture<'_, ExecutionResponse> {
    Box::pin(async move {
        if budget.is_expired() {
            return request_timeout_response();
        }
        let timer = request.timer.take();
        let (cancel_guard, cancellation) = CancelGuard::new(Some(budget.deadline));
        request.data.insert(cancellation);
        TimeoutFuture::with_cancel_guard(
            execute_inner(schema, request),
            budget,
            timer,
            cancel_guard,
        )
        .await
        .unwrap_or_else(|_| request_timeout_response())
    })
}

#[cold]
#[inline(never)]
#[expect(clippy::too_many_lines)]
async fn execute_inner(schema: &Schema, mut request: ExecutionRequest) -> ExecutionResponse {
    let (request, states, masks) = 'prep: {
        let fut = {
            if !request.has_instrumentations() {
                break 'prep (request, None, PhaseMasks::EMPTY);
            }
            let masks = PhaseMasks::from_slice(request.normalize_instrumentations());
            if !masks.active.intersects(
                InstrumentationPhases::REQUEST
                    .union(InstrumentationPhases::EXECUTE)
                    .union(InstrumentationPhases::FIELD),
            ) {
                break 'prep (request, None, masks);
            }
            // Extract `fut` out of this block so `StartExecute` (which holds
            // an `ExecutionRequest` in sibling variants) drops before `.await`.
            match start_execute_instrumented(schema, request, masks) {
                StartExecute::Uninstrumented(req) => break 'prep (req, None, PhaseMasks::EMPTY),
                StartExecute::ParseValidateOnly(req, states, masks) => {
                    break 'prep (req, Some(states), masks);
                }
                StartExecute::ShortCircuit(response) => return response,
                StartExecute::Instrumented(fut) => fut,
            }
        };
        return fut.await;
    };

    let mut tracker = TimedExecuteTracker::new_parsing(request.data.get::<Cancellation>());
    if tracker.abort_if_cancelled(&mut None) {
        return request_timeout_response();
    }
    let states_ref = states.as_ref().unwrap_or(&EMPTY_REQUEST_STATES);
    let (doc, validated_by) = match tracker.on_parse_result(
        parse_request(schema, &request, states_ref, masks),
        &mut None,
    ) {
        Ok(ok) => ok,
        Err(response) => return response,
    };
    let has_validate = masks.active.contains(InstrumentationPhases::VALIDATE);
    let insts = if has_validate {
        request.effective_instrumentations()
    } else {
        &[]
    };
    let prepared = match tracker.on_prepare_result(
        prepare_operation_parts(PrepareOpArgs {
            schema,
            document: &doc,
            document_arc: doc.as_arc(),
            source: Some(&request.query),
            operation_name: request.operation_name.as_deref(),
            raw_variables: &request.variables,
            extensions: &request.extensions,
            data: &request.data,
            instrumentations: insts,
            validate: request.validate,
            max_depth: request.max_depth,
            allowed: request.allowed_operations,
            introspection: request.introspection,
            validated_by,
            states: states_ref,
            has_validate,
            validate_mask: masks.validate,
        }),
        &mut None,
    ) {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    drop(states);
    if prepared.operation.operation_type == ast::OperationType::Subscription {
        return tracker.finish_request_error(
            ExecutionResponse::from_errors(vec![GraphQLError::new(
                SUBSCRIPTION_NEEDS_STREAM_MESSAGE,
            )]),
            RequestOutcome::PreparationFailed,
            &mut None,
        );
    }
    tracker.enter_execute();
    let root_type = schema
        .root_type(prepared.operation.operation_type)
        .expect("prepare_operation checked the root type");
    let ctx = ExecCtx {
        schema,
        source: Some(&request.query),
        operation: prepared.operation,
        fragments: &prepared.fragments,
        variables: &prepared.variables,
        data: &request.data,
        root_field_local: None,
        extensions: &request.extensions,
        request_resolvers: request.resolvers.as_deref(),
        instrumentations: &[],
        request_states: &EMPTY_REQUEST_STATES,
        field_mask: 0,
        field_cb_mask: 0,
        has_field_hooks: false,
        has_field_callbacks: false,
        has_field_wrappers: false,
        execution_id: ExecutionId::NONE,
        errors: ErrorSink::new(Some(&request.query)),
        response_headers: ResponseHeaderSink::new(),
        cancellation: request.data.get::<Cancellation>(),
    };
    if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return request_timeout_response();
    }
    let serial = prepared.operation.operation_type == ast::OperationType::Mutation;
    let data_result = {
        let mut path = ExecPath::Lazy(PathNode::Root);
        let step = execute_selection_set_step(
            &ctx,
            root_type,
            ValueInput::Borrowed(&request.root_value),
            &[&prepared.operation.selection_set],
            &mut path,
            &request.local_context,
            serial,
        );
        match step {
            StepResult::Ready(res) => res,
            StepResult::Pending(exec_fut) => {
                if let Some(dispatcher) = request.dispatcher.as_ref() {
                    DispatchDriver::new(exec_fut, Arc::clone(dispatcher))
                        .with_cancellation(ctx.cancellation.cloned())
                        .await
                } else {
                    exec_fut.await
                }
            }
        }
    };
    let outcome = if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        ExecuteOutcome::TimedOut
    } else {
        let data = match data_result {
            Ok(val) => Some(val),
            Err(NullBubble) => Some(Value::Null),
        };
        ExecuteOutcome::Committed(ExecutionResponse {
            data,
            errors: ctx.errors.into_errors(),
            extensions: OrderedMap::new(),
            incremental: None,
            headers: ctx.response_headers.into_headers(),
        })
    };
    tracker
        .settle_execute(
            outcome,
            RequestOutcome::Executed {
                operation_name: resolved_operation_name(
                    prepared.operation,
                    request.operation_name.as_deref(),
                ),
                operation_type: prepared.operation.operation_type,
            },
            None,
        )
        .unwrap_or_else(|e| e)
}

#[cold]
#[inline(never)]
async fn execute_instrumented(
    schema: &Schema,
    request: ExecutionRequest,
    states: RequestStates,
    masks: PhaseMasks,
    started: usize,
    has_request: bool,
) -> ExecutionResponse {
    let insts = request.effective_instrumentations();
    let mut request_hooks = has_request.then(|| {
        RequestHooks::new(
            schema,
            &request.data,
            &request.extensions,
            insts,
            &states,
            masks.request,
            started,
        )
    });
    let mut tracker = TimedExecuteTracker::new_parsing(request.data.get::<Cancellation>());
    if tracker.abort_if_cancelled(&mut request_hooks) {
        return request_timeout_response();
    }
    let (doc, validated_by) = match tracker.on_parse_result(
        parse_request(schema, &request, &states, masks),
        &mut request_hooks,
    ) {
        Ok(ok) => ok,
        Err(response) => return response,
    };
    execute_document_parts(
        DocumentExecArgs {
            schema,
            document: &doc,
            document_arc: doc.as_arc(),
            source: Some(&request.query),
            operation_name: request.operation_name.as_deref(),
            variables: &request.variables,
            extensions: &request.extensions,
            data: &request.data,
            local_context: &request.local_context,
            root_value: &request.root_value,
            resolvers: request.resolvers.as_deref(),
            dispatcher: request.dispatcher.as_ref(),
            instrumentations: insts,
            validate: request.validate,
            max_depth: request.max_depth,
            allowed: request.allowed_operations,
            introspection: request.introspection,
            validated_by,
            states: &states,
            masks,
        },
        tracker,
        request_hooks,
    )
    .await
}

pub(crate) fn parse_query_uninstrumented(
    query: &str,
    options: ast::ParseOptions,
) -> Result<ast::Document, ExecutionResponse> {
    match ast::parse_with_options(query, options).into_result() {
        Ok(doc) => Ok(doc),
        Err(parse_errs) => {
            let errors: Vec<GraphQLError> = parse_errs
                .iter()
                .map(GraphQLError::from_parse_error)
                .collect();
            Err(ExecutionResponse::from_errors(errors))
        }
    }
}

/// Parse `request.query`, running the parse hooks; a syntax error is a
/// request error. Returns `(document, validated_by)` where `validated_by` is
/// `Some(index)` if the parse hook at `index` vouched for the final document
/// with [`crate::ParseResult::validated`] (and no enclosing hook downgraded,
/// errored, or replaced it).
// A request error is the response itself, returned once per request.
pub(crate) fn parse_request(
    schema: &Schema,
    request: &ExecutionRequest,
    states: &RequestStates,
    masks: PhaseMasks,
) -> Result<(ParsedDoc, Option<usize>), ExecutionResponse> {
    if !masks.active.contains(InstrumentationPhases::PARSE) {
        return parse_query_uninstrumented(&request.query, request.parse_options)
            .map(|doc| (ParsedDoc::Owned(doc), None));
    }

    let (parsed, validated_by) = run_parse_chain(schema, request, states, masks.parse);
    debug_assert_eq!(
        validated_by.is_some(),
        parsed.result.is_ok() && parsed.validated
    );
    match parsed.result {
        Ok(doc) => Ok((ParsedDoc::Shared(doc), validated_by)),
        Err(errors) => Err(ExecutionResponse::from_errors(errors)),
    }
}

enum StartExecuteDocument<'a> {
    /// No hook stays active; `on_request_start` edits (made before `Skip`)
    /// still apply.
    Uninstrumented(crate::instrumentation::RequestRefOverrides),
    ParseValidateOnly(
        RequestStates,
        PhaseMasks,
        crate::instrumentation::RequestRefOverrides,
    ),
    ShortCircuit(ExecutionResponse),
    Instrumented(BoxFuture<'a, ExecutionResponse>),
}

#[cold]
#[inline(never)]
fn start_execute_document_instrumented<'a>(
    schema: &'a Schema,
    document: &'a ast::Document,
    request: &'a ExecutionRequest,
    instrumentations: &'a [Arc<dyn Instrumentation>],
    masks: PhaseMasks,
) -> StartExecuteDocument<'a> {
    if !masks.active.contains(InstrumentationPhases::REQUEST) {
        let tracker = TimedExecuteTracker::new_preparing(request.data.get::<Cancellation>());
        return StartExecuteDocument::Instrumented(Box::pin(execute_document_parts(
            DocumentExecArgs {
                schema,
                document,
                document_arc: None,
                source: None,
                operation_name: request.operation_name.as_deref(),
                variables: &request.variables,
                extensions: &request.extensions,
                data: &request.data,
                local_context: &request.local_context,
                root_value: &request.root_value,
                resolvers: request.resolvers.as_deref(),
                dispatcher: request.dispatcher.as_ref(),
                instrumentations,
                validate: request.validate,
                max_depth: request.max_depth,
                allowed: request.allowed_operations,
                introspection: request.introspection,
                validated_by: None,
                states: &EMPTY_REQUEST_STATES,
                masks,
            },
            tracker,
            None,
        )));
    }
    let (started, states, overrides) =
        match start_request_ref(schema, request, instrumentations, masks.request) {
            Ok(ok) => ok,
            Err(response) => return StartExecuteDocument::ShortCircuit(response),
        };
    let effective_masks = narrow_started_masks(
        schema,
        overrides.data(request),
        overrides.extensions(request),
        instrumentations,
        &states,
        masks,
        started,
    );
    match entry_branch(effective_masks.active) {
        EntryBranch::Uninstrumented => return StartExecuteDocument::Uninstrumented(overrides),
        EntryBranch::ParseValidateOnly => {
            return StartExecuteDocument::ParseValidateOnly(states, effective_masks, overrides);
        }
        EntryBranch::Instrumented => {}
    }
    let has_active_request = effective_masks
        .active
        .contains(InstrumentationPhases::REQUEST);
    StartExecuteDocument::Instrumented(Box::pin(execute_document_instrumented(
        schema,
        document,
        request,
        instrumentations,
        DocumentInstrumentedState {
            started,
            states,
            masks: effective_masks,
            overrides,
            has_active_request,
        },
    )))
}

/// Execute an already-parsed [`ast::Document`] against a [`Schema`].
///
/// Useful when the caller caches parsed ASTs (or in benchmarks measuring
/// validation and execution separately from parsing).
pub async fn execute_document(
    schema: &Schema,
    document: &ast::Document,
    request: &ExecutionRequest,
) -> ExecutionResponse {
    if let Some(budget) = resolve_timeout(request.deadline, request.timeout) {
        return execute_document_timed(schema, document, request, budget).await;
    }
    execute_document_inner(schema, document, request).await
}

#[cold]
#[inline(never)]
fn execute_document_timed<'a>(
    schema: &'a Schema,
    document: &'a ast::Document,
    request: &'a ExecutionRequest,
    budget: TimeoutBudget,
) -> BoxFuture<'a, ExecutionResponse> {
    Box::pin(async move {
        if budget.is_expired() {
            return request_timeout_response();
        }
        let (cancel_guard, cancellation) = CancelGuard::new(Some(budget.deadline));
        let mut timed_req = ExecutionRequest {
            query: String::new(),
            document_id: request.document_id.clone(),
            operation_name: request.operation_name.clone(),
            variables: request.variables.clone(),
            extensions: request.extensions.clone(),
            root_value: request.root_value.clone(),
            data: request.data.clone(),
            local_context: request.local_context.clone(),
            resolvers: request.resolvers.clone(),
            dispatcher: request.dispatcher.clone(),
            instrumentations: request.instrumentations.clone(),
            shared_instrumentations: request.shared_instrumentations.clone(),
            validate: request.validate,
            parse_options: request.parse_options,
            max_depth: request.max_depth,
            allowed_operations: request.allowed_operations,
            introspection: request.introspection,
            event_scope: request.event_scope.clone(),
            timeout: None,
            deadline: None,
            timer: None,
        };
        timed_req.data.insert(cancellation);
        TimeoutFuture::with_cancel_guard(
            async move { execute_document_inner(schema, document, &timed_req).await },
            budget,
            request.timer.clone(),
            cancel_guard,
        )
        .await
        .unwrap_or_else(|_| request_timeout_response())
    })
}

#[expect(clippy::too_many_lines)]
async fn execute_document_inner(
    schema: &Schema,
    document: &ast::Document,
    request: &ExecutionRequest,
) -> ExecutionResponse {
    let resolved = request.resolve_instrumentations();
    let all_insts = resolved.as_slice();
    let (states, masks, overrides) = 'prep: {
        let fut = {
            if all_insts.is_empty() {
                break 'prep (None, PhaseMasks::EMPTY, None);
            }
            let masks = PhaseMasks::from_slice(all_insts);
            if !masks.active.intersects(
                InstrumentationPhases::REQUEST
                    .union(InstrumentationPhases::EXECUTE)
                    .union(InstrumentationPhases::FIELD),
            ) {
                break 'prep (None, masks, None);
            }
            // Extract `fut` out of this block so `StartExecuteDocument` drops
            // prior to `.await`.
            match start_execute_document_instrumented(schema, document, request, all_insts, masks) {
                StartExecuteDocument::Uninstrumented(ov) => {
                    break 'prep (None, PhaseMasks::EMPTY, Some(ov));
                }
                StartExecuteDocument::ParseValidateOnly(states, masks, ov) => {
                    break 'prep (Some(states), masks, Some(ov));
                }
                StartExecuteDocument::ShortCircuit(response) => return response,
                StartExecuteDocument::Instrumented(fut) => fut,
            }
        };
        return fut.await;
    };
    let overrides = overrides
        .unwrap_or_else(|| crate::instrumentation::RequestRefOverrides::unchanged(request));

    let has_validate = masks.active.contains(InstrumentationPhases::VALIDATE);
    let insts = if has_validate { all_insts } else { &[] };
    let states_ref = states.as_ref().unwrap_or(&EMPTY_REQUEST_STATES);
    let operation_name = overrides.operation_name(request);
    let extensions = overrides.extensions(request);
    let data = overrides.data(request);
    let mut tracker = TimedExecuteTracker::new_preparing(data.get::<Cancellation>());
    if tracker.abort_if_cancelled(&mut None) {
        return request_timeout_response();
    }
    let prepared = match tracker.on_prepare_result(
        prepare_operation_parts(PrepareOpArgs {
            schema,
            document,
            document_arc: None,
            source: None,
            operation_name,
            raw_variables: overrides.variables(request),
            extensions,
            data,
            instrumentations: insts,
            validate: overrides.validate,
            max_depth: request.max_depth,
            allowed: request.allowed_operations,
            introspection: request.introspection,
            validated_by: None,
            states: states_ref,
            has_validate,
            validate_mask: masks.validate,
        }),
        &mut None,
    ) {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    drop(states);
    drop(resolved);
    if prepared.operation.operation_type == ast::OperationType::Subscription {
        return tracker.finish_request_error(
            ExecutionResponse::from_errors(vec![GraphQLError::new(
                SUBSCRIPTION_NEEDS_STREAM_MESSAGE,
            )]),
            RequestOutcome::PreparationFailed,
            &mut None,
        );
    }
    tracker.enter_execute();
    let root_type = schema
        .root_type(prepared.operation.operation_type)
        .expect("prepare_operation checked the root type");
    let env = OperationEnv {
        data,
        local_context: overrides.local_context(request),
        extensions,
        operation_name,
        ..OperationEnv::uninstrumented(request)
    };
    let outcome = execute_operation_body_outcome(
        schema,
        None,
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
    tracker
        .settle_execute(
            outcome,
            RequestOutcome::Executed {
                operation_name: resolved_operation_name(prepared.operation, operation_name),
                operation_type: prepared.operation.operation_type,
            },
            None,
        )
        .unwrap_or_else(|e| e)
}

/// Pre-computed instrumentation state for [`execute_document_instrumented`].
struct DocumentInstrumentedState {
    started: usize,
    states: RequestStates,
    masks: PhaseMasks,
    overrides: crate::instrumentation::RequestRefOverrides,
    has_active_request: bool,
}

/// Borrowed parameter context for [`execute_document_parts`].
#[derive(Clone, Copy)]
struct DocumentExecArgs<'a> {
    schema: &'a Schema,
    document: &'a ast::Document,
    document_arc: Option<&'a Arc<ast::Document>>,
    source: Option<&'a str>,
    operation_name: Option<&'a str>,
    variables: &'a OrderedMap<String, Value>,
    extensions: &'a OrderedMap<String, Value>,
    data: &'a RequestData,
    local_context: &'a LocalContext,
    root_value: &'a Value,
    resolvers: Option<&'a ResolverRegistry>,
    dispatcher: Option<&'a Arc<dyn BatchDispatcher>>,
    instrumentations: &'a [Arc<dyn Instrumentation>],
    validate: bool,
    max_depth: Option<usize>,
    allowed: OperationTypes,
    introspection: bool,
    validated_by: Option<usize>,
    states: &'a RequestStates,
    masks: PhaseMasks,
}

/// Borrowed parameter context for [`prepare_operation_parts`].
#[derive(Clone, Copy)]
struct PrepareOpArgs<'a, 'd> {
    schema: &'a Schema,
    document: &'d ast::Document,
    document_arc: Option<&'a Arc<ast::Document>>,
    source: Option<&'a str>,
    operation_name: Option<&'a str>,
    raw_variables: &'a OrderedMap<String, Value>,
    extensions: &'a OrderedMap<String, Value>,
    data: &'a RequestData,
    instrumentations: &'a [Arc<dyn Instrumentation>],
    validate: bool,
    max_depth: Option<usize>,
    allowed: OperationTypes,
    introspection: bool,
    validated_by: Option<usize>,
    states: &'a RequestStates,
    has_validate: bool,
    validate_mask: u64,
}

#[cold]
#[inline(never)]
async fn execute_document_instrumented<'a>(
    schema: &'a Schema,
    document: &'a ast::Document,
    request: &'a ExecutionRequest,
    insts: &'a [Arc<dyn Instrumentation>],
    state: DocumentInstrumentedState,
) -> ExecutionResponse {
    let DocumentInstrumentedState {
        started,
        states,
        masks,
        overrides,
        has_active_request,
    } = state;
    let data = overrides.data(request);
    let extensions = overrides.extensions(request);
    let request_hooks = has_active_request.then(|| {
        RequestHooks::new(
            schema,
            data,
            extensions,
            insts,
            &states,
            masks.request,
            started,
        )
    });
    let tracker = TimedExecuteTracker::new_preparing(data.get::<Cancellation>());
    execute_document_parts(
        DocumentExecArgs {
            schema,
            document,
            document_arc: None,
            source: None,
            operation_name: overrides.operation_name(request),
            variables: overrides.variables(request),
            extensions,
            data,
            local_context: overrides.local_context(request),
            root_value: &request.root_value,
            resolvers: request.resolvers.as_deref(),
            dispatcher: request.dispatcher.as_ref(),
            instrumentations: insts,
            validate: overrides.validate,
            max_depth: request.max_depth,
            allowed: request.allowed_operations,
            introspection: request.introspection,
            validated_by: None,
            states: &states,
            masks,
        },
        tracker,
        request_hooks,
    )
    .await
}

async fn execute_document_parts(
    args: DocumentExecArgs<'_>,
    mut tracker: TimedExecuteTracker<'_>,
    mut request_hooks: Option<RequestHooks<'_>>,
) -> ExecutionResponse {
    let DocumentExecArgs {
        schema,
        document,
        document_arc,
        source,
        operation_name,
        variables,
        extensions,
        data,
        local_context,
        root_value,
        resolvers,
        dispatcher,
        instrumentations,
        validate,
        max_depth,
        allowed,
        introspection,
        validated_by,
        states,
        masks,
    } = args;
    if tracker.abort_if_cancelled(&mut request_hooks) {
        return request_timeout_response();
    }
    let prepared = match tracker.on_prepare_result(
        prepare_operation_parts(PrepareOpArgs {
            schema,
            document,
            document_arc,
            source,
            operation_name,
            raw_variables: variables,
            extensions,
            data,
            instrumentations,
            validate,
            max_depth,
            allowed,
            introspection,
            validated_by,
            states,
            has_validate: masks.active.contains(InstrumentationPhases::VALIDATE),
            validate_mask: masks.validate,
        }),
        &mut request_hooks,
    ) {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    if prepared.operation.operation_type == ast::OperationType::Subscription {
        // Spec §6.1 `ExecuteRequest`: a subscription operation is answered
        // by `Subscribe`, with a stream of responses. A single-response
        // entry point cannot return one, so it is a request error rather
        // than one execution of the selection set against the root value.
        return tracker.finish_request_error(
            ExecutionResponse::from_errors(vec![GraphQLError::new(
                SUBSCRIPTION_NEEDS_STREAM_MESSAGE,
            )]),
            RequestOutcome::PreparationFailed,
            &mut request_hooks,
        );
    }
    tracker.enter_execute();
    let env = OperationEnv {
        data,
        local_context,
        root_field_local: None,
        extensions,
        resolvers,
        dispatcher,
        instrumentations,
        request_states: states,
        operation_name,
    };
    let outcome = execute_operation_with_phases_outcome(
        schema,
        document,
        source,
        prepared.operation,
        &prepared.fragments,
        &prepared.variables,
        &env,
        ValueInput::Borrowed(root_value),
        masks.active,
        masks.execute,
        masks.field,
        masks.field_callbacks,
    )
    .await;
    let request_outcome = RequestOutcome::Executed {
        operation_name: resolved_operation_name(prepared.operation, operation_name),
        operation_type: prepared.operation.operation_type,
    };
    tracker
        .settle_execute(outcome, request_outcome, request_hooks)
        .unwrap_or_else(|e| e)
}

/// The request error [`execute`] and [`execute_document`] return for a
/// subscription operation.
pub const SUBSCRIPTION_NEEDS_STREAM_MESSAGE: &str = "The operation is a subscription, which returns a \
     stream of results: execute it with a subscription entry point (`subscribe`), not as a \
     single request.";

/// An operation selected from a document, with its fragments indexed and its
/// variables coerced: the steps of spec §6.1 `ExecuteRequest` before
/// `ExecuteQuery`, `ExecuteMutation` or `Subscribe`.
pub(crate) struct PreparedOperation<'d> {
    /// Index of the operation in `document.definitions`.
    pub(crate) index: usize,
    pub(crate) operation: &'d ast::OperationDefinition,
    pub(crate) fragments: HashMap<String, &'d ast::FragmentDefinition>,
    pub(crate) variables: OrderedMap<String, Value>,
    /// `Some(saw)` when validation ran and checked for `@defer`/`@stream`;
    /// `None` when `request.validate` was `false`.
    pub(crate) saw_incremental: Option<bool>,
}

/// Failure phase returned by [`prepare_operation`] / [`prepare_operation_parts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrepareFailureKind {
    /// Document validation, validation instrumentation, unvalidated
    /// fragment-cycle guard, built-in `max_depth` limit, or disabled
    /// introspection rejected the document.
    ValidationFailed,
    /// `allowed_operations` guard, operation selection, missing root type, or
    /// variable coercion rejected the request.
    PreparationFailed,
}

impl PrepareFailureKind {
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn into_outcome<'a>(self) -> RequestOutcome<'a> {
        match self {
            Self::ValidationFailed => RequestOutcome::ValidationFailed,
            Self::PreparationFailed => RequestOutcome::PreparationFailed,
        }
    }
}

/// Request error returned by [`prepare_operation`] / [`prepare_operation_parts`],
/// tagged with the exact failure phase for [`RequestOutcome`].
pub(crate) struct PrepareError {
    pub(crate) kind: PrepareFailureKind,
    pub(crate) response: ExecutionResponse,
}

impl PrepareError {
    #[inline]
    const fn validation(response: ExecutionResponse) -> Self {
        Self {
            kind: PrepareFailureKind::ValidationFailed,
            response,
        }
    }

    #[inline]
    const fn preparation(response: ExecutionResponse) -> Self {
        Self {
            kind: PrepareFailureKind::PreparationFailed,
            response,
        }
    }
}

/// Validate `document` (if enabled, with the validation hooks), select the
/// operation, check the schema has its root type and coerce the variables.
/// Every failure is a request error: a response without `data`.
#[expect(clippy::too_many_arguments)]
pub(crate) fn prepare_operation<'d>(
    schema: &Schema,
    document: &'d ast::Document,
    document_arc: Option<&Arc<ast::Document>>,
    source: Option<&str>,
    request: &ExecutionRequest,
    validated_by: Option<usize>,
    states: &RequestStates,
    masks: PhaseMasks,
) -> Result<PreparedOperation<'d>, PrepareError> {
    prepare_operation_parts(PrepareOpArgs {
        schema,
        document,
        document_arc,
        source,
        operation_name: request.operation_name.as_deref(),
        raw_variables: &request.variables,
        extensions: &request.extensions,
        data: &request.data,
        instrumentations: request.effective_instrumentations(),
        validate: request.validate,
        max_depth: request.max_depth,
        allowed: request.allowed_operations,
        introspection: request.introspection,
        validated_by,
        states,
        has_validate: masks.active.contains(InstrumentationPhases::VALIDATE),
        validate_mask: masks.validate,
    })
}

#[expect(clippy::too_many_lines)]
fn prepare_operation_parts<'d>(
    args: PrepareOpArgs<'_, 'd>,
) -> Result<PreparedOperation<'d>, PrepareError> {
    let PrepareOpArgs {
        schema,
        document,
        document_arc,
        source,
        operation_name,
        raw_variables,
        extensions,
        data,
        instrumentations,
        validate,
        max_depth,
        allowed,
        introspection,
        validated_by,
        states,
        has_validate,
        validate_mask,
    } = args;
    // 0. The request's operation types (`ExecutionRequest::allowed_operations`).
    // Every entry point passes here with the document it will run, whoever
    // supplied it (the query text, a persisted-operation or custom
    // `REQUEST` hook, a parse cache, `execute_document`'s caller). Before
    // validation, so no validation hook admits a refused document (an APQ
    // registration happens in `PersistedOperations::wrap_validate`).
    if allowed != OperationTypes::ALL
        && let Some(refusal) = refuse_operation(document, operation_name, allowed)
    {
        return Err(PrepareError::preparation(refusal));
    }

    // 1. Validate document (if enabled). When `validated_by` is `Some(cache_idx)`,
    // built-in validation and inner `DocumentOnly` validators are skipped, while
    // outer and `PerRequest` validators still run.
    let mut saw_incremental = None;
    if validate {
        let (val_errors, saw) = match validated_by {
            None => {
                if has_validate {
                    let res = run_validate_chain(
                        schema,
                        document,
                        document_arc,
                        source,
                        operation_name,
                        data,
                        extensions,
                        max_depth,
                        instrumentations,
                        states,
                        validate_mask,
                        None,
                    );
                    (res.errors, res.saw_incremental)
                } else {
                    let (errs, saw) = validate_with_source_flags(schema, document, source);
                    (errs, Some(saw))
                }
            }
            Some(cache_idx) => {
                let any_needed = if !has_validate {
                    false
                } else if instrumentations.len() <= 64 {
                    let other_mask = validate_mask & !(1u64 << cache_idx);
                    if other_mask == 0 {
                        false
                    } else {
                        let mut bits = other_mask;
                        let mut found = false;
                        while bits != 0 {
                            let i = bits.trailing_zeros() as usize;
                            bits &= bits - 1;
                            if needs_cached_validate(
                                i,
                                instrumentations,
                                states,
                                validate_mask,
                                cache_idx,
                            ) {
                                found = true;
                                break;
                            }
                        }
                        found
                    }
                } else {
                    (0..instrumentations.len()).any(|i| {
                        needs_cached_validate(i, instrumentations, states, validate_mask, cache_idx)
                    })
                };
                if any_needed {
                    let res = run_validate_chain(
                        schema,
                        document,
                        document_arc,
                        source,
                        operation_name,
                        data,
                        extensions,
                        max_depth,
                        instrumentations,
                        states,
                        validate_mask,
                        Some(cache_idx),
                    );
                    (res.errors, res.saw_incremental)
                } else {
                    (Vec::new(), None)
                }
            }
        };
        saw_incremental = saw;
        if !val_errors.is_empty() {
            return Err(PrepareError::validation(ExecutionResponse::from_errors(
                val_errors,
            )));
        }
    }

    // 2. Select operation & index fragments (fast path for single-operation documents).
    let mut fragments: HashMap<String, &ast::FragmentDefinition> = HashMap::new();
    let mut single_op: Option<(usize, &ast::OperationDefinition)> = None;
    let mut multi_ops: Option<Vec<(usize, &ast::OperationDefinition)>> = None;
    for (index, def) in document.definitions.iter().enumerate() {
        match def {
            ast::Definition::Operation(op) => {
                if let Some(ops) = &mut multi_ops {
                    ops.push((index, op));
                } else if let Some(first) = single_op {
                    multi_ops = Some(vec![first, (index, op)]);
                } else {
                    single_op = Some((index, op));
                }
            }
            ast::Definition::Fragment(frag) => {
                fragments.insert(frag.name.as_str().to_owned(), frag);
            }
            _ => {}
        }
    }

    let op_res = if let Some(ops) = &multi_ops {
        select_operation(ops, operation_name)
    } else if let Some(op) = single_op {
        select_operation(&[op], operation_name)
    } else {
        select_operation(&[], operation_name)
    };
    let (index, operation) = match op_res {
        Ok(op) => op,
        Err(err) => {
            return Err(PrepareError::preparation(ExecutionResponse::from_errors(
                vec![*err],
            )));
        }
    };

    // Without validation, a fragment cycle through a field has no finite
    // expansion (see `fragment_cycles`): reject it as validation would.
    if !validate
        && validated_by.is_none()
        && !fragments.is_empty()
        && let Some(err) =
            crate::fragment_cycles::cycle_through_field(document, operation, &fragments, source)
    {
        return Err(PrepareError::validation(ExecutionResponse::from_errors(
            vec![err],
        )));
    }

    // Default stack-safety depth guard: enforced without installing any
    // instrumentation (preserving the uninstrumented execution fast path),
    // across execute, execute_document, subscribe, and execute_incremental.
    if let Some(max_depth) = max_depth {
        let depth = crate::depth::measure_operation_depth(operation, &fragments);
        if depth > max_depth {
            return Err(PrepareError::validation(ExecutionResponse::from_errors(
                vec![GraphQLError::new(format!(
                    "Query depth {depth} exceeds maximum allowed depth of {max_depth}."
                ))],
            )));
        }
    }

    // Introspection guard: enforced even on `DocumentCache` hits and when
    // `validate == false`, with zero overhead when `introspection == true`.
    if !introspection {
        let errors = crate::validation::check_introspection_disabled(operation, &fragments, source);
        if !errors.is_empty() {
            return Err(PrepareError::validation(ExecutionResponse::from_errors(
                errors,
            )));
        }
    }

    if schema.root_type(operation.operation_type).is_none() {
        return Err(PrepareError::preparation(ExecutionResponse::from_errors(
            vec![GraphQLError::new(format!(
                "Schema is not configured for {} operations.",
                operation.operation_type.as_str()
            ))],
        )));
    }

    // 3. Coerce operation variables.
    let variables = if operation.variable_definitions.is_empty() {
        OrderedMap::new()
    } else {
        match coerce_variable_values(schema, operation, raw_variables, source) {
            Ok(vars) => vars,
            Err(errs) => {
                return Err(PrepareError::preparation(ExecutionResponse::from_errors(
                    errs,
                )));
            }
        }
    };

    Ok(PreparedOperation {
        index,
        operation,
        fragments,
        variables,
        saw_incremental,
    })
}

/// Index the fragment definitions of `document` by name.
pub(crate) fn index_fragments(
    document: &ast::Document,
) -> HashMap<String, &ast::FragmentDefinition> {
    let mut fragments = HashMap::new();
    for def in &document.definitions {
        if let ast::Definition::Fragment(frag) = def {
            fragments.insert(frag.name.as_str().to_owned(), frag);
        }
    }
    fragments
}

/// What one execution of an operation runs with besides the operation
/// itself: the request's context data, resolver overrides, batch dispatcher
/// and instrumentation.
pub(crate) struct OperationEnv<'a> {
    pub(crate) data: &'a RequestData,
    pub(crate) local_context: &'a LocalContext,
    pub(crate) root_field_local: Option<RootFieldLocal<'a>>,
    pub(crate) extensions: &'a OrderedMap<String, Value>,
    pub(crate) resolvers: Option<&'a ResolverRegistry>,
    pub(crate) dispatcher: Option<&'a Arc<dyn BatchDispatcher>>,
    pub(crate) instrumentations: &'a [Arc<dyn Instrumentation>],
    pub(crate) request_states: &'a RequestStates,
    pub(crate) operation_name: Option<&'a str>,
}

impl<'a> OperationEnv<'a> {
    pub(crate) fn uninstrumented(request: &'a ExecutionRequest) -> Self {
        Self {
            data: &request.data,
            local_context: &request.local_context,
            root_field_local: None,
            extensions: &request.extensions,
            resolvers: request.resolvers.as_deref(),
            dispatcher: request.dispatcher.as_ref(),
            instrumentations: &[],
            request_states: &EMPTY_REQUEST_STATES,
            operation_name: request.operation_name.as_deref(),
        }
    }
}

struct ExecuteBodyRefs<'a> {
    schema: &'a Schema,
    source: Option<&'a str>,
    operation: &'a ast::OperationDefinition,
    root_type: &'a ObjectType,
    fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    variables: &'a OrderedMap<String, Value>,
    env: &'a OperationEnv<'a>,
    execution_id: ExecutionId,
    has_field: bool,
    has_field_callbacks: bool,
    has_field_wrappers: bool,
    field_mask: u64,
    field_cb_mask: u64,
}

struct ExecuteBodyBase<'r, 'a> {
    refs: &'r ExecuteBodyRefs<'a>,
    root_value: Option<ValueInput<'a>>,
}

impl<'b, 'r: 'b, 'a: 'b> DynExecuteBase<'b> for ExecuteBodyBase<'r, 'a> {
    fn call(&mut self, _ctx: ExecuteContext<'b>) -> BoxFuture<'b, ExecutionResponse> {
        let root_value = self
            .root_value
            .take()
            .expect("NextExecute::run called once");
        let r = self.refs;
        Box::pin(execute_operation_body(
            r.schema,
            r.source,
            r.operation,
            r.root_type,
            r.fragments,
            r.variables,
            r.env,
            root_value,
            r.execution_id,
            r.has_field,
            r.has_field_callbacks,
            r.has_field_wrappers,
            r.field_mask,
            r.field_cb_mask,
        ))
    }
}

/// Execute a prepared operation's root selection set against `root_value`
/// using precomputed [`PhaseMasks`] (spec §6.2.1 `ExecuteQuery`, §6.2.2
/// `ExecuteMutation`, and `ExecuteSubscriptionEvent`).
#[expect(clippy::too_many_arguments)]
pub(crate) async fn execute_operation_with_phases<'a>(
    schema: &'a Schema,
    document: &'a ast::Document,
    source: Option<&'a str>,
    operation: &'a ast::OperationDefinition,
    fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    variables: &'a OrderedMap<String, Value>,
    env: &'a OperationEnv<'a>,
    root_value: ValueInput<'a>,
    active: InstrumentationPhases,
    execute_mask: u64,
    field_mask: u64,
    field_cb_mask: u64,
) -> ExecutionResponse {
    execute_operation_with_phases_outcome(
        schema,
        document,
        source,
        operation,
        fragments,
        variables,
        env,
        root_value,
        active,
        execute_mask,
        field_mask,
        field_cb_mask,
    )
    .await
    .into_response()
}

/// Execute a prepared operation with explicit [`ExecuteOutcome`] settlement so
/// callers with outer `RequestHooks` never re-check cancellation after
/// `on_execute_end` has committed (`spec/TimedExecute.tla`).
#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
pub(crate) async fn execute_operation_with_phases_outcome<'a>(
    schema: &'a Schema,
    document: &'a ast::Document,
    source: Option<&'a str>,
    operation: &'a ast::OperationDefinition,
    fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    variables: &'a OrderedMap<String, Value>,
    env: &'a OperationEnv<'a>,
    root_value: ValueInput<'a>,
    active: InstrumentationPhases,
    execute_mask: u64,
    field_mask: u64,
    field_cb_mask: u64,
) -> ExecuteOutcome {
    let root_type = schema
        .root_type(operation.operation_type)
        .expect("prepare_operation checked the root type");
    let has_execute = active.contains(InstrumentationPhases::EXECUTE);
    let has_field = active.contains(InstrumentationPhases::FIELD);
    let has_field_callbacks = has_field
        && has_any_field_callbacks(env.instrumentations, env.request_states, field_cb_mask);
    let has_field_wrappers =
        has_field && has_any_field_wrapper(env.instrumentations, env.request_states, field_mask);
    if !has_execute {
        let execution_id = if has_field {
            ExecutionId::next()
        } else {
            ExecutionId::NONE
        };
        return execute_operation_body_outcome(
            schema,
            source,
            operation,
            root_type,
            fragments,
            variables,
            env,
            root_value,
            execution_id,
            has_field,
            has_field_callbacks,
            has_field_wrappers,
            field_mask,
            field_cb_mask,
        )
        .await;
    }

    let cancellation = env.data.get::<Cancellation>();
    if let Some(cancel) = cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return ExecuteOutcome::TimedOut;
    }

    let execution_id = ExecutionId::next();
    let commit = ExecuteCommit::new();
    let mut guard = ExecuteHooksRange::new(
        ExecutionInfo {
            execution_id,
            schema,
            document,
            operation_name: env.operation_name,
            operation_type: operation.operation_type,
            operation,
            data: env.data,
            extensions: env.extensions,
            request_state: None,
            is_incremental_followup: false,
        },
        env.instrumentations,
        env.request_states,
        0,
        execute_mask,
    );
    let root_value = {
        let refs = ExecuteBodyRefs {
            schema,
            source,
            operation,
            root_type,
            fragments,
            variables,
            env,
            execution_id,
            has_field,
            has_field_callbacks,
            has_field_wrappers,
            field_mask,
            field_cb_mask,
        };
        let mut base_holder = ExecuteBodyBase {
            refs: &refs,
            root_value: Some(root_value),
        };
        {
            let wrapped_fut = {
                let mut inner_ctx = ExecuteContext {
                    info: guard.info,
                    variables,
                };
                let mut base_ref: &mut dyn DynExecuteBase<'_> = &mut base_holder;
                let mut fut_out = None;
                let mut i = next_slot_with_phase(
                    env.instrumentations,
                    env.request_states,
                    execute_mask,
                    0,
                    InstrumentationPhases::EXECUTE,
                );
                while i < env.instrumentations.len() {
                    guard.enter(i);
                    inner_ctx.info.request_state = env.request_states.get(i);
                    let next = NextExecute::new(
                        env.instrumentations,
                        env.request_states,
                        i + 1,
                        execute_mask,
                        base_ref,
                        &commit,
                    );
                    match env.instrumentations[i].wrap_execute(inner_ctx, next) {
                        ExecuteAction::Continue(returned_ctx, returned_next) => {
                            inner_ctx = returned_ctx;
                            base_ref = returned_next.into_base();
                        }
                        ExecuteAction::Respond(resp) => {
                            return commit.settle_outer_guard(
                                cancellation,
                                guard,
                                ExecuteOutcome::Committed(resp),
                            );
                        }
                        ExecuteAction::Future(fut) => {
                            fut_out = Some(fut);
                            break;
                        }
                    }
                    // `wrap_execute` may have crossed the deadline: start
                    // neither the next layer nor the body.
                    if commit.abort_if_cancelled(cancellation) {
                        return commit.settle_outer_guard(
                            cancellation,
                            guard,
                            ExecuteOutcome::TimedOut,
                        );
                    }
                    i = next_slot_with_phase(
                        env.instrumentations,
                        env.request_states,
                        execute_mask,
                        i + 1,
                        InstrumentationPhases::EXECUTE,
                    );
                }
                fut_out
            };
            if let Some(fut) = wrapped_fut {
                let resp = fut.await;
                return commit.settle_outer_guard(
                    cancellation,
                    guard,
                    ExecuteOutcome::Committed(resp),
                );
            }
        }
        base_holder
            .root_value
            .take()
            .expect("base not consumed when all wrappers continued")
    };

    let outcome = execute_operation_body_outcome(
        schema,
        source,
        operation,
        root_type,
        fragments,
        variables,
        env,
        root_value,
        execution_id,
        has_field,
        has_field_callbacks,
        has_field_wrappers,
        field_mask,
        field_cb_mask,
    )
    .await;
    commit.settle_outer_guard(cancellation, guard, outcome)
}

#[expect(clippy::too_many_arguments)]
pub(crate) async fn execute_operation_body<'a>(
    schema: &'a Schema,
    source: Option<&'a str>,
    operation: &'a ast::OperationDefinition,
    root_type: &'a ObjectType,
    fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    variables: &'a OrderedMap<String, Value>,
    env: &'a OperationEnv<'a>,
    root_value: ValueInput<'a>,
    execution_id: ExecutionId,
    has_field_hooks: bool,
    has_field_callbacks: bool,
    has_field_wrappers: bool,
    field_mask: u64,
    field_cb_mask: u64,
) -> ExecutionResponse {
    execute_operation_body_outcome(
        schema,
        source,
        operation,
        root_type,
        fragments,
        variables,
        env,
        root_value,
        execution_id,
        has_field_hooks,
        has_field_callbacks,
        has_field_wrappers,
        field_mask,
        field_cb_mask,
    )
    .await
    .into_response()
}

#[expect(clippy::too_many_arguments)]
pub(crate) async fn execute_operation_body_outcome<'a>(
    schema: &'a Schema,
    source: Option<&'a str>,
    operation: &'a ast::OperationDefinition,
    root_type: &'a ObjectType,
    fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    variables: &'a OrderedMap<String, Value>,
    env: &'a OperationEnv<'a>,
    root_value: ValueInput<'a>,
    execution_id: ExecutionId,
    has_field_hooks: bool,
    has_field_callbacks: bool,
    has_field_wrappers: bool,
    field_mask: u64,
    field_cb_mask: u64,
) -> ExecuteOutcome {
    let ctx = ExecCtx {
        schema,
        source,
        operation,
        fragments,
        variables,
        data: env.data,
        root_field_local: env.root_field_local,
        extensions: env.extensions,
        request_resolvers: env.resolvers,
        instrumentations: env.instrumentations,
        request_states: env.request_states,
        field_mask,
        field_cb_mask,
        has_field_hooks,
        has_field_callbacks,
        has_field_wrappers,
        execution_id,
        errors: ErrorSink::new(source),
        response_headers: ResponseHeaderSink::with_execution_id(execution_id),
        cancellation: env.data.get::<Cancellation>(),
    };

    if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return ExecuteOutcome::TimedOut;
    }

    // Execute the root selection set (serial for mutations, concurrent otherwise).
    let serial = operation.operation_type == ast::OperationType::Mutation;
    let data_result = {
        let step = if has_field_hooks {
            let mut path_buf = ActivePathBuf::with_capacity(8);
            let mut path = ExecPath::Active(&mut path_buf);
            execute_selection_set_step(
                &ctx,
                root_type,
                root_value,
                &[&operation.selection_set],
                &mut path,
                env.local_context,
                serial,
            )
        } else {
            let mut path = ExecPath::Lazy(PathNode::Root);
            execute_selection_set_step(
                &ctx,
                root_type,
                root_value,
                &[&operation.selection_set],
                &mut path,
                env.local_context,
                serial,
            )
        };

        match step {
            StepResult::Ready(res) => res,
            StepResult::Pending(exec_fut) => {
                if let Some(dispatcher) = env.dispatcher {
                    DispatchDriver::new(exec_fut, Arc::clone(dispatcher))
                        .with_cancellation(ctx.cancellation.cloned())
                        .await
                } else {
                    exec_fut.await
                }
            }
        }
    };

    if let Some(cancel) = ctx.cancellation
        && cancel.is_cancelled()
    {
        cancel.trigger();
        return ExecuteOutcome::TimedOut;
    }

    let data = match data_result {
        Ok(val) => Some(val),
        Err(NullBubble) => Some(Value::Null),
    };

    let errors = ctx.errors.into_errors();

    ExecuteOutcome::Committed(ExecutionResponse {
        data,
        errors,
        extensions: OrderedMap::new(),
        incremental: None,
        headers: ctx.response_headers.into_headers(),
    })
}

fn select_operation<'a>(
    operations: &[(usize, &'a ast::OperationDefinition)],
    operation_name: Option<&str>,
) -> Result<(usize, &'a ast::OperationDefinition), Box<GraphQLError>> {
    match operation_name {
        None => match operations.len() {
            0 => Err(Box::new(GraphQLError::new("Must provide an operation."))),
            1 => Ok(operations[0]),
            _ => Err(Box::new(GraphQLError::new(
                "Must provide operation name if query contains multiple operations.",
            ))),
        },
        Some(name) => operations
            .iter()
            .copied()
            .find(|(_, op)| op.name.as_ref().is_some_and(|n| n.as_str() == name))
            .ok_or_else(|| {
                Box::new(GraphQLError::new(format!(
                    "Unknown operation named \"{name}\"."
                )))
            }),
    }
}

#[cfg(test)]
mod tests {
    use super::request::ResolvedInstrumentations;
    use super::*;
    use crate::instrumentation::OwnedInstrumentations;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct TaggedHook {
        tag: &'static str,
        phases: InstrumentationPhases,
        panic_on_start: bool,
        cancelled: AtomicUsize,
    }

    impl TaggedHook {
        fn new(tag: &'static str) -> Arc<Self> {
            Arc::new(Self {
                tag,
                phases: InstrumentationPhases::VALIDATE,
                panic_on_start: false,
                cancelled: AtomicUsize::new(0),
            })
        }

        fn req(tag: &'static str, panic_on_start: bool) -> Arc<Self> {
            Arc::new(Self {
                tag,
                phases: InstrumentationPhases::REQUEST,
                panic_on_start,
                cancelled: AtomicUsize::new(0),
            })
        }
    }

    impl Instrumentation for TaggedHook {
        fn phases(&self) -> InstrumentationPhases {
            self.phases
        }

        fn on_request_start(&self, _ctx: &mut crate::RequestContext<'_>) -> crate::RequestAction {
            assert!(
                !self.panic_on_start,
                "boom in on_request_start ({})",
                self.tag
            );
            crate::RequestAction::Continue
        }

        fn on_request_cancelled(&self, _ctx: &crate::RequestEndContext<'_>) {
            self.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn hook_tags(
        slice: &[Arc<dyn Instrumentation>],
        known: &[&Arc<TaggedHook>],
    ) -> Vec<&'static str> {
        slice
            .iter()
            .map(|inst| {
                known
                    .iter()
                    .find(|k| Arc::as_ptr(k).cast::<()>() == Arc::as_ptr(inst).cast::<()>())
                    .expect("known hook")
                    .tag
            })
            .collect()
    }

    /// Pins every one of the 24 `(InstrumentationStoragePhase,
    /// InstrumentationStorageEvent)` pairs of [`storage_transition`] against
    /// `StorageTransition(p, ev)` in
    /// `crates/artemis-core/spec/RequestInstrumentations.tla`, and executes
    /// each pair on a real [`ExecutionRequest`] to verify that actual storage
    /// phase and canonical `[shared..., owned...]` order agree with the table.
    #[test]
    #[expect(clippy::too_many_lines)]
    fn storage_transition_agrees_with_spec_on_every_pair() {
        use InstrumentationStorageAction as A;
        use InstrumentationStorageEvent as E;
        use InstrumentationStoragePhase as P;

        let table: &[(P, E, P, A)] = &[
            (P::Empty, E::WithOwned, P::OwnedOnly, A::PushOwned),
            (
                P::SharedOnly,
                E::WithOwned,
                P::OwnedOnly,
                A::MergeSharedBeforeOwnedThenPush,
            ),
            (P::OwnedOnly, E::WithOwned, P::OwnedOnly, A::PushOwned),
            (
                P::Split,
                E::WithOwned,
                P::OwnedOnly,
                A::MergeSharedBeforeOwnedThenPush,
            ),
            (
                P::Empty,
                E::WithSharedNonEmpty,
                P::SharedOnly,
                A::StoreShared,
            ),
            (
                P::SharedOnly,
                E::WithSharedNonEmpty,
                P::OwnedOnly,
                A::MergeSharedBeforeOwnedThenExtend,
            ),
            (
                P::OwnedOnly,
                E::WithSharedNonEmpty,
                P::OwnedOnly,
                A::ExtendOwnedWithShared,
            ),
            (
                P::Split,
                E::WithSharedNonEmpty,
                P::OwnedOnly,
                A::MergeSharedBeforeOwnedThenExtend,
            ),
            (P::Empty, E::WithSharedEmpty, P::Empty, A::Noop),
            (P::SharedOnly, E::WithSharedEmpty, P::SharedOnly, A::Noop),
            (P::OwnedOnly, E::WithSharedEmpty, P::OwnedOnly, A::Noop),
            (P::Split, E::WithSharedEmpty, P::Split, A::Noop),
            (P::Empty, E::Normalize, P::Empty, A::Noop),
            (P::SharedOnly, E::Normalize, P::SharedOnly, A::Noop),
            (P::OwnedOnly, E::Normalize, P::OwnedOnly, A::Noop),
            (
                P::Split,
                E::Normalize,
                P::OwnedOnly,
                A::MergeSharedBeforeOwned,
            ),
            (P::Empty, E::ResolveRef, P::Empty, A::BorrowEmpty),
            (P::SharedOnly, E::ResolveRef, P::SharedOnly, A::BorrowShared),
            (P::OwnedOnly, E::ResolveRef, P::OwnedOnly, A::BorrowOwned),
            (P::Split, E::ResolveRef, P::Split, A::MaterializeSplit),
            (P::Empty, E::TakeOwned, P::Empty, A::TakeEmpty),
            (P::SharedOnly, E::TakeOwned, P::Empty, A::TakeShared),
            (P::OwnedOnly, E::TakeOwned, P::Empty, A::TakeOwnedVec),
            (P::Split, E::TakeOwned, P::Empty, A::TakeMergedSplit),
        ];

        assert_eq!(table.len(), 24, "4 phases x 6 events");

        let s = TaggedHook::new("S");
        let o = TaggedHook::new("O");
        let x = TaggedHook::new("X");
        let known = [&s, &o, &x];

        let make_phase = |phase: P| -> (ExecutionRequest, Vec<&'static str>) {
            let mut req = ExecutionRequest::new("{ a }");
            let tags = match phase {
                P::Empty => vec![],
                P::SharedOnly => {
                    req = req.shared_instrumentations(Arc::from([
                        s.clone() as Arc<dyn Instrumentation>
                    ]));
                    vec!["S"]
                }
                P::OwnedOnly => {
                    req.instrumentations.push(o.clone());
                    vec!["O"]
                }
                P::Split => {
                    req = req.shared_instrumentations(Arc::from([
                        s.clone() as Arc<dyn Instrumentation>
                    ]));
                    req.instrumentations.push(o.clone());
                    vec!["S", "O"]
                }
            };
            assert_eq!(req.storage_phase(), phase);
            (req, tags)
        };

        for &(phase, event, expected_next, expected_action) in table {
            assert_eq!(
                storage_transition(phase, event),
                (expected_next, expected_action),
                "table mismatch for ({phase:?}, {event:?})"
            );

            let (mut req, mut expected_tags) = make_phase(phase);
            match event {
                E::WithOwned => {
                    req = req.instrumentation(x.clone());
                    expected_tags.push("X");
                    assert_eq!(req.storage_phase(), expected_next);
                    assert_eq!(
                        hook_tags(req.resolve_instrumentations().as_slice(), &known),
                        expected_tags
                    );
                }
                E::WithSharedNonEmpty => {
                    req = req.shared_instrumentations(Arc::from([
                        x.clone() as Arc<dyn Instrumentation>
                    ]));
                    expected_tags.push("X");
                    assert_eq!(req.storage_phase(), expected_next);
                    assert_eq!(
                        hook_tags(req.resolve_instrumentations().as_slice(), &known),
                        expected_tags
                    );
                }
                E::WithSharedEmpty => {
                    req = req.shared_instrumentations(Arc::from([]));
                    assert_eq!(req.storage_phase(), expected_next);
                    assert_eq!(
                        hook_tags(req.resolve_instrumentations().as_slice(), &known),
                        expected_tags
                    );
                }
                E::Normalize => {
                    let slice = req.normalize_instrumentations();
                    assert_eq!(hook_tags(slice, &known), expected_tags);
                    assert_eq!(req.storage_phase(), expected_next);
                }
                E::ResolveRef => {
                    let resolved = req.resolve_instrumentations();
                    assert_eq!(
                        matches!(resolved, ResolvedInstrumentations::Merged(_)),
                        phase == P::Split
                    );
                    assert_eq!(hook_tags(resolved.as_slice(), &known), expected_tags);
                    assert_eq!(req.storage_phase(), expected_next);
                }
                E::TakeOwned => {
                    let taken = req.take_owned_instrumentations();
                    assert_eq!(
                        matches!(taken, OwnedInstrumentations::Shared(_)),
                        phase == P::SharedOnly
                    );
                    assert_eq!(hook_tags(taken.as_slice(), &known), expected_tags);
                    assert_eq!(req.storage_phase(), expected_next);
                }
            }
        }
    }

    /// Bug 4 (`StoragePreservedOnUnwind`): a panic unwinding out of
    /// `on_request_start` inside `start_request_mut` must leave `request`'s
    /// instrumentations intact (and cancel any outer hooks that already started).
    #[test]
    fn start_request_mut_preserves_instrumentations_on_unwind() {
        let schema = crate::SchemaBuilder::new()
            .add_sdl("type Query { a: String }")
            .build()
            .unwrap();

        // Case 1: SharedOnly storage
        let h1 = TaggedHook::req("S1", false);
        let h2 = TaggedHook::req("S2", true);
        let mut req_shared = ExecutionRequest::new("{ a }").shared_instrumentations(Arc::from([
            h1.clone() as Arc<dyn Instrumentation>,
            h2.clone() as Arc<dyn Instrumentation>,
        ]));
        let masks = PhaseMasks::from_slice(req_shared.normalize_instrumentations());
        let mut states = RequestStates::EMPTY;
        let res = catch_unwind(AssertUnwindSafe(|| {
            let _ = start_request_mut(&schema, &mut req_shared, &mut states, masks.request);
        }));
        assert!(res.is_err(), "expected panic from S2");
        assert_eq!(h1.cancelled.load(Ordering::SeqCst), 1);
        assert_eq!(
            req_shared.storage_phase(),
            InstrumentationStoragePhase::SharedOnly
        );
        assert_eq!(req_shared.effective_instrumentations().len(), 2);

        // Case 2: Split storage normalized before start_request_mut
        let s1 = TaggedHook::req("S", false);
        let o1 = TaggedHook::req("O", true);
        let mut req_split = ExecutionRequest::new("{ a }")
            .shared_instrumentations(Arc::from([s1.clone() as Arc<dyn Instrumentation>]));
        req_split.instrumentations.push(o1.clone());
        let masks2 = PhaseMasks::from_slice(req_split.normalize_instrumentations());
        let mut states2 = RequestStates::EMPTY;
        let res2 = catch_unwind(AssertUnwindSafe(|| {
            let _ = start_request_mut(&schema, &mut req_split, &mut states2, masks2.request);
        }));
        assert!(res2.is_err(), "expected panic from O");
        assert_eq!(s1.cancelled.load(Ordering::SeqCst), 1);
        assert_eq!(
            req_split.storage_phase(),
            InstrumentationStoragePhase::OwnedOnly
        );
        assert_eq!(req_split.effective_instrumentations().len(), 2);
    }
}
