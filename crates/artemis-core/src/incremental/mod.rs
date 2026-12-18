//! Incremental delivery: `@defer` and `@stream`.
//!
//! With [`SchemaBuilder::incremental_delivery`](crate::SchemaBuilder::incremental_delivery)
//! enabled, the schema defines the two directives of the GraphQL incremental
//! delivery RFC and [`execute_incremental`] (or [`crate::subscribe`], for a
//! query or mutation) answers an operation using them with a
//! [`ResponseStream`]: the initial result, then one payload per batch of
//! deferred fragments and streamed items that completed.
//!
//! ```
//! use artemis_core::{ExecutionRequest, SchemaBuilder, Value, execute_incremental};
//!
//! let schema = SchemaBuilder::new()
//!     .add_sdl("type Query { fast: String! slow: String! }")
//!     .incremental_delivery(true)
//!     .sync_resolver("Query", "fast", |_| Ok(Value::from("now")))
//!     .sync_resolver("Query", "slow", |_| Ok(Value::from("later")))
//!     .build()
//!     .unwrap();
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! rt.block_on(async {
//!     let request = ExecutionRequest::new("{ fast ... @defer(label: \"d\") { slow } }");
//!     let mut stream = execute_incremental(&schema, request).await.unwrap();
//!     let first = stream.next().await.unwrap();
//!     assert_eq!(
//!         first.to_json_string(),
//!         r#"{"data":{"fast":"now"},"pending":[{"id":"0","path":[],"label":"d"}],"hasNext":true}"#
//!     );
//!     let second = stream.next().await.unwrap();
//!     assert_eq!(
//!         second.to_json_string(),
//!         r#"{"incremental":[{"id":"0","data":{"slow":"later"}}],"completed":[{"id":"0"}],"hasNext":false}"#
//!     );
//!     assert!(stream.next().await.is_none());
//! });
//! ```
//!
//! # The format
//!
//! Payloads follow the current incremental delivery format
//! (`pending` / `incremental` / `completed` / `hasNext`, as implemented by
//! graphql-js 17); see [`IncrementalParts`] and the [`wire`] module, the
//! only place that knows the format.
//!
//! # Execution model
//!
//! - **Opt-in, zero cost when unused.** Without the option, `@defer` and
//!   `@stream` do not exist and validation rejects them as unknown. With it,
//!   an operation whose directives are all disabled (`if: false`) or
//!   absent executes on the ordinary executor and its response is
//!   byte-identical to [`crate::execute`]'s.
//! - **[`crate::execute`] ignores the directives**: it returns the complete,
//!   merged result in one response (what a client that cannot receive a
//!   stream gets). So do subscriptions, whose events never defer or stream
//!   (validation only allows the directives there with an `if` that can be
//!   `false`, or under a selection that `@skip` / `@include` can skip, as
//!   graphql-js 17 does).
//! - **Deferred work starts once announced.** A deferred fragment's fields
//!   run only after the payload announcing it (`pending`) was produced, so
//!   they never delay the initial result; a fragment nested in a deferred
//!   fragment waits for its parent. Fields shared by deferred and
//!   non-deferred selections execute once, with the earliest selection
//!   (deduplication); fields shared by several deferred fragments execute
//!   once and are delivered once.
//! - **Errors** stay inside the unit that raised them: a null bubbling out
//!   of a deferred fragment's fields stops at the fragment (its `completed`
//!   entry carries the errors and it delivers no data); a non-null streamed
//!   item that errors ends the stream the same way.
//! - **Cancellation.** Work whose place in the response disappeared (a null
//!   bubbled above it, its parent fragment failed) is dropped as soon as
//!   that is known, with its async item streams; dropping the
//!   [`ResponseStream`] drops everything still pending.
//! - **Each initial result, deferred grouped field set and streamed item
//!   batch is one execution** for [`crate::Instrumentation`]: its own
//!   [`crate::ExecutionId`], execute hooks (start, then exactly one of end or
//!   cancelled), field hooks and errors. The request's
//!   [`crate::BatchDispatcher`] drives all of them: loads queued by
//!   concurrently running deferred fragments batch together.

mod exec;
mod lifecycle;
pub mod list_stream;
mod plan;
mod publisher;
pub mod wire;

use std::ops::Deref;
use std::sync::atomic::AtomicUsize;

use artemis_parser as ast;

pub use list_stream::{
    AsyncListStreamer, ItemStream, ListStreamFuture, ListStreamResolver, SyncListStreamer,
    item_stream, scoped_item_stream,
};
pub use wire::{CompletedResult, IncrementalParts, IncrementalResult, PendingResult};

pub(crate) use plan::Analysis;

use crate::error::GraphQLError;
use crate::executor::{
    EMPTY_REQUEST_STATES, ExecuteOutcome, ExecutionRequest, ExecutionResponse, OperationEnv,
    ParsedDoc, TimedExecuteTracker, ValueInput, execute_operation_body_outcome,
    execute_operation_with_phases_outcome, has_any_field_callbacks, has_any_field_wrapper,
    index_fragments, parse_query_uninstrumented, parse_request, prepare_operation,
};
use crate::instrumentation::{
    ExecutionId, InstrumentationPhases, OwnedRequestHooks, PhaseMasks, RequestHooks, RequestStates,
    start_request_mut,
};
use crate::map::OrderedMap;
use crate::resolver::BoxFuture;
use crate::subscription::{ResponseStream, StreamResult};
use crate::timeout::{
    CancelGuard, CancelHandoff, Cancellation, TimeoutBudget, TimeoutFuture, Timer,
    request_timeout_response, resolve_timeout,
};
use crate::types::Schema;
use crate::value::Value;
use exec::OpCtx;
pub(crate) use publisher::StreamTimeout;
use publisher::{Emitter, IncrementalStream, publish};

/// The request error [`execute_incremental`] returns for a subscription.
pub const INCREMENTAL_NOT_FOR_SUBSCRIPTIONS_MESSAGE: &str = "The operation is a subscription: execute \
     it with `subscribe`, which streams one response per event.";

/// Parse, validate and execute a query or mutation with incremental
/// delivery (see the [module docs](self)).
///
/// - With an active `@defer` or `@stream`, the stream yields the initial
///   result (`hasNext: true`, `pending` announcing the deferred fragments
///   and streams) and then one subsequent payload per batch of results,
///   the last with `hasNext: false`.
/// - Otherwise (the schema does not enable incremental delivery, no
///   directive is present, or every one is disabled with `if: false`), the
///   stream yields the single complete response, exactly as
///   [`crate::execute`] would produce it.
/// - A request error (parse, validation, operation selection, variable
///   coercion, a subscription operation) is `Err`, with a response without
///   `data`.
///
/// The stream follows the [`ResponseStream`] contract: payloads are
/// produced as the consumer polls, a slow consumer is never buffered for,
/// and dropping the stream (or [`ResponseStream::close`]) cancels
/// everything still pending at once.
///
/// `schema` is `&Schema` (the stream borrows it) or a shared handle such as
/// `Arc<Schema>` (the stream is `'static`).
#[allow(clippy::result_large_err, clippy::too_many_lines)]
pub async fn execute_incremental<'s, S>(schema: S, request: ExecutionRequest) -> StreamResult<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    if let Some(budget) = resolve_timeout(request.deadline, request.timeout) {
        return execute_incremental_timed(schema, request, budget).await;
    }
    execute_incremental_inner(schema, request, None, None).await
}

#[cold]
#[inline(never)]
#[allow(clippy::result_large_err)]
fn execute_incremental_timed<'s, S>(
    schema: S,
    mut request: ExecutionRequest,
    budget: TimeoutBudget,
) -> BoxFuture<'s, StreamResult<'s>>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    Box::pin(async move {
        if budget.is_expired() {
            return Err(request_timeout_response());
        }
        let timer = request.timer.take();
        let (cancel_guard, cancellation) = CancelGuard::new(Some(budget.deadline));
        request.data.insert(cancellation);
        let setup_timer = timer.clone();
        // Hand the owning `CancelSlot` to `TimeoutFuture` so timeout, drop, or
        // unwind cancels BEFORE dropping `setup` (resolvers & `RequestHooks`),
        // while `cancel_handoff` lets the incremental branch claim the guard
        // for `StreamTimeout` without disarming it.
        let (cancel_slot, cancel_handoff) = cancel_guard.into_slot();
        let setup =
            execute_incremental_inner(schema, request, Some((budget, timer)), Some(cancel_handoff));
        TimeoutFuture::with_cancel_slot(setup, budget, setup_timer, cancel_slot)
            .await
            .unwrap_or_else(|_| Err(request_timeout_response()))
    })
}

#[allow(clippy::result_large_err, clippy::too_many_lines)]
async fn execute_incremental_inner<'s, S>(
    schema: S,
    mut request: ExecutionRequest,
    stream_timeout: Option<(TimeoutBudget, Option<std::sync::Arc<dyn Timer>>)>,
    cancel_handoff: Option<CancelHandoff>,
) -> StreamResult<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    let masks = if request.has_instrumentations() {
        PhaseMasks::from_slice(request.normalize_instrumentations())
    } else {
        PhaseMasks::EMPTY
    };
    if masks.active.intersects(
        InstrumentationPhases::REQUEST
            .union(InstrumentationPhases::EXECUTE)
            .union(InstrumentationPhases::FIELD),
    ) {
        return Box::pin(execute_incremental_instrumented(
            schema,
            request,
            masks,
            stream_timeout,
            cancel_handoff,
        ))
        .await;
    }

    let mut tracker = TimedExecuteTracker::new_parsing(request.data.get::<Cancellation>());
    if tracker.abort_if_cancelled(&mut None) {
        return Err(request_timeout_response());
    }
    let parse_res = if masks.active.contains(InstrumentationPhases::PARSE) {
        parse_request(&schema, &request, &EMPTY_REQUEST_STATES, masks)
    } else {
        parse_query_uninstrumented(&request.query, request.parse_options)
            .map(|doc| (ParsedDoc::Owned(doc), None))
    };
    let (document, validated_by) = tracker.on_parse_result(parse_res, &mut None)?;
    let prepared = tracker.on_prepare_result(
        prepare_operation(
            &schema,
            &document,
            document.as_arc(),
            Some(&request.query),
            &request,
            validated_by,
            &EMPTY_REQUEST_STATES,
            masks,
        ),
        &mut None,
    )?;
    if prepared.operation.operation_type == ast::OperationType::Subscription {
        return Err(tracker.finish_request_error(
            ExecutionResponse::from_errors(vec![GraphQLError::new(
                INCREMENTAL_NOT_FOR_SUBSCRIPTIONS_MESSAGE,
            )]),
            &mut None,
        ));
    }
    if let Some(analysis) = analyse(&schema, &prepared, &request.data) {
        tracker.handoff_stream(&mut None);
        let index = prepared.index;
        let variables = prepared.variables;
        let timeout = stream_timeout.and_then(|(budget, timer)| {
            cancel_handoff
                .and_then(CancelHandoff::take)
                .map(|cancel| StreamTimeout::new(budget, timer, cancel))
        });
        return Ok(response_stream(
            schema,
            request,
            document,
            index,
            variables,
            analysis,
            RequestStates::EMPTY,
            PhaseMasks::EMPTY,
            0,
            timeout,
        ));
    }
    tracker.enter_execute();
    let root_type = schema
        .root_type(prepared.operation.operation_type)
        .expect("prepare_operation checked the root type");
    let env = OperationEnv::uninstrumented(&request);
    let outcome = execute_operation_body_outcome(
        &schema,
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
    let response = tracker.settle_execute(outcome, None)?;
    if response.data.is_some() {
        Ok(ResponseStream::once(response))
    } else {
        Err(response)
    }
}

#[cold]
#[inline(never)]
#[allow(clippy::result_large_err, clippy::too_many_lines)]
async fn execute_incremental_instrumented<'s, S>(
    schema: S,
    mut request: ExecutionRequest,
    masks: PhaseMasks,
    stream_timeout: Option<(TimeoutBudget, Option<std::sync::Arc<dyn Timer>>)>,
    cancel_handoff: Option<CancelHandoff>,
) -> StreamResult<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    enum Branch {
        Incremental {
            document: ParsedDoc,
            index: usize,
            variables: OrderedMap<String, Value>,
            analysis: Analysis,
        },
        Single(ExecutionResponse),
        Error(ExecutionResponse),
    }

    let has_request = masks.active.contains(InstrumentationPhases::REQUEST);
    let mut states = RequestStates::EMPTY;
    let started = if has_request {
        match start_request_mut(&schema, &mut request, &mut states, masks.request) {
            Ok(started) => started,
            Err(response) => {
                return if response.data.is_some() {
                    Ok(ResponseStream::once(response))
                } else {
                    Err(response)
                };
            }
        }
    } else {
        0
    };
    let effective_masks = if has_request {
        masks.filter_by_states(request.effective_instrumentations(), &states)
    } else {
        masks
    };
    let has_active_request = has_request
        && effective_masks
            .active
            .contains(InstrumentationPhases::REQUEST);

    let branch = {
        let mut request_hooks = has_active_request.then(|| {
            RequestHooks::new(
                &schema,
                &request.data,
                &request.extensions,
                request.effective_instrumentations(),
                &states,
                effective_masks.request,
                started,
            )
        });
        let mut tracker = TimedExecuteTracker::new_parsing(request.data.get::<Cancellation>());

        if tracker.abort_if_cancelled(&mut request_hooks) {
            Branch::Error(request_timeout_response())
        } else {
            match tracker.on_parse_result(
                parse_request(&schema, &request, &states, effective_masks),
                &mut request_hooks,
            ) {
                Err(response) => Branch::Error(response),
                Ok((document, validated_by)) => {
                    enum PrepStep {
                        Error(ExecutionResponse),
                        Incremental(usize, OrderedMap<String, Value>, Analysis),
                        Single(ExecuteOutcome),
                    }
                    let step = match tracker.on_prepare_result(
                        prepare_operation(
                            &schema,
                            &document,
                            document.as_arc(),
                            Some(&request.query),
                            &request,
                            validated_by,
                            &states,
                            effective_masks,
                        ),
                        &mut request_hooks,
                    ) {
                        Err(response) => PrepStep::Error(response),
                        Ok(prepared) => {
                            if prepared.operation.operation_type == ast::OperationType::Subscription
                            {
                                PrepStep::Error(tracker.finish_request_error(
                                    ExecutionResponse::from_errors(vec![GraphQLError::new(
                                        INCREMENTAL_NOT_FOR_SUBSCRIPTIONS_MESSAGE,
                                    )]),
                                    &mut request_hooks,
                                ))
                            } else if let Some(analysis) =
                                analyse(&schema, &prepared, &request.data)
                            {
                                tracker.handoff_stream(&mut request_hooks);
                                PrepStep::Incremental(prepared.index, prepared.variables, analysis)
                            } else {
                                tracker.enter_execute();
                                let env = OperationEnv {
                                    data: &request.data,
                                    local_context: &request.local_context,
                                    root_field_local: None,
                                    extensions: &request.extensions,
                                    resolvers: request.resolvers.as_deref(),
                                    dispatcher: request.dispatcher.as_ref(),
                                    instrumentations: if effective_masks.active.is_empty() {
                                        &[]
                                    } else {
                                        request.effective_instrumentations()
                                    },
                                    request_states: &states,
                                    operation_name: request.operation_name.as_deref(),
                                };
                                let outcome = execute_operation_with_phases_outcome(
                                    &schema,
                                    &document,
                                    Some(&request.query),
                                    prepared.operation,
                                    &prepared.fragments,
                                    &prepared.variables,
                                    &env,
                                    ValueInput::Borrowed(&request.root_value),
                                    effective_masks.active,
                                    effective_masks.execute,
                                    effective_masks.field,
                                    effective_masks.field_callbacks,
                                )
                                .await;
                                PrepStep::Single(outcome)
                            }
                        }
                    };
                    match step {
                        PrepStep::Error(response) => Branch::Error(response),
                        PrepStep::Incremental(index, variables, analysis) => Branch::Incremental {
                            document,
                            index,
                            variables,
                            analysis,
                        },
                        PrepStep::Single(outcome) => {
                            match tracker.settle_execute(outcome, request_hooks) {
                                Ok(response) => Branch::Single(response),
                                Err(timeout_response) => Branch::Error(timeout_response),
                            }
                        }
                    }
                }
            }
        }
    };

    match branch {
        Branch::Incremental {
            document,
            index,
            variables,
            analysis,
        } => {
            let timeout = stream_timeout.and_then(|(budget, timer)| {
                cancel_handoff
                    .and_then(CancelHandoff::take)
                    .map(|cancel| StreamTimeout::new(budget, timer, cancel))
            });
            Ok(response_stream(
                schema,
                request,
                document,
                index,
                variables,
                analysis,
                states,
                effective_masks,
                if has_active_request { started } else { 0 },
                timeout,
            ))
        }
        Branch::Single(response) => {
            if response.data.is_some() {
                Ok(ResponseStream::once(response))
            } else {
                Err(response)
            }
        }
        Branch::Error(response) => Err(response),
    }
}

/// The analysis of a prepared query or mutation if it executes
/// incrementally (the schema enables it and a directive is active).
pub(crate) fn analyse(
    schema: &Schema,
    prepared: &crate::executor::PreparedOperation<'_>,
    data: &crate::resolver::RequestData,
) -> Option<Analysis> {
    let forced = data
        .get::<__private::IncrementalPathProbe>()
        .is_some_and(|p| p.force_general);
    if !schema.supports_incremental_delivery()
        || (prepared.saw_incremental == Some(false) && !forced)
    {
        return None;
    }
    let analysis = Analysis::of(prepared.operation, &prepared.fragments, &prepared.variables);
    analysis.active.then_some(analysis)
}

/// The response stream of an operation that executes incrementally.
///
/// `analysis` ran on `document` (it identifies nodes by address, which do
/// not move with the document: they live in its heap-allocated vectors).
#[allow(clippy::too_many_arguments)]
pub(crate) fn response_stream<'s, S>(
    schema: S,
    mut request: ExecutionRequest,
    document: ParsedDoc,
    index: usize,
    variables: OrderedMap<String, Value>,
    analysis: Analysis,
    states: RequestStates,
    masks: PhaseMasks,
    started: usize,
    timeout: Option<StreamTimeout>,
) -> ResponseStream<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    let emitter = Emitter::new();
    let out = emitter.clone();
    let owned_instrumentations = request.take_owned_instrumentations();
    let ExecutionRequest {
        query,
        operation_name,
        root_value,
        data,
        local_context,
        extensions,
        resolvers,
        dispatcher,
        ..
    } = request;
    // Construct the owned request-lifecycle guard *before* `async move` so
    // even dropping the `ResponseStream` before its first poll runs
    // `on_request_cancelled`.
    let owned_hooks = OwnedRequestHooks::new(
        schema,
        data,
        extensions,
        owned_instrumentations,
        states,
        masks.request,
        started,
    );
    let publisher = Box::pin(async move {
        let final_payload = {
            let ast::Definition::Operation(operation) = &document.definitions[index] else {
                unreachable!("prepare_operation selected an operation definition");
            };
            let fragments = index_fragments(&document);
            let probe = owned_hooks.data().get::<__private::IncrementalPathProbe>();
            let raw_insts = owned_hooks.instrumentations();
            let has_execute = masks.active.contains(InstrumentationPhases::EXECUTE);
            let has_field_hooks = masks.active.contains(InstrumentationPhases::FIELD);
            let execute_instrumentations: &[_] = if has_execute { raw_insts } else { &[] };
            let field_instrumentations: &[_] = if has_field_hooks { raw_insts } else { &[] };
            let has_field_callbacks = has_field_hooks
                && has_any_field_callbacks(
                    field_instrumentations,
                    owned_hooks.states(),
                    masks.field_callbacks,
                );
            let has_field_wrappers = has_field_hooks
                && has_any_field_wrapper(field_instrumentations, owned_hooks.states(), masks.field);
            let op = OpCtx {
                schema: owned_hooks.schema(),
                source: Some(&query),
                document: &document,
                operation,
                fragments: &fragments,
                variables: &variables,
                data: owned_hooks.data(),
                local_context: &local_context,
                extensions: owned_hooks.extensions(),
                resolvers: resolvers.as_deref(),
                execute_instrumentations,
                field_instrumentations,
                execute_mask: masks.execute,
                field_mask: masks.field,
                field_cb_mask: masks.field_callbacks,
                request_states: owned_hooks.states(),
                has_field_hooks,
                has_field_callbacks,
                has_field_wrappers,
                operation_name: operation_name.as_deref(),
                analysis: &analysis,
                next_key: AtomicUsize::new(0),
                general: probe.is_some_and(|p| p.force_general),
                probe,
            };
            publish(&op, &root_value, dispatcher, &out).await
        };
        if let Some(cancel) = owned_hooks.data().get::<Cancellation>()
            && cancel.is_cancelled()
        {
            cancel.trigger();
            return;
        }
        let Some(final_payload) = final_payload else {
            return;
        };
        // Close request hooks before transitioning to `Completed` and handing
        // over the terminal payload synchronously (no `YieldOnce`): if an
        // `on_request_end` hook panics, `IncrementalStream::drop` observes the
        // non-terminal phase and transitions it cleanly to `Failed`; otherwise
        // `IncrementalStream::poll_next` completes the publisher future and
        // yields the terminal payload in the same poll.
        owned_hooks.finish(None);
        out.finish_with(final_payload);
    });
    ResponseStream::new(IncrementalStream::new(publisher, emitter, timeout))
}

/// Test support for checking the incremental fast paths against the general
/// incremental executor. Not part of the public API: no stability
/// guarantees.
#[doc(hidden)]
pub mod __private {
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A fast path of the incremental executor that bypasses the general
    /// one (see `tests/incremental_equivalence.rs`).
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    #[repr(usize)]
    pub enum FastPath {
        /// A list's items completed with a `CompiledItemPlan` (initial items
        /// of a non-spine list, or a non-spine stream batch).
        CompiledItems = 0,
        /// A stream batch completed inside the poll that started it
        /// (`start_stream_batch`, no boxed future).
        InlineStreamBatch = 1,
        /// An inline stream batch of leaf items
        /// (`CompiledItemPlan::complete_leaf_items`, no `ExecCtx`).
        LeafItems = 2,
        /// A resolver-free deferred grouped field set completed inline
        /// (`start_group_step`).
        InlineGroup = 3,
        /// A single-leaf deferred grouped field set whose resolver ran
        /// detached (`start_group_step`).
        SingleLeafGroup = 4,
        /// A deferred grouped field set at the operation root that borrows
        /// the root value (`ParentValue::Borrowed`).
        BorrowedParent = 5,
    }

    const PATHS: usize = 6;

    /// Inserted into [`ExecutionRequest::data`](crate::ExecutionRequest)
    /// (with `RequestData::insert_arc`, keeping a handle), it counts the
    /// fast paths an incremental execution took and can force the general
    /// incremental executor everywhere (every fast path of the incremental
    /// executor off, and the validation shortcut that skips the incremental
    /// analysis ignored), so both can be compared on the same request.
    #[derive(Debug, Default)]
    pub struct IncrementalPathProbe {
        /// Run everything on the general incremental executor.
        pub force_general: bool,
        taken: [AtomicUsize; PATHS],
    }

    impl IncrementalPathProbe {
        /// A probe that leaves the choices to the executor.
        pub fn observe() -> Self {
            Self::default()
        }

        /// A probe that forces the general incremental executor.
        pub fn force_general() -> Self {
            Self {
                force_general: true,
                ..Self::default()
            }
        }

        #[inline]
        pub(crate) fn hit(&self, path: FastPath) {
            self.taken[path as usize].fetch_add(1, Ordering::Relaxed);
        }

        /// How many times `path` was taken.
        pub fn taken(&self, path: FastPath) -> usize {
            self.taken[path as usize].load(Ordering::Relaxed)
        }

        /// How many times any fast path was taken.
        pub fn any_taken(&self) -> usize {
            self.taken.iter().map(|t| t.load(Ordering::Relaxed)).sum()
        }
    }
}
