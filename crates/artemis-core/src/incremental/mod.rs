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
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use artemis_parser as ast;

pub use list_stream::{
    AsyncListStreamer, ItemStream, ListStreamFuture, ListStreamResolver, SyncListStreamer,
    item_stream, scoped_item_stream,
};
pub use wire::{CompletedResult, IncrementalParts, IncrementalResult, PendingResult};

pub(crate) use plan::Analysis;

use crate::dispatch::BatchDispatcher;
use crate::error::GraphQLError;
use crate::executor::{
    EMPTY_REQUEST_STATES, ExecutionRequest, ExecutionResponse, ParsedDoc, TimedExecuteTracker,
    has_any_field_callbacks, has_any_field_wrapper, index_fragments,
};
use crate::instrumentation::{
    DocumentCacheStatus, InstrumentationPhases, OwnedRequestHooks, PhaseMasks, RequestHookHandoff,
    RequestOutcome, RequestStates, resolved_operation_name,
};
use crate::local_context::LocalContext;
use crate::map::OrderedMap;
use crate::resolver::{BoxFuture, ResolverRegistry};
use crate::stream_setup::{
    BoxedStreamResult, RequestStartOutcome, StreamTimeoutHandoff, compute_phase_masks,
    execute_single_instrumented_outcome, execute_single_uninstrumented, finish_incremental_stream,
    parse_stream_document, prepare_stream_operation, response_to_stream, run_timed_stream_setup,
    start_stream_request,
};
use crate::subscription::{ResponseStream, StreamResult};
use crate::timeout::{Cancellation, TimeoutBudget, resolve_timeout};
use crate::types::Schema;
use crate::value::Value;
use exec::OpCtx;
pub(crate) use publisher::StreamTimeout;
use publisher::{Emitter, IncrementalStream, PublishOutcome, StreamCancellation, publish};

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
pub async fn execute_incremental<'s, S>(schema: S, request: ExecutionRequest) -> StreamResult<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    let res = if let Some(budget) = resolve_timeout(request.deadline, request.timeout) {
        execute_incremental_timed(schema, request, budget).await
    } else {
        execute_incremental_inner(schema, request, None).await
    };
    res.map_err(|resp| *resp)
}

#[cold]
#[inline(never)]
fn execute_incremental_timed<'s, S>(
    schema: S,
    request: ExecutionRequest,
    budget: TimeoutBudget,
) -> BoxFuture<'s, BoxedStreamResult<'s>>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    Box::pin(run_timed_stream_setup(
        request,
        budget,
        move |request, handoff| execute_incremental_inner(schema, request, Some(handoff)),
    ))
}

async fn execute_incremental_inner<'s, S>(
    schema: S,
    mut request: ExecutionRequest,
    timeout_handoff: Option<StreamTimeoutHandoff>,
) -> BoxedStreamResult<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    let masks = compute_phase_masks(&mut request);
    if masks.active.intersects(
        InstrumentationPhases::REQUEST
            .union(InstrumentationPhases::EXECUTE)
            .union(InstrumentationPhases::FIELD),
    ) {
        return box_execute_incremental_instrumented(schema, request, masks, timeout_handoff).await;
    }

    let mut tracker = TimedExecuteTracker::new_parsing(request.data.get::<Cancellation>());
    let (document, validated_by, document_cache) = parse_stream_document(
        &schema,
        &request,
        &EMPTY_REQUEST_STATES,
        masks,
        &mut tracker,
        &mut None,
    )?;
    let prepared = prepare_stream_operation(
        &schema,
        &document,
        &request,
        validated_by,
        &EMPTY_REQUEST_STATES,
        masks,
        &mut tracker,
        &mut None,
    )?;
    if prepared.operation.operation_type == ast::OperationType::Subscription {
        return Err(Box::new(tracker.finish_request_error(
            ExecutionResponse::from_errors(vec![GraphQLError::new(
                INCREMENTAL_NOT_FOR_SUBSCRIPTIONS_MESSAGE,
            )]),
            RequestOutcome::PreparationFailed,
            &mut None,
        )));
    }
    if let Some(analysis) = analyse(&schema, &prepared, &request.data) {
        let handoff = tracker.handoff_stream(&mut None);
        let index = prepared.index;
        let variables = prepared.variables;
        return Ok(finish_incremental_stream(
            schema,
            request,
            document,
            index,
            variables,
            analysis,
            RequestStates::EMPTY,
            PhaseMasks::EMPTY,
            document_cache,
            handoff,
            timeout_handoff,
        ));
    }
    drop(timeout_handoff);
    execute_single_uninstrumented(&schema, &request, prepared, &mut tracker).await
}

#[cold]
#[inline(never)]
fn box_execute_incremental_instrumented<'s, S>(
    schema: S,
    request: ExecutionRequest,
    masks: PhaseMasks,
    timeout_handoff: Option<StreamTimeoutHandoff>,
) -> BoxFuture<'s, BoxedStreamResult<'s>>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    Box::pin(execute_incremental_instrumented(
        schema,
        request,
        masks,
        timeout_handoff,
    ))
}

enum IncrementalBranch {
    Incremental {
        document: ParsedDoc,
        index: usize,
        variables: OrderedMap<String, Value>,
        analysis: Analysis,
        document_cache: DocumentCacheStatus,
        handoff: RequestHookHandoff,
    },
    Single(Box<ExecutionResponse>),
    Error(Box<ExecutionResponse>),
}

async fn run_incremental_instrumented_setup(
    schema: &Schema,
    request: &ExecutionRequest,
    started: &crate::stream_setup::StartedRequest,
) -> IncrementalBranch {
    enum PrepStep {
        Error(Box<ExecutionResponse>),
        Incremental(
            usize,
            OrderedMap<String, Value>,
            Analysis,
            DocumentCacheStatus,
            RequestHookHandoff,
        ),
        Single(Box<ExecutionResponse>),
    }

    let mut request_hooks = started.hooks(schema, request);
    let mut tracker = TimedExecuteTracker::new_parsing(request.data.get::<Cancellation>());

    let (document, validated_by, document_cache) = match parse_stream_document(
        schema,
        request,
        &started.states,
        started.masks,
        &mut tracker,
        &mut request_hooks,
    ) {
        Ok(parsed) => parsed,
        Err(response) => return IncrementalBranch::Error(response),
    };

    let step = match prepare_stream_operation(
        schema,
        &document,
        request,
        validated_by,
        &started.states,
        started.masks,
        &mut tracker,
        &mut request_hooks,
    ) {
        Err(response) => PrepStep::Error(response),
        Ok(prepared) => {
            if prepared.operation.operation_type == ast::OperationType::Subscription {
                PrepStep::Error(Box::new(tracker.finish_request_error(
                    ExecutionResponse::from_errors(vec![GraphQLError::new(
                        INCREMENTAL_NOT_FOR_SUBSCRIPTIONS_MESSAGE,
                    )]),
                    RequestOutcome::PreparationFailed,
                    &mut request_hooks,
                )))
            } else if let Some(analysis) = analyse(schema, &prepared, &request.data) {
                let handoff = tracker.handoff_stream(&mut request_hooks);
                PrepStep::Incremental(
                    prepared.index,
                    prepared.variables,
                    analysis,
                    document_cache,
                    handoff,
                )
            } else {
                let outcome = execute_single_instrumented_outcome(
                    schema,
                    &document,
                    request,
                    &prepared,
                    started,
                    document_cache,
                    &mut tracker,
                )
                .await;
                let request_outcome = RequestOutcome::Executed {
                    operation_name: resolved_operation_name(
                        prepared.operation,
                        request.operation_name.as_deref(),
                    ),
                    operation_type: prepared.operation.operation_type,
                };
                match tracker.settle_execute(outcome, request_outcome, request_hooks.take()) {
                    Ok(response) => PrepStep::Single(Box::new(response)),
                    Err(timeout_response) => PrepStep::Error(Box::new(timeout_response)),
                }
            }
        }
    };

    match step {
        PrepStep::Error(response) => IncrementalBranch::Error(response),
        PrepStep::Incremental(index, variables, analysis, document_cache, handoff) => {
            IncrementalBranch::Incremental {
                document,
                index,
                variables,
                analysis,
                document_cache,
                handoff,
            }
        }
        PrepStep::Single(response) => IncrementalBranch::Single(response),
    }
}

#[cold]
#[inline(never)]
async fn execute_incremental_instrumented<'s, S>(
    schema: S,
    mut request: ExecutionRequest,
    masks: PhaseMasks,
    timeout_handoff: Option<StreamTimeoutHandoff>,
) -> BoxedStreamResult<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    let started = match start_stream_request(&schema, &mut request, masks) {
        RequestStartOutcome::Started(started) => started,
        RequestStartOutcome::Finished(res) => return res,
    };

    match run_incremental_instrumented_setup(&schema, &request, &started).await {
        IncrementalBranch::Incremental {
            document,
            index,
            variables,
            analysis,
            document_cache,
            handoff,
        } => Ok(finish_incremental_stream(
            schema,
            request,
            document,
            index,
            variables,
            analysis,
            started.states,
            started.masks,
            document_cache,
            handoff,
            timeout_handoff,
        )),
        IncrementalBranch::Single(response) => response_to_stream(*response),
        IncrementalBranch::Error(response) => Err(response),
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
    owned_hooks: OwnedRequestHooks<S>,
    query: String,
    operation_name: Option<String>,
    root_value: Value,
    local_context: LocalContext,
    resolvers: Option<Arc<ResolverRegistry>>,
    dispatcher: Option<Arc<dyn BatchDispatcher>>,
    document: ParsedDoc,
    index: usize,
    variables: OrderedMap<String, Value>,
    analysis: Analysis,
    masks: PhaseMasks,
    timeout: Option<StreamTimeout>,
) -> ResponseStream<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    let emitter = Emitter::new();
    let out = emitter.clone();
    // `owned_hooks` is already armed before `async move`, so even dropping the
    // `ResponseStream` before its first poll runs `on_request_cancelled`.
    let cancellation = match timeout {
        Some(t) => Some(StreamCancellation::Owned(t)),
        None => owned_hooks
            .data()
            .get::<Cancellation>()
            .cloned()
            .map(StreamCancellation::inherited),
    };
    let publisher = Box::pin(async move {
        let ast::Definition::Operation(operation) = &document.definitions[index] else {
            unreachable!("prepare_operation selected an operation definition");
        };
        let publish_outcome = {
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
                document_cache: owned_hooks.document_cache(),
                analysis: &analysis,
                next_key: AtomicUsize::new(0),
                general: probe.is_some_and(|p| p.force_general),
                probe,
            };
            publish(&op, &root_value, dispatcher, &out).await
        };
        let final_payload = match publish_outcome {
            PublishOutcome::Committed(final_payload) => final_payload,
            PublishOutcome::TimedOut => {
                if let Some(cancel) = owned_hooks.data().get::<Cancellation>() {
                    cancel.trigger();
                }
                return;
            }
        };
        // Close request hooks before transitioning to `Completed` and handing
        // over the terminal payload synchronously (no `YieldOnce`): if an
        // `on_request_end` hook panics, `IncrementalStream::drop` observes the
        // non-terminal phase and transitions it cleanly to `Failed`; otherwise
        // `IncrementalStream::poll_next` completes the publisher future and
        // yields the terminal payload in the same poll.
        let request_outcome = RequestOutcome::Executed {
            operation_name: resolved_operation_name(operation, operation_name.as_deref()),
            operation_type: operation.operation_type,
        };
        owned_hooks.finish(request_outcome, None);
        out.finish_with(final_payload);
    });
    ResponseStream::new(IncrementalStream::new(publisher, emitter, cancellation))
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
