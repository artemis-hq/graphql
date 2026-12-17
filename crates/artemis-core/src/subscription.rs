//! Subscriptions as streams (GraphQL spec §6.2.3 "Subscription").
//!
//! [`subscribe`] is the subscription entry point next to [`crate::execute`]:
//!
//! 1. **`CreateSourceEventStream`.** The document is parsed, validated
//!    (including the single-root-field rule, with the validation hooks such as
//!    depth and complexity limits) and its variables and the root field's
//!    arguments are coerced. The root field's [`SubscriptionResolver`] is
//!    called to obtain the *source event stream* ([`EventStream`]). Every
//!    failure up to here is a **request error**: `subscribe` returns
//!    `Err(ExecutionResponse)` (no `data`), never a stream.
//! 2. **`MapSourceToResponseEvent`.** The returned [`ResponseStream`] pulls
//!    one event at a time from the source and runs the normal executor over
//!    the operation's selection set for it (`ExecuteSubscriptionEvent`): one
//!    [`ExecutionResponse`] per event, with field errors and null propagation
//!    exactly as for a query. Each event's execution is a separate execution:
//!    its own [`crate::ExecutionId`] and execute/field instrumentation hooks,
//!    its own error list, and its own executor-driven batch dispatch (with a
//!    fresh context per event when an [`EventScope`] is attached).
//! 3. **Completion.** When the source completes, the response stream
//!    completes. When the source yields an error, the response stream yields
//!    one final response carrying that error (no `data`, located at the root
//!    field) and completes: per spec the response stream "completes with that
//!    error".
//! 4. **Cancellation.** Dropping (or [closing](ResponseStream::close)) the
//!    response stream drops the source stream and any in-flight event
//!    execution at once, releasing everything they hold (an in-flight
//!    execution runs its `on_execute_cancelled` hooks).
//!
//! The root field's value for an event is the event itself, unless a
//! [`crate::FieldResolver`] is registered for the root field as well: then that
//! resolver runs per event with the event as its parent value (the
//! graphql-java `DataFetcher` returning a `Publisher`, plus graphql-js'
//! optional `resolve`).
//!
//! The stream abstraction is [`futures_core::Stream`] (re-exported as
//! [`Stream`]): the smallest crate defining the ecosystem's stream trait, with
//! no dependencies and no runtime, so transports can drive a
//! [`ResponseStream`] with any executor and any stream combinator library.
//!
//! The lifecycle of a response stream is one explicit state
//! (`SubscriptionPhase`, transition table `subscription_transition`):
//! created → streaming ⇄ executing → completed / errored / cancelled,
//! model-checked by `spec/SubscriptionStream.tla` (see [`ResponseStream`]
//! for the contract it gives transports).
//!
//! # Example
//!
//! ```
//! use artemis_core::{ExecutionRequest, SchemaBuilder, Value, subscribe, subscription};
//!
//! let schema = SchemaBuilder::new()
//!     .add_sdl("type Query { ok: Boolean } type Subscription { count(to: Int!): Int! }")
//!     .sync_subscription("Subscription", "count", |ctx| {
//!         let to = ctx.arg_value("to").and_then(Value::as_i64).unwrap_or(0);
//!         Ok(subscription::event_stream(subscription::iter((1..=to).map(|i| Ok(Value::Int(i))))))
//!     })
//!     .build()
//!     .expect("valid schema");
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! rt.block_on(async {
//!     let mut stream = subscribe(&schema, ExecutionRequest::new("subscription { count(to: 2) }"))
//!         .await
//!         .expect("a stream, not a request error");
//!     assert_eq!(stream.next().await.unwrap().to_json_string(), r#"{"data":{"count":1}}"#);
//!     assert_eq!(stream.next().await.unwrap().to_json_string(), r#"{"data":{"count":2}}"#);
//!     assert!(stream.next().await.is_none());
//! });
//! ```

use std::collections::HashMap;
use std::future::Future;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use artemis_parser as ast;

pub use futures_core::Stream;

use crate::coerce::coerce_argument_values;
use crate::dispatch::{BatchDispatcher, DispatchDriver};
use crate::error::{ErrorSink, FieldError, GraphQLError, PathSegment, SourceLocation};
use crate::executor::{
    EMPTY_REQUEST_STATES, ExecutionRequest, ExecutionResponse, OperationEnv, ParsedDoc,
    RootFieldLocal, ValueInput, collect_fields, execute_operation_body,
    execute_operation_with_phases, has_any_field_callbacks, has_any_field_wrapper, index_fragments,
    parse_query_uninstrumented, parse_request, prepare_operation,
};
use crate::incremental::StreamTimeout;
use crate::instrumentation::{
    CloseEvent, ExecutionId, InstrumentationPhases, OwnedInstrumentations, PhaseMasks,
    RequestHooks, RequestStates, SubscribeContext, close_request_hooks, run_subscribe_chain,
    slot_has_phase, start_request_mut,
};
use crate::local_context::{LocalContext, LocalContextTree, ResolvedValue};
use crate::map::OrderedMap;
use crate::resolver::{BoxFuture, RequestData, ResolveContext, ResolverRegistry};
use crate::sub_plan::{CompiledSubPlan, SourceLocator};
use crate::timeout::{
    CancelGuard, Cancellation, TimeoutBudget, TimeoutFuture, Timer, request_timeout_response,
    resolve_timeout,
};
use crate::types::Schema;
use crate::value::Value;

// ---------------------------------------------------------------------------
// Source event streams and the subscribe resolver interface
// ---------------------------------------------------------------------------

/// A root subscription field's source event stream: boxed, `Send` and
/// `'static` (it outlives the subscribe call). Each item is one event
/// ([`ResolvedValue`], carrying the event [`Value`] and optional per-event
/// local context), or an error that ends the subscription.
pub type EventStream =
    Pin<Box<dyn Stream<Item = Result<ResolvedValue, FieldError>> + Send + 'static>>;

/// Adapter converting a stream of `Result<V, FieldError>` (`V: Into<ResolvedValue>`)
/// into a stream of `Result<ResolvedValue, FieldError>`.
pub(crate) struct MapResolvedStream<S>(pub(crate) Pin<Box<S>>);

impl<S, V> Stream for MapResolvedStream<S>
where
    S: Stream<Item = Result<V, FieldError>>,
    V: Into<ResolvedValue>,
{
    type Item = Result<ResolvedValue, FieldError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.0.as_mut().poll_next(cx) {
            Poll::Ready(Some(res)) => Poll::Ready(Some(res.map(Into::into))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

/// Box any suitable stream of [`Value`] items as an [`EventStream`].
pub fn event_stream<S>(stream: S) -> EventStream
where
    S: Stream<Item = Result<Value, FieldError>> + Send + 'static,
{
    Box::pin(MapResolvedStream(Box::pin(stream)))
}

/// Box any suitable stream of [`ResolvedValue`] items (carrying optional
/// per-event local context) as an [`EventStream`].
pub fn scoped_event_stream<S>(stream: S) -> EventStream
where
    S: Stream<Item = Result<ResolvedValue, FieldError>> + Send + 'static,
{
    Box::pin(stream)
}

/// A stream yielding the items of an iterator, then completing (a minimal
/// `futures::stream::iter`, so tests and simple sources need no stream
/// library).
///
/// ```
/// use artemis_core::{Value, subscription};
/// let events = subscription::event_stream(subscription::iter([Ok(Value::Int(1))]));
/// # drop(events);
/// ```
pub fn iter<I: IntoIterator>(items: I) -> Iter<I::IntoIter> {
    Iter {
        items: items.into_iter(),
    }
}

/// The stream returned by [`iter`].
#[derive(Debug, Clone)]
#[must_use = "streams do nothing unless polled"]
pub struct Iter<I> {
    items: I,
}

impl<I> Unpin for Iter<I> {}

impl<I: Iterator> Stream for Iter<I> {
    type Item = I::Item;

    #[allow(clippy::too_many_lines)]
    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<I::Item>> {
        Poll::Ready(self.items.next())
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.items.size_hint()
    }
}

/// Return value of [`SubscriptionResolver::subscribe`]: the source event
/// stream, created synchronously ([`SubscribeFuture::Ready`], no boxing) or
/// by an async setup ([`SubscribeFuture::Pending`]).
pub enum SubscribeFuture<'a> {
    /// The source stream (or the error) is available immediately.
    Ready(Result<EventStream, FieldError>),
    /// An async setup producing the source stream (or the error).
    Pending(BoxFuture<'a, Result<EventStream, FieldError>>),
}

impl<'a> SubscribeFuture<'a> {
    /// Wrap an async setup future.
    pub fn pending<F>(fut: F) -> Self
    where
        F: Future<Output = Result<EventStream, FieldError>> + Send + 'a,
    {
        Self::Pending(Box::pin(fut))
    }
}

/// Creates the source event stream of a root subscription field (spec
/// `ResolveFieldEventStream`): the subscription counterpart of
/// [`crate::FieldResolver`], like graphql-java's `DataFetcher` returning a
/// `Publisher` or graphql-js' `subscribe` field function.
///
/// It receives the same [`ResolveContext`] a field resolver would: the
/// request's root value as `parent`, the coerced arguments, variables,
/// request data and the root field's AST. An error is a request error: the
/// subscription does not start.
pub trait SubscriptionResolver: Send + Sync {
    /// Create the source event stream for one subscription.
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a>;

    /// Convert into a shared trait object without double-wrapping an existing
    /// [`Arc`].
    #[doc(hidden)]
    #[inline]
    fn into_shared(self) -> Arc<dyn SubscriptionResolver>
    where
        Self: Sized + 'static,
    {
        Arc::new(self)
    }
}

impl<T: SubscriptionResolver> SubscriptionResolver for Arc<T> {
    #[inline]
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        (**self).subscribe(ctx)
    }

    #[inline]
    fn into_shared(self) -> Arc<dyn SubscriptionResolver>
    where
        Self: Sized + 'static,
    {
        self
    }
}

impl SubscriptionResolver for Arc<dyn SubscriptionResolver> {
    #[inline]
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        (**self).subscribe(ctx)
    }

    #[inline]
    fn into_shared(self) -> Arc<dyn SubscriptionResolver>
    where
        Self: Sized + 'static,
    {
        self
    }
}

/// Adapter wrapping a synchronous closure as a [`SubscriptionResolver`].
pub struct SyncSubscriber<F>(pub F);

impl<F> SubscriptionResolver for SyncSubscriber<F>
where
    F: Fn(ResolveContext<'_>) -> Result<EventStream, FieldError> + Send + Sync,
{
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        SubscribeFuture::Ready((self.0)(ctx))
    }
}

/// Adapter wrapping an async closure as a [`SubscriptionResolver`].
pub struct AsyncSubscriber<F>(pub F);

impl<F, Fut> SubscriptionResolver for AsyncSubscriber<F>
where
    F: Fn(ResolveContext<'_>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<EventStream, FieldError>> + Send + 'static,
{
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        SubscribeFuture::Pending(Box::pin((self.0)(ctx)))
    }
}

// ---------------------------------------------------------------------------
// Per-event scope
// ---------------------------------------------------------------------------

/// What one subscription event's execution runs with (see [`EventScope`]).
pub struct EventContext {
    /// The context data resolvers see while this event executes.
    pub data: RequestData,
    /// The batch dispatcher driven while this event executes.
    pub dispatcher: Option<Arc<dyn BatchDispatcher>>,
}

/// Gives each subscription event its own execution context.
///
/// The subscription's request data lives as long as the subscription (it
/// is what the subscribe resolver saw). Some context must not: a
/// dataloader's cache, for example, would serve stale entities for the
/// whole life of a long subscription and keep every loaded value alive. An
/// `EventScope` attached to the request ([`ExecutionRequest::event_scope`])
/// is called before every event's execution to create that execution's
/// data and dispatcher (the graphql-java / DGS rule: dataloaders are per
/// event). It is not used by single-response execution.
pub trait EventScope: Send + Sync {
    /// Create the context of the next event's execution from the
    /// subscription's request data.
    fn event_context(&self, subscription_data: &RequestData) -> EventContext;

    /// Return `true` if this scope only supplies context for resolvers (such
    /// as per-event dataloaders) and has no observable side effects when an
    /// event's selection set invokes no field or type resolvers and no
    /// instrumentation.
    ///
    /// Defaults to `false`, so custom scopes are always called once per event.
    #[inline]
    fn resolver_only(&self) -> bool {
        false
    }
}

// ---------------------------------------------------------------------------
// Response streams
// ---------------------------------------------------------------------------

/// A stream of GraphQL responses for one request: what a streaming transport
/// (WebSocket, SSE, multipart) drives, and the one type every multi-response
/// operation produces — both a subscription's per-event responses
/// ([`subscribe`]) and the incremental payloads of `@defer` / `@stream`
/// ([`crate::execute_incremental`]).
///
/// Drive it with [`ResponseStream::next`] or as a [`Stream`]. Cancel it by
/// dropping it or calling [`ResponseStream::close`], which drops the
/// underlying source (and any work in flight) immediately. Once it has
/// returned `None` it stays finished and holds nothing.
///
/// # Contract for transports
///
/// What a transport may rely on (model-checked for subscriptions by
/// `spec/SubscriptionStream.tla`, for every interleaving of polls, source
/// events, completion, errors, event executions, abandoned `next()` calls,
/// panics, closes and drops):
///
/// - **Ownership.** `ResponseStream<'static>` (what a subscription over an
///   owned schema handle such as `Arc<Schema>` returns, and
///   `artemis_server::ResponseStream`) is `Send`, `Unpin` and `'static`: a
///   transport can move it into the connection's task. It is not `Sync`:
///   polling and closing take `&mut self`.
/// - **Runtime.** It needs no async runtime and spawns nothing: all its work
///   (the source, each event's execution and dataloader waves) runs inside
///   `poll_next` on the polling task, which is woken whenever progress is
///   possible (no lost wake-ups: a `Pending` is only returned after the
///   source, the event's execution or a dispatch wave registered the waker).
/// - **Order and backpressure.** One response per source event, in source
///   order. The source is not polled while an event executes, so the stream
///   holds at most one event and never buffers responses: a slow consumer
///   slows the source down, and the source's own buffering (a bounded
///   channel, a lagging broadcast) decides what happens upstream.
/// - **End.** When the source completes, `None`. When it yields an error,
///   one last response carrying it (no `data`), then `None`. After `None`
///   the stream is finished for good ([`is_finished`](Self::is_finished)),
///   holds nothing, and every later poll returns `None` (fused).
/// - **Cancellation.** Dropping it or [`close`](Self::close) is synchronous
///   and immediate in every state: the source is dropped, an in-flight event
///   execution is dropped (its instrumentation reports
///   `on_execute_cancelled`; keys it queued on its dataloaders are
///   aborted), and nothing runs afterwards. It never blocks, so it is safe
///   to drop from any thread, inside or outside a runtime.
/// - **`next()` is cancellation-safe.** Dropping a pending
///   [`next`](Self::next) future (the losing branch of a `select!`) loses
///   nothing: an event that was executing stays in the stream and its
///   response is the next one returned.
/// - **Panics.** A panic in a resolver or the source propagates out of
///   `poll_next`. The stream is then finished, its source and execution
///   already dropped by the unwind: a transport that catches the panic gets
///   `None` from it afterwards and can report the error to the client.
#[must_use = "streams do nothing unless polled"]
pub struct ResponseStream<'s> {
    inner: Option<Pin<Box<dyn Stream<Item = ExecutionResponse> + Send + 's>>>,
}

impl std::fmt::Debug for ResponseStream<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResponseStream")
            .field("finished", &self.is_finished())
            .finish()
    }
}

impl<'s> ResponseStream<'s> {
    /// Wrap a stream of responses.
    pub fn new<S>(stream: S) -> Self
    where
        S: Stream<Item = ExecutionResponse> + Send + 's,
    {
        Self {
            inner: Some(Box::pin(stream)),
        }
    }

    /// A stream yielding `response` once, then completing (a query or
    /// mutation answered through a streaming entry point).
    pub fn once(response: ExecutionResponse) -> Self {
        Self::new(iter(Some(response)))
    }

    /// A stream that is already finished.
    pub const fn finished() -> Self {
        Self { inner: None }
    }

    /// The next response, or `None` once the stream has completed or been
    /// closed.
    pub async fn next(&mut self) -> Option<ExecutionResponse> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }

    /// Cancel the stream now: drop its source and any work in flight. Later
    /// calls to [`ResponseStream::next`] return `None`.
    pub fn close(&mut self) {
        self.inner = None;
    }

    /// `true` once the stream has completed or been closed.
    pub const fn is_finished(&self) -> bool {
        self.inner.is_none()
    }
}

impl Stream for ResponseStream<'_> {
    type Item = ExecutionResponse;

    #[allow(clippy::too_many_lines)]
    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<ExecutionResponse>> {
        // The inner stream is moved out for the poll and put back unless it
        // finished: if polling it unwinds (a panicking resolver or source),
        // the unwind drops it, so the stream is finished and its source
        // released, and a transport that catches the panic gets `None` from
        // then on (`spec/SubscriptionStream.tla`, `UnwoundOwnsNothing`).
        let Some(mut inner) = self.inner.take() else {
            return Poll::Ready(None);
        };
        let poll = inner.as_mut().poll_next(cx);
        if !matches!(poll, Poll::Ready(None)) {
            // Release the source as soon as it is done (otherwise keep it).
            self.inner = Some(inner);
        }
        poll
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner
            .as_ref()
            .map_or((0, Some(0)), |inner| (0, inner.size_hint().1))
    }
}

/// What [`subscribe`] and [`crate::execute_incremental`] return: a response
/// stream, or a request error (the stream never started; the response has no
/// `data`).
pub type StreamResult<'s> = Result<ResponseStream<'s>, ExecutionResponse>;

// ---------------------------------------------------------------------------
// The subscription lifecycle (one explicit state machine)
// ---------------------------------------------------------------------------

/// Where a subscription's response stream is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum SubscriptionPhase {
    /// The source stream exists; the response stream was not polled yet.
    Created,
    /// Waiting for the next source event (driving the request's batch
    /// dispatcher, if any, while the source waits).
    Streaming,
    /// Executing the selection set for one event (the source is not polled
    /// meanwhile: events are processed one at a time, in order).
    Executing,
    /// The source completed. Terminal.
    Completed,
    /// The source failed; its error was the last response. Terminal.
    Errored,
    /// Dropped or closed before finishing. Terminal.
    Cancelled,
}

/// What a step of the response stream observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum SubscriptionEvent {
    /// The response stream was polled for the first time.
    Polled,
    /// The source yielded an event; its execution starts.
    EventReceived,
    /// The event's execution finished; its response is yielded.
    ResponseReady,
    /// The source completed.
    SourceCompleted,
    /// The source yielded an error.
    SourceFailed,
    /// The consumer dropped or closed the stream.
    Cancel,
}

/// The response stream's transition table. `None` for pairs that cannot
/// happen. Cancelling a finished stream leaves it where it is.
pub(crate) const fn subscription_transition(
    phase: SubscriptionPhase,
    event: SubscriptionEvent,
) -> Option<SubscriptionPhase> {
    use SubscriptionEvent as E;
    use SubscriptionPhase as P;
    Some(match (phase, event) {
        (P::Created, E::Polled) | (P::Executing, E::ResponseReady) => P::Streaming,
        (P::Streaming, E::EventReceived) => P::Executing,
        (P::Streaming, E::SourceCompleted) => P::Completed,
        (P::Streaming, E::SourceFailed) => P::Errored,
        (P::Created | P::Streaming | P::Executing, E::Cancel) => P::Cancelled,
        (P::Completed | P::Errored | P::Cancelled, E::Cancel) => phase,
        _ => return None,
    })
}

/// The response stream's state, holding exactly what each phase owns.
enum SubscriptionState<'s> {
    Created {
        source: EventStream,
    },
    Streaming {
        next: NextEvent,
    },
    Executing {
        source: EventStream,
        execution: BoxFuture<'s, ExecutionResponse>,
    },
    Completed,
    Errored,
    Cancelled,
}

/// Pulling the next event from the source (the `Streaming` phase).
///
/// The source may await loads on the subscription's own dataloaders (a
/// loader taken from the subscribe resolver's context and moved into the
/// stream). They are queued on the request's [`BatchDispatcher`], which
/// nothing else drives once the subscribe step has returned, so the pull is
/// driven by a [`DispatchDriver`] exactly as an execution is: whenever the
/// source is pending with keys queued, a wave is dispatched
/// (`spec/SubscriptionStream.tla`, `NextResolves`). Without a dispatcher the
/// source is polled directly.
enum NextEvent {
    /// The source, polled directly (no request dispatcher, or an event was
    /// just pulled).
    Direct(EventStream),
    /// The source's next pull, driven with the request's dispatcher.
    Driven(DispatchDriver<PullEvent>),
}

impl NextEvent {
    fn new(source: EventStream, dispatcher: Option<Arc<dyn BatchDispatcher>>) -> Self {
        match dispatcher {
            Some(dispatcher) => Self::Driven(DispatchDriver::new(
                PullEvent {
                    source: Some(source),
                },
                dispatcher,
            )),
            None => Self::Direct(source),
        }
    }

    /// Poll for the next item; once it is ready the source is held
    /// directly again ([`NextEvent::into_source`]).
    fn poll_event(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<ResolvedValue, FieldError>>> {
        match self {
            Self::Direct(source) => source.as_mut().poll_next(cx),
            Self::Driven(driver) => {
                let (source, item) = std::task::ready!(Pin::new(driver).poll(cx));
                *self = Self::Direct(source);
                Poll::Ready(item)
            }
        }
    }

    fn into_source(self) -> EventStream {
        match self {
            Self::Direct(source) => source,
            Self::Driven(_) => unreachable!("the source is handed back with the pulled item"),
        }
    }
}

/// One pull of the source as a future (what [`DispatchDriver`] drives): it
/// owns the source and hands it back with the item.
struct PullEvent {
    source: Option<EventStream>,
}

impl Future for PullEvent {
    type Output = (EventStream, Option<Result<ResolvedValue, FieldError>>);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let source = self
            .source
            .as_mut()
            .expect("PullEvent polled after completion");
        let item = std::task::ready!(source.as_mut().poll_next(cx));
        let source = self.source.take().expect("checked above");
        Poll::Ready((source, item))
    }
}

impl SubscriptionState<'_> {
    const fn phase(&self) -> SubscriptionPhase {
        match self {
            Self::Created { .. } => SubscriptionPhase::Created,
            Self::Streaming { .. } => SubscriptionPhase::Streaming,
            Self::Executing { .. } => SubscriptionPhase::Executing,
            Self::Completed => SubscriptionPhase::Completed,
            Self::Errored => SubscriptionPhase::Errored,
            Self::Cancelled => SubscriptionPhase::Cancelled,
        }
    }
}

/// Per-subscription instrumentation state boxed out-of-line so uninstrumented
/// and `PARSE|VALIDATE`-only subscriptions pay 8 bytes instead of ~152 bytes per
/// idle subscriber.
struct SubInstrumentation {
    instrumentations: OwnedInstrumentations,
    active: InstrumentationPhases,
    request_mask: u64,
    execute_mask: u64,
    field_mask: u64,
    field_cb_mask: u64,
    request_states: RequestStates,
    request_started: usize,
    request_closed: AtomicBool,
    has_field_wrappers: bool,
}

// ---------------------------------------------------------------------------
// Explicit per-event LocalContext routing state machine
// (model-checked in crates/artemis-core/spec/SubscriptionEventLocal.tla)
// ---------------------------------------------------------------------------

/// How a subscription's primary root field consumes each source event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum RootEventMode {
    /// No custom `FieldResolver` is registered on the root subscription field:
    /// the event value itself is the root field's value (wrapped as
    /// `{ root_field: event_value }`), and any canonical per-list-item
    /// `LocalContextTree` attaches to that root field only.
    EventIsValue,
    /// A custom `FieldResolver` is registered on the root subscription field:
    /// the event value is passed as `parent` to the resolver, and only the
    /// event's node-level `LocalContext` applies (per-item list context on the
    /// raw event is never routed to default resolvers).
    CustomRootResolver,
}

/// Canonical structural shape of an incoming event's `Option<LocalContextTree>`
/// (after `LocalContextTree::canonicalize`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum EventTreeShape {
    /// No local context updates (`None` or canonicalized no-op).
    None,
    /// Node-level update only (`Scoped { update, items: None }`).
    ScopedOnly,
    /// Per-item list updates only (`List(items)` with at least one `Some`).
    ListOnly,
    /// Both a node-level update and non-empty per-item list updates
    /// (`Scoped { update, items: Some(items) }`).
    ScopedList,
}

/// Pure routing decision for one subscription event's `LocalContext`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum EventLocalPlan {
    /// Reuse `&Subscription::local_context`; no `root_field_local`.
    InheritOnly,
    /// Apply the event's node-level update onto `Subscription::local_context`;
    /// no `root_field_local`.
    ApplyNodeOnly,
    /// Reuse `&Subscription::local_context`; attach canonical per-item
    /// `LocalContextTree::List` to the primary root field (`depth == 1 &&
    /// field_name == root_field`).
    InheritWithRootItems,
    /// Apply the event's node-level update onto `Subscription::local_context`
    /// AND attach canonical per-item `LocalContextTree::List` to the primary
    /// root field (`depth == 1 && field_name == root_field`).
    ApplyNodeWithRootItems,
}

/// Pure transition table mapping `(RootEventMode, EventTreeShape)` to an
/// [`EventLocalPlan`].
///
/// Matches `RoutePlan(mode, shape)` in
/// `crates/artemis-core/spec/SubscriptionEventLocal.tla` across all 8 pairs.
pub(crate) const fn event_local_plan(mode: RootEventMode, shape: EventTreeShape) -> EventLocalPlan {
    match (mode, shape) {
        (RootEventMode::EventIsValue, EventTreeShape::None)
        | (RootEventMode::CustomRootResolver, EventTreeShape::None | EventTreeShape::ListOnly) => {
            EventLocalPlan::InheritOnly
        }
        (RootEventMode::EventIsValue, EventTreeShape::ScopedOnly)
        | (
            RootEventMode::CustomRootResolver,
            EventTreeShape::ScopedOnly | EventTreeShape::ScopedList,
        ) => EventLocalPlan::ApplyNodeOnly,
        (RootEventMode::EventIsValue, EventTreeShape::ListOnly) => {
            EventLocalPlan::InheritWithRootItems
        }
        (RootEventMode::EventIsValue, EventTreeShape::ScopedList) => {
            EventLocalPlan::ApplyNodeWithRootItems
        }
    }
}

/// Routed per-event `LocalContext` state for one subscription event execution.
///
/// Illegal combinations (a `Scoped` tree carried in `root_field_local`, a
/// non-canonical all-`None` item slice, or any `root_field_local` when
/// [`RootEventMode::CustomRootResolver`] is active) are unrepresentable.
enum RoutedEventLocal {
    /// Reuse `&Subscription::local_context`; no per-item root field context.
    InheritOnly,
    /// Event applied a node-level update; no per-item root field context.
    ApplyNodeOnly(LocalContext),
    /// Reuse `&Subscription::local_context`; attach canonical
    /// `LocalContextTree::List` to the primary root field.
    InheritWithRootItems(LocalContextTree),
    /// Event applied a node-level update AND carries canonical
    /// `LocalContextTree::List` for the primary root field.
    ApplyNodeWithRootItems {
        event_local: LocalContext,
        root_items: LocalContextTree,
    },
}

impl RoutedEventLocal {
    /// Transition from `(subscription_local, mode, event_tree)` into the
    /// explicit routed state via [`LocalContextTree::canonicalize`] and
    /// [`event_local_plan`].
    fn route(
        subscription_local: &LocalContext,
        mode: RootEventMode,
        event_tree: Option<Box<LocalContextTree>>,
    ) -> Self {
        let canonical = event_tree.and_then(|tree| (*tree).canonicalize());
        let (shape, node_update, item_list) = match canonical {
            None => (EventTreeShape::None, None, None),
            Some(LocalContextTree::Scoped {
                update,
                items: None,
            }) => (EventTreeShape::ScopedOnly, Some(update), None),
            Some(LocalContextTree::List(items)) => (EventTreeShape::ListOnly, None, Some(items)),
            Some(LocalContextTree::Scoped {
                update,
                items: Some(items),
            }) => (EventTreeShape::ScopedList, Some(update), Some(items)),
        };

        match event_local_plan(mode, shape) {
            EventLocalPlan::InheritOnly => Self::InheritOnly,
            EventLocalPlan::ApplyNodeOnly => {
                let update = node_update.expect("ApplyNodeOnly requires a canonical node update");
                Self::ApplyNodeOnly(subscription_local.apply(update))
            }
            EventLocalPlan::InheritWithRootItems => {
                let items = item_list.expect("InheritWithRootItems requires canonical list items");
                Self::InheritWithRootItems(LocalContextTree::List(items))
            }
            EventLocalPlan::ApplyNodeWithRootItems => {
                let update =
                    node_update.expect("ApplyNodeWithRootItems requires a canonical node update");
                let items =
                    item_list.expect("ApplyNodeWithRootItems requires canonical list items");
                Self::ApplyNodeWithRootItems {
                    event_local: subscription_local.apply(update),
                    root_items: LocalContextTree::List(items),
                }
            }
        }
    }

    #[inline]
    fn env_local<'a>(&'a self, subscription_local: &'a LocalContext) -> &'a LocalContext {
        match self {
            Self::InheritOnly | Self::InheritWithRootItems(_) => subscription_local,
            Self::ApplyNodeOnly(local)
            | Self::ApplyNodeWithRootItems {
                event_local: local, ..
            } => local,
        }
    }

    #[inline]
    fn root_field_local<'a>(&'a self, root_field: &'a str) -> Option<RootFieldLocal<'a>> {
        match self {
            Self::InheritOnly | Self::ApplyNodeOnly(_) => None,
            Self::InheritWithRootItems(items)
            | Self::ApplyNodeWithRootItems {
                root_items: items, ..
            } => Some(RootFieldLocal::new(root_field, items)),
        }
    }
}

/// Everything one subscription keeps for the life of its stream: the schema,
/// the parsed document, the selected operation, coerced variables, and the
/// request's context (per subscription). Subscribe-only request fields (raw
/// uncoerced variables, root value) are dropped once the source stream exists.
struct Subscription<S> {
    schema: S,
    document: ParsedDoc,
    query: String,
    operation_name: Option<String>,
    data: RequestData,
    local_context: LocalContext,
    extensions: OrderedMap<String, Value>,
    resolvers: Option<Arc<ResolverRegistry>>,
    dispatcher: Option<Arc<dyn BatchDispatcher>>,
    instrumentation: Option<Box<SubInstrumentation>>,
    event_scope: Option<Arc<dyn EventScope>>,
    op_index: usize,
    has_fragments: bool,
    variables: OrderedMap<String, Value>,
    /// The root field's name: the event is wrapped as `{name: event}` when
    /// no resolver maps it, so the default property resolver yields it.
    root_field: String,
    root_response_name: String,
    root_location: Option<SourceLocation>,
    /// Whether the event itself is the root field's value or `parent` for a
    /// custom root field resolver.
    root_event_mode: RootEventMode,
    /// Optional per-event execution timeout (does not time out idle waiting
    /// between source events).
    event_timeout: Option<Duration>,
    /// Optional custom timer for per-event timeouts.
    timer: Option<Arc<dyn Timer>>,
}

impl<S: Deref<Target = Schema>> Subscription<S> {
    fn operation(&self) -> &ast::OperationDefinition {
        match &self.document.definitions[self.op_index] {
            ast::Definition::Operation(op) => op,
            _ => unreachable!("op_index points at the selected operation"),
        }
    }

    /// The request's document text (for error locations).
    fn source(&self) -> &str {
        &self.query
    }

    fn finish_request(&self, response: Option<&mut ExecutionResponse>) {
        self.close_request(CloseEvent::Finish, response);
    }

    fn cancel_request(&self) {
        self.close_request(CloseEvent::Cancel, None);
    }

    fn close_request(&self, event: CloseEvent, response: Option<&mut ExecutionResponse>) {
        let Some(sub_inst) = self.instrumentation.as_deref() else {
            return;
        };
        if sub_inst.request_started == 0 || sub_inst.request_closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let insts = sub_inst.instrumentations.as_slice();
        close_request_hooks(
            &self.schema,
            &self.data,
            &self.extensions,
            insts,
            &sub_inst.request_states,
            sub_inst.request_started,
            |i| {
                slot_has_phase(
                    insts,
                    &sub_inst.request_states,
                    sub_inst.request_mask,
                    i,
                    InstrumentationPhases::REQUEST,
                )
            },
            event,
            response,
        );
    }

    /// Route one source event's [`LocalContextTree`] through the explicit
    /// subscription event routing state machine (`spec/SubscriptionEventLocal.tla`).
    fn route_event_local(&self, event_tree: Option<Box<LocalContextTree>>) -> RoutedEventLocal {
        RoutedEventLocal::route(&self.local_context, self.root_event_mode, event_tree)
    }

    /// Wrap `event_value` as `{ root_field: event_value }` when no custom root
    /// field resolver is registered, or pass it directly as `parent` otherwise.
    fn wrap_event_root_value(&self, event_value: Value) -> Value {
        match self.root_event_mode {
            RootEventMode::EventIsValue => {
                let mut root = OrderedMap::with_capacity(1);
                root.push_unique(self.root_field.clone(), event_value);
                Value::Object(root)
            }
            RootEventMode::CustomRootResolver => event_value,
        }
    }

    /// `MapSourceToResponseEvent` for one event when no `EXECUTE`-phase hooks
    /// are installed: calls `execute_operation_body` directly so the per-event
    /// boxed future stays small (~528 B instead of embedding `run_execute_chain`).
    async fn execute_event_direct(
        &self,
        event: ResolvedValue,
        cancellation: Option<Cancellation>,
    ) -> ExecutionResponse {
        let ResolvedValue {
            value: event_value,
            local_updates: event_tree,
        } = event;
        let routed_local = self.route_event_local(event_tree);
        let root_value = self.wrap_event_root_value(event_value);
        let mut scoped = self
            .event_scope
            .as_ref()
            .map(|scope| scope.event_context(&self.data));
        let owned_data = match (scoped.as_mut(), cancellation) {
            (Some(c), Some(cancel)) => {
                c.data.insert(cancel);
                None
            }
            (None, Some(cancel)) => {
                let mut d = self.data.clone();
                d.insert(cancel);
                Some(d)
            }
            (_, None) => None,
        };
        let (has_field, insts, request_states, field_mask, field_cb_mask, has_field_wrappers) =
            match self.instrumentation.as_deref() {
                Some(sub_inst) if sub_inst.active.contains(InstrumentationPhases::FIELD) => (
                    true,
                    sub_inst.instrumentations.as_slice(),
                    &sub_inst.request_states,
                    sub_inst.field_mask,
                    sub_inst.field_cb_mask,
                    sub_inst.has_field_wrappers,
                ),
                _ => (false, &[][..], &EMPTY_REQUEST_STATES, 0, 0, false),
            };
        let env = OperationEnv {
            data: owned_data
                .as_ref()
                .or_else(|| scoped.as_ref().map(|c| &c.data))
                .unwrap_or(&self.data),
            local_context: routed_local.env_local(&self.local_context),
            root_field_local: routed_local.root_field_local(&self.root_field),
            extensions: &self.extensions,
            resolvers: self.resolvers.as_deref(),
            dispatcher: match &scoped {
                Some(c) => c.dispatcher.as_ref(),
                None => self.dispatcher.as_ref(),
            },
            instrumentations: insts,
            request_states,
            operation_name: self.operation_name.as_deref(),
        };
        let fragments = if self.has_fragments {
            index_fragments(&self.document)
        } else {
            HashMap::new()
        };
        let operation = self.operation();
        let root_type = self
            .schema
            .root_type(operation.operation_type)
            .expect("prepare_operation checked the root type");
        let execution_id = if has_field {
            ExecutionId::next()
        } else {
            ExecutionId::NONE
        };
        let has_field_callbacks =
            has_field && has_any_field_callbacks(insts, request_states, field_cb_mask);
        execute_operation_body(
            &self.schema,
            Some(self.source()),
            operation,
            root_type,
            &fragments,
            &self.variables,
            &env,
            ValueInput::Owned(root_value),
            execution_id,
            has_field,
            has_field_callbacks,
            has_field_wrappers,
            field_mask,
            field_cb_mask,
        )
        .await
    }

    /// `MapSourceToResponseEvent` for one event when `EXECUTE`-phase hooks are
    /// installed.
    async fn execute_event_with_hooks(
        &self,
        event: ResolvedValue,
        cancellation: Option<Cancellation>,
    ) -> ExecutionResponse {
        let sub_inst = self
            .instrumentation
            .as_deref()
            .expect("execute_event_with_hooks requires SubInstrumentation");
        let ResolvedValue {
            value: event_value,
            local_updates: event_tree,
        } = event;
        let routed_local = self.route_event_local(event_tree);
        let root_value = self.wrap_event_root_value(event_value);
        let mut scoped = self
            .event_scope
            .as_ref()
            .map(|scope| scope.event_context(&self.data));
        let owned_data = match (scoped.as_mut(), cancellation) {
            (Some(c), Some(cancel)) => {
                c.data.insert(cancel);
                None
            }
            (None, Some(cancel)) => {
                let mut d = self.data.clone();
                d.insert(cancel);
                Some(d)
            }
            (_, None) => None,
        };
        let env = OperationEnv {
            data: owned_data
                .as_ref()
                .or_else(|| scoped.as_ref().map(|c| &c.data))
                .unwrap_or(&self.data),
            local_context: routed_local.env_local(&self.local_context),
            root_field_local: routed_local.root_field_local(&self.root_field),
            extensions: &self.extensions,
            resolvers: self.resolvers.as_deref(),
            dispatcher: match &scoped {
                Some(c) => c.dispatcher.as_ref(),
                None => self.dispatcher.as_ref(),
            },
            instrumentations: sub_inst.instrumentations.as_slice(),
            request_states: &sub_inst.request_states,
            operation_name: self.operation_name.as_deref(),
        };
        let fragments = if self.has_fragments {
            index_fragments(&self.document)
        } else {
            HashMap::new()
        };
        execute_operation_with_phases(
            &self.schema,
            &self.document,
            Some(self.source()),
            self.operation(),
            &fragments,
            &self.variables,
            &env,
            ValueInput::Owned(root_value),
            sub_inst.active,
            sub_inst.execute_mask,
            sub_inst.field_mask,
            sub_inst.field_cb_mask,
        )
        .await
    }

    async fn execute_event_timed(
        &self,
        event: ResolvedValue,
        with_hooks: bool,
    ) -> ExecutionResponse {
        let Some(budget) = resolve_timeout(None, self.event_timeout) else {
            return if with_hooks {
                self.execute_event_with_hooks(event, None).await
            } else {
                self.execute_event_direct(event, None).await
            };
        };
        if budget.is_expired() {
            return request_timeout_response();
        }
        let (cancel_guard, cancellation) = CancelGuard::new(Some(budget.deadline));
        let res = if with_hooks {
            TimeoutFuture::with_cancel_guard(
                self.execute_event_with_hooks(event, Some(cancellation)),
                budget,
                self.timer.clone(),
                cancel_guard,
            )
            .await
        } else {
            TimeoutFuture::with_cancel_guard(
                self.execute_event_direct(event, Some(cancellation)),
                budget,
                self.timer.clone(),
                cancel_guard,
            )
            .await
        };
        res.unwrap_or_else(|_| request_timeout_response())
    }

    /// The response a source error ends the stream with.
    fn source_error(&self, error: FieldError) -> ExecutionResponse {
        ExecutionResponse::from_errors(vec![error.into_graphql_error(
            self.root_location,
            vec![PathSegment::Field(self.root_response_name.clone())],
        )])
    }
}

/// How a subscription executes each source event: either through a precompiled
/// synchronous [`CompiledSubPlan`] (inline, no `Arc`, no AST/query/variables
/// retained, zero `BoxFuture` allocation per event) or through the general
/// async executor ([`Subscription`]) when custom resolvers, abstract types, or
/// instrumentations are present.
enum SubscriptionRunner<S> {
    Compiled {
        schema: S,
        plan: CompiledSubPlan,
        dispatcher: Option<Arc<dyn BatchDispatcher>>,
        /// Boxed out-of-line so the common case (no custom `EventScope`) pays
        /// 8 bytes instead of 56 bytes per idle subscriber.
        event_scope: Option<Box<(Arc<dyn EventScope>, RequestData)>>,
    },
    Dynamic(Arc<Subscription<S>>),
}

impl<S: Deref<Target = Schema>> SubscriptionRunner<S> {
    fn dispatcher(&self) -> Option<Arc<dyn BatchDispatcher>> {
        match self {
            Self::Compiled { dispatcher, .. } => dispatcher.clone(),
            Self::Dynamic(sub) => sub.dispatcher.clone(),
        }
    }

    fn source_error(&self, error: FieldError) -> ExecutionResponse {
        match self {
            Self::Compiled { schema, plan, .. } => {
                ExecutionResponse::from_errors(vec![error.into_graphql_error(
                    plan.root_location(),
                    vec![PathSegment::Field(
                        plan.root_response_name(schema).to_owned(),
                    )],
                )])
            }
            Self::Dynamic(sub) => sub.source_error(error),
        }
    }

    fn finish_request(&self, response: Option<&mut ExecutionResponse>) {
        if let Self::Dynamic(sub) = self {
            sub.finish_request(response);
        }
    }

    fn cancel_request(&self) {
        if let Self::Dynamic(sub) = self {
            sub.cancel_request();
        }
    }
}

/// The response stream of a subscription (`MapSourceToResponseEvent`).
struct SourceEventMapper<'s, S: Deref<Target = Schema>> {
    runner: SubscriptionRunner<S>,
    state: SubscriptionState<'s>,
}

impl<S: Deref<Target = Schema>> Unpin for SourceEventMapper<'_, S> {}

impl<'s, S: Deref<Target = Schema>> SourceEventMapper<'s, S> {
    /// Take one step of the lifecycle: `next` turns the current state (taken
    /// by value) into the next one, which must be what the transition table
    /// says. Every state change goes through here.
    #[track_caller]
    fn advance(
        &mut self,
        event: SubscriptionEvent,
        next: impl FnOnce(SubscriptionState<'s>) -> SubscriptionState<'s>,
    ) {
        let from = self.state.phase();
        let next = next(std::mem::replace(
            &mut self.state,
            SubscriptionState::Cancelled,
        ));
        assert_eq!(
            subscription_transition(from, event),
            Some(next.phase()),
            "no transition from {from:?} on {event:?}"
        );
        self.state = next;
    }
}

/// The source stream a `Created`, `Streaming` or `Executing` state owns.
fn into_source(state: SubscriptionState<'_>) -> EventStream {
    match state {
        SubscriptionState::Created { source } | SubscriptionState::Executing { source, .. } => {
            source
        }
        SubscriptionState::Streaming { next } => next.into_source(),
        SubscriptionState::Completed
        | SubscriptionState::Errored
        | SubscriptionState::Cancelled => unreachable!("a terminal state owns no source"),
    }
}

impl<'s, S> Stream for SourceEventMapper<'s, S>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    type Item = ExecutionResponse;

    #[allow(clippy::too_many_lines)]
    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<ExecutionResponse>> {
        let this = &mut *self;
        loop {
            match &mut this.state {
                SubscriptionState::Created { .. } => {
                    let dispatcher = this.runner.dispatcher();
                    this.advance(SubscriptionEvent::Polled, |s| {
                        SubscriptionState::Streaming {
                            next: NextEvent::new(into_source(s), dispatcher),
                        }
                    });
                }
                SubscriptionState::Streaming { next } => match next.poll_event(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Some(Ok(event))) => match &this.runner {
                        SubscriptionRunner::Compiled {
                            schema,
                            plan,
                            dispatcher,
                            event_scope,
                        } => {
                            // Verify the same Streaming -> Executing -> Streaming
                            // transitions pinned by `spec/SubscriptionStream.tla`.
                            debug_assert_eq!(
                                subscription_transition(
                                    SubscriptionPhase::Streaming,
                                    SubscriptionEvent::EventReceived,
                                ),
                                Some(SubscriptionPhase::Executing),
                            );
                            let response =
                                plan.execute(schema, event.value, event_scope.as_deref());
                            debug_assert_eq!(
                                subscription_transition(
                                    SubscriptionPhase::Executing,
                                    SubscriptionEvent::ResponseReady,
                                ),
                                Some(SubscriptionPhase::Streaming),
                            );
                            if let Some(dispatcher) = dispatcher.clone() {
                                let source = match std::mem::replace(
                                    &mut this.state,
                                    SubscriptionState::Cancelled,
                                ) {
                                    SubscriptionState::Streaming { next } => next.into_source(),
                                    _ => unreachable!("checked Streaming above"),
                                };
                                this.state = SubscriptionState::Streaming {
                                    next: NextEvent::new(source, Some(dispatcher)),
                                };
                            }
                            return Poll::Ready(Some(response));
                        }
                        SubscriptionRunner::Dynamic(sub) => {
                            let subscription = Arc::clone(sub);
                            let with_hooks =
                                subscription.instrumentation.as_deref().is_some_and(|si| {
                                    si.active.contains(InstrumentationPhases::EXECUTE)
                                });
                            let execution: BoxFuture<'s, ExecutionResponse> =
                                if subscription.event_timeout.is_some() {
                                    Box::pin(async move {
                                        subscription.execute_event_timed(event, with_hooks).await
                                    })
                                } else if with_hooks {
                                    Box::pin(async move {
                                        subscription.execute_event_with_hooks(event, None).await
                                    })
                                } else {
                                    Box::pin(async move {
                                        subscription.execute_event_direct(event, None).await
                                    })
                                };
                            this.advance(SubscriptionEvent::EventReceived, |s| {
                                SubscriptionState::Executing {
                                    source: into_source(s),
                                    execution,
                                }
                            });
                        }
                    },
                    Poll::Ready(Some(Err(error))) => {
                        let mut response = this.runner.source_error(error);
                        this.advance(SubscriptionEvent::SourceFailed, |_| {
                            SubscriptionState::Errored
                        });
                        this.runner.finish_request(Some(&mut response));
                        return Poll::Ready(Some(response));
                    }
                    Poll::Ready(None) => {
                        this.advance(SubscriptionEvent::SourceCompleted, |_| {
                            SubscriptionState::Completed
                        });
                        this.runner.finish_request(None);
                        return Poll::Ready(None);
                    }
                },
                SubscriptionState::Executing { execution, .. } => {
                    match execution.as_mut().poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(response) => {
                            let dispatcher = this.runner.dispatcher();
                            this.advance(SubscriptionEvent::ResponseReady, |s| {
                                SubscriptionState::Streaming {
                                    next: NextEvent::new(into_source(s), dispatcher),
                                }
                            });
                            return Poll::Ready(Some(response));
                        }
                    }
                }
                SubscriptionState::Completed
                | SubscriptionState::Errored
                | SubscriptionState::Cancelled => return Poll::Ready(None),
            }
        }
    }
}

impl<S: Deref<Target = Schema>> Drop for SourceEventMapper<'_, S> {
    fn drop(&mut self) {
        // Cancellation: dropping the response stream drops the source stream
        // and any in-flight event execution here, before anything else the
        // subscription holds (so `on_execute_cancelled` runs before
        // `on_request_cancelled`).
        self.advance(SubscriptionEvent::Cancel, |s| match s {
            SubscriptionState::Completed => SubscriptionState::Completed,
            SubscriptionState::Errored => SubscriptionState::Errored,
            _ => SubscriptionState::Cancelled,
        });
        self.runner.cancel_request();
    }
}

// ---------------------------------------------------------------------------
// Subscribe
// ---------------------------------------------------------------------------

/// Parse, validate and run a GraphQL request as a stream of responses
/// (spec §6.2.3 `Subscribe`; see the [module documentation](self)).
///
/// - A **subscription** operation runs `CreateSourceEventStream` now and
///   returns the response stream: one response per source event.
/// - A **query** or **mutation** executes now; its response is the single
///   item of the returned stream (convenient for transports that accept any
///   operation on a streaming connection). With an active `@defer` or
///   `@stream` (the schema enables
///   [incremental delivery](crate::incremental)), it executes like
///   [`crate::execute_incremental`]: the initial result, then the
///   subsequent payloads.
/// - Any request error (parse, validation, operation selection, variable
///   or argument coercion, an unknown root field, a missing or failing
///   subscribe resolver, a query or mutation without `data`) is returned as
///   `Err` with a response without `data`.
///
/// The request error is returned unboxed, like every [`ExecutionResponse`]:
/// it is the response a transport sends as is.
///
/// `schema` is anything that dereferences to a [`Schema`]: `&Schema` (the
/// stream borrows it) or a shared handle such as `Arc<Schema>` (the stream
/// is `'static` and can be moved to another task).
#[allow(clippy::result_large_err)]
pub async fn subscribe<'s, S>(schema: S, request: ExecutionRequest) -> StreamResult<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    if let Some(budget) = resolve_timeout(request.deadline, request.timeout) {
        return subscribe_timed(schema, request, budget).await;
    }
    let mut no_cancel = None;
    subscribe_inner(schema, request, None, None, None, &mut no_cancel).await
}

#[cold]
#[inline(never)]
#[allow(clippy::result_large_err)]
fn subscribe_timed<'s, S>(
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
        let event_timeout = request.timeout;
        let timer = request.timer.clone();
        let (cancel_guard, cancellation) = CancelGuard::new(Some(budget.deadline));
        request.data.insert(cancellation);
        let setup_timer = timer.clone();
        let mut cancel_slot = Some(cancel_guard);
        let setup = subscribe_inner(
            schema,
            request,
            Some((budget, timer.clone())),
            event_timeout,
            timer,
            &mut cancel_slot,
        );
        let result = TimeoutFuture::new(setup, budget, setup_timer).await;
        match result {
            Ok(Ok(stream)) => {
                if let Some(mut guard) = cancel_slot {
                    if guard.is_cancelled() {
                        guard.cancel();
                    } else {
                        guard.disarm();
                    }
                }
                Ok(stream)
            }
            Ok(Err(resp)) => {
                if let Some(mut guard) = cancel_slot {
                    if guard.is_cancelled() {
                        guard.cancel();
                    } else {
                        guard.disarm();
                    }
                }
                Err(resp)
            }
            Err(_) => {
                if let Some(mut guard) = cancel_slot {
                    guard.cancel();
                }
                Err(request_timeout_response())
            }
        }
    })
}

#[allow(clippy::result_large_err, clippy::too_many_lines)]
async fn subscribe_inner<'s, S>(
    schema: S,
    mut request: ExecutionRequest,
    stream_timeout: Option<(TimeoutBudget, Option<Arc<dyn Timer>>)>,
    event_timeout: Option<Duration>,
    timer: Option<Arc<dyn Timer>>,
    cancel_slot: &mut Option<CancelGuard>,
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
            .union(InstrumentationPhases::SUBSCRIBE)
            .union(InstrumentationPhases::EXECUTE)
            .union(InstrumentationPhases::FIELD),
    ) {
        return Box::pin(subscribe_instrumented(
            schema,
            request,
            masks,
            stream_timeout,
            event_timeout,
            timer,
            cancel_slot,
        ))
        .await;
    }
    let (document, validated_by) = if masks.active.contains(InstrumentationPhases::PARSE) {
        parse_request(&schema, &request, &EMPTY_REQUEST_STATES, masks)?
    } else {
        (
            ParsedDoc::Owned(parse_query_uninstrumented(
                &request.query,
                request.parse_options,
            )?),
            None,
        )
    };
    let (op_index, variables, has_fragments, source, root_info) = {
        let prepared = prepare_operation(
            &schema,
            &document,
            document.as_arc(),
            Some(&request.query),
            &request,
            validated_by,
            &EMPTY_REQUEST_STATES,
            masks,
        )?;
        if prepared.operation.operation_type != ast::OperationType::Subscription {
            if let Some(analysis) = crate::incremental::analyse(&schema, &prepared, &request.data) {
                let index = prepared.index;
                let variables = prepared.variables;
                let timeout = stream_timeout.and_then(|(budget, t)| {
                    cancel_slot.take().map(|cancel| StreamTimeout {
                        budget,
                        timer: t,
                        sleep: None,
                        cancel,
                        emitted_any: false,
                    })
                });
                return Ok(crate::incremental::response_stream(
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
            let root_type = schema
                .root_type(prepared.operation.operation_type)
                .expect("prepare_operation checked the root type");
            let env = OperationEnv::uninstrumented(&request);
            let response = execute_operation_body(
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
            return if response.data.is_some() {
                Ok(ResponseStream::once(response))
            } else {
                Err(response)
            };
        }
        let has_fragments = !prepared.fragments.is_empty();
        let (source, root_info) = create_source_event_stream(
            &schema,
            &request,
            prepared.operation,
            &prepared.fragments,
            &prepared.variables,
            true,
        )
        .await?;
        (
            prepared.index,
            prepared.variables,
            has_fragments,
            source,
            root_info,
        )
    };
    let ExecutionRequest {
        query,
        operation_name,
        mut data,
        local_context,
        extensions,
        resolvers,
        dispatcher,
        event_scope,
        ..
    } = request;
    // Strip the setup-phase `Cancellation` so live subscription events do not
    // observe an expired subscribe-time deadline; each event gets its own fresh
    // `event_timeout` budget instead.
    data.remove::<Cancellation>();
    let dispatcher = dispatcher.filter(|d| d.is_active());
    let runner = if let Some(plan) = root_info.compiled_plan {
        let event_scope = event_scope
            .filter(|scope| !scope.resolver_only())
            .map(|scope| Box::new((scope, data)));
        SubscriptionRunner::Compiled {
            schema,
            plan,
            dispatcher,
            event_scope,
        }
    } else {
        SubscriptionRunner::Dynamic(Arc::new(Subscription {
            schema,
            document,
            query,
            operation_name,
            data,
            local_context,
            extensions,
            resolvers,
            dispatcher,
            instrumentation: None,
            event_scope,
            op_index,
            has_fragments,
            variables,
            root_field: root_info.root_field,
            root_response_name: root_info.root_response_name,
            root_location: root_info.root_location,
            root_event_mode: root_info.root_event_mode,
            event_timeout,
            timer,
        }))
    };
    Ok(ResponseStream::new(SourceEventMapper {
        runner,
        state: SubscriptionState::Created { source },
    }))
}

#[cold]
#[inline(never)]
#[allow(clippy::result_large_err, clippy::too_many_lines)]
async fn subscribe_instrumented<'s, S>(
    schema: S,
    mut request: ExecutionRequest,
    masks: PhaseMasks,
    stream_timeout: Option<(TimeoutBudget, Option<Arc<dyn Timer>>)>,
    event_timeout: Option<Duration>,
    timer: Option<Arc<dyn Timer>>,
    cancel_slot: &mut Option<CancelGuard>,
) -> StreamResult<'s>
where
    S: Deref<Target = Schema> + Send + Sync + 's,
{
    enum SetupOutcome {
        Incremental {
            document: ParsedDoc,
            index: usize,
            variables: OrderedMap<String, Value>,
            analysis: crate::incremental::Analysis,
        },
        Single(ExecutionResponse),
        Error(ExecutionResponse),
        Sub {
            document: ParsedDoc,
            op_index: usize,
            variables: OrderedMap<String, Value>,
            has_fragments: bool,
            source: EventStream,
            root_info: RootFieldInfo,
        },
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
    let effective = effective_masks.active;
    let has_active_request = has_request && effective.contains(InstrumentationPhases::REQUEST);
    let has_subscribe = effective.contains(InstrumentationPhases::SUBSCRIBE);
    let allow_compiled_plan = !effective.intersects(
        InstrumentationPhases::REQUEST
            .union(InstrumentationPhases::EXECUTE)
            .union(InstrumentationPhases::FIELD),
    );

    let outcome = {
        let request_hooks = has_active_request.then(|| {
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

        match parse_request(&schema, &request, &states, effective_masks) {
            Err(mut response) => {
                if let Some(h) = request_hooks {
                    h.finish(Some(&mut response));
                }
                SetupOutcome::Error(response)
            }
            Ok((document, validated_by)) => {
                let step = {
                    match prepare_operation(
                        &schema,
                        &document,
                        document.as_arc(),
                        Some(&request.query),
                        &request,
                        validated_by,
                        &states,
                        effective_masks,
                    ) {
                        Err(response) => Err(response),
                        Ok(prepared) => {
                            if prepared.operation.operation_type == ast::OperationType::Subscription
                            {
                                let has_fragments = !prepared.fragments.is_empty();
                                let sub_res = if has_subscribe {
                                    create_source_event_stream_instrumented(
                                        &schema,
                                        &document,
                                        &request,
                                        &states,
                                        effective_masks.subscribe,
                                        prepared.operation,
                                        &prepared.fragments,
                                        &prepared.variables,
                                        allow_compiled_plan,
                                    )
                                    .await
                                } else {
                                    create_source_event_stream(
                                        &schema,
                                        &request,
                                        prepared.operation,
                                        &prepared.fragments,
                                        &prepared.variables,
                                        allow_compiled_plan,
                                    )
                                    .await
                                };
                                sub_res.map(|(source, root_info)| {
                                    (
                                        None,
                                        None,
                                        Some((
                                            prepared.index,
                                            prepared.variables,
                                            has_fragments,
                                            source,
                                            root_info,
                                        )),
                                    )
                                })
                            } else if let Some(analysis) =
                                crate::incremental::analyse(&schema, &prepared, &request.data)
                            {
                                Ok((
                                    Some((prepared.index, prepared.variables, analysis)),
                                    None,
                                    None,
                                ))
                            } else {
                                let env = OperationEnv {
                                    data: &request.data,
                                    local_context: &request.local_context,
                                    root_field_local: None,
                                    extensions: &request.extensions,
                                    resolvers: request.resolvers.as_deref(),
                                    dispatcher: request.dispatcher.as_ref(),
                                    instrumentations: if effective.is_empty() {
                                        &[]
                                    } else {
                                        request.effective_instrumentations()
                                    },
                                    request_states: &states,
                                    operation_name: request.operation_name.as_deref(),
                                };
                                let response = execute_operation_with_phases(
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
                                Ok((None, Some(response), None))
                            }
                        }
                    }
                };
                match step {
                    Err(mut response) => {
                        if let Some(h) = request_hooks {
                            h.finish(Some(&mut response));
                        }
                        SetupOutcome::Error(response)
                    }
                    Ok((Some((index, variables, analysis)), _, _)) => {
                        if let Some(h) = request_hooks {
                            h.disarm();
                        }
                        SetupOutcome::Incremental {
                            document,
                            index,
                            variables,
                            analysis,
                        }
                    }
                    Ok((_, Some(mut response), _)) => {
                        if let Some(cancel) = request.data.get::<Cancellation>()
                            && cancel.is_cancelled()
                        {
                            cancel.trigger();
                            drop(request_hooks);
                            SetupOutcome::Error(request_timeout_response())
                        } else {
                            if let Some(h) = request_hooks {
                                h.finish(Some(&mut response));
                            }
                            SetupOutcome::Single(response)
                        }
                    }
                    Ok((_, _, Some((op_index, variables, has_fragments, source, root_info)))) => {
                        if let Some(h) = request_hooks {
                            h.disarm();
                        }
                        SetupOutcome::Sub {
                            document,
                            op_index,
                            variables,
                            has_fragments,
                            source,
                            root_info,
                        }
                    }
                    Ok((None, None, None)) => unreachable!(),
                }
            }
        }
    };

    match outcome {
        SetupOutcome::Error(response) => Err(response),
        SetupOutcome::Incremental {
            document,
            index,
            variables,
            analysis,
        } => {
            let timeout = stream_timeout.and_then(|(budget, t)| {
                cancel_slot.take().map(|cancel| StreamTimeout {
                    budget,
                    timer: t,
                    sleep: None,
                    cancel,
                    emitted_any: false,
                })
            });
            Ok(crate::incremental::response_stream(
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
        SetupOutcome::Single(response) => {
            if response.data.is_some() {
                Ok(ResponseStream::once(response))
            } else {
                Err(response)
            }
        }
        SetupOutcome::Sub {
            document,
            op_index,
            variables,
            has_fragments,
            source,
            root_info,
        } => {
            let owned_instrumentations = request.take_owned_instrumentations();
            let ExecutionRequest {
                query,
                operation_name,
                mut data,
                local_context,
                extensions,
                resolvers,
                dispatcher,
                event_scope,
                ..
            } = request;
            data.remove::<Cancellation>();
            // Drop an inactive subscribe-time dispatcher (e.g. a lazy loader scope
            // from which the subscribe resolver took no loader) so source polls need
            // no DispatchDriver wrapper.
            let dispatcher = dispatcher.filter(|d| d.is_active());
            let runner = if let Some(plan) = root_info.compiled_plan {
                // The compiled plan carries all schema indices and error locations and
                // invokes no resolvers or instrumentation: skip resolver-only event
                // scopes and drop `data` when no custom event scope needs it.
                let event_scope = event_scope
                    .filter(|scope| !scope.resolver_only())
                    .map(|scope| Box::new((scope, data)));
                SubscriptionRunner::Compiled {
                    schema,
                    plan,
                    dispatcher,
                    event_scope,
                }
            } else {
                let needs_sub_inst = effective.intersects(
                    InstrumentationPhases::REQUEST
                        .union(InstrumentationPhases::EXECUTE)
                        .union(InstrumentationPhases::FIELD),
                );
                let instrumentation = needs_sub_inst.then(|| {
                    let has_field = effective.contains(InstrumentationPhases::FIELD);
                    let has_field_wrappers = has_field
                        && has_any_field_wrapper(
                            owned_instrumentations.as_slice(),
                            &states,
                            effective_masks.field,
                        );
                    Box::new(SubInstrumentation {
                        instrumentations: owned_instrumentations,
                        active: effective,
                        request_mask: effective_masks.request,
                        execute_mask: effective_masks.execute,
                        field_mask: effective_masks.field,
                        field_cb_mask: effective_masks.field_callbacks,
                        request_states: states,
                        request_started: if has_active_request { started } else { 0 },
                        request_closed: AtomicBool::new(!has_active_request),
                        has_field_wrappers,
                    })
                });
                SubscriptionRunner::Dynamic(Arc::new(Subscription {
                    schema,
                    document,
                    query,
                    operation_name,
                    data,
                    local_context,
                    extensions,
                    resolvers,
                    dispatcher,
                    instrumentation,
                    event_scope,
                    op_index,
                    has_fragments,
                    variables,
                    root_field: root_info.root_field,
                    root_response_name: root_info.root_response_name,
                    root_location: root_info.root_location,
                    root_event_mode: root_info.root_event_mode,
                    event_timeout,
                    timer,
                }))
            };
            Ok(ResponseStream::new(SourceEventMapper {
                runner,
                state: SubscriptionState::Created { source },
            }))
        }
    }
}

/// Instrumented variant of [`create_source_event_stream`] that runs
/// [`Instrumentation::wrap_subscribe`] around `CreateSourceEventStream`.
#[allow(clippy::result_large_err, clippy::too_many_arguments)]
async fn create_source_event_stream_instrumented<'d>(
    schema: &Schema,
    document: &'d ast::Document,
    request: &ExecutionRequest,
    states: &RequestStates,
    subscribe_mask: u64,
    operation: &'d ast::OperationDefinition,
    fragments: &HashMap<String, &'d ast::FragmentDefinition>,
    variables: &OrderedMap<String, Value>,
    allow_compiled_plan: bool,
) -> Result<(EventStream, RootFieldInfo), ExecutionResponse> {
    let sub_ctx = SubscribeContext {
        schema,
        document,
        operation_name: request.operation_name.as_deref(),
        operation,
        variables,
        data: &request.data,
        extensions: &request.extensions,
        request_state: None,
    };
    let root_info_slot = std::sync::Mutex::new(None::<RootFieldInfo>);
    let root_info_ref = &root_info_slot;
    let stream = run_subscribe_chain(
        request.effective_instrumentations(),
        states,
        subscribe_mask,
        sub_ctx,
        move || async move {
            let (stream, info) = create_source_event_stream(
                schema,
                request,
                operation,
                fragments,
                variables,
                allow_compiled_plan,
            )
            .await?;
            *root_info_ref
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(info);
            Ok(stream)
        },
    )
    .await?;

    let root_info = match root_info_slot
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
    {
        Some(info) => info,
        None => resolve_subscription_root_meta(schema, request, operation, fragments, variables)?,
    };
    Ok((stream, root_info))
}

/// Compute [`RootFieldInfo`] from the subscription AST when `wrap_subscribe`
/// short-circuited with a custom [`EventStream`] without invoking the default
/// subscribe resolver.
#[allow(clippy::result_large_err)]
fn resolve_subscription_root_meta<'d>(
    schema: &Schema,
    request: &ExecutionRequest,
    operation: &'d ast::OperationDefinition,
    fragments: &HashMap<String, &'d ast::FragmentDefinition>,
    variables: &OrderedMap<String, Value>,
) -> Result<RootFieldInfo, ExecutionResponse> {
    let source = Some(request.query.as_str());
    let Some(root_type) = schema.subscription_type() else {
        return Err(ExecutionResponse::from_errors(vec![GraphQLError::new(
            "Schema is not configured to execute subscription operation.",
        )]));
    };
    let grouped = collect_fields(
        schema,
        fragments,
        variables,
        root_type,
        &[&operation.selection_set],
    );
    let Some((response_name, nodes)) = grouped.iter().next() else {
        return Err(ExecutionResponse::from_errors(vec![
            GraphQLError::new("The subscription operation selects no root field.")
                .with_span(source, operation.selection_set.span),
        ]));
    };
    let field_node = nodes[0];
    let field_name = field_node.name.as_str();
    let location = source.map(|s| SourceLocation::from_span(s, field_node.span));
    let has_field_resolver = |registry: &crate::ResolverRegistry| {
        registry
            .field_resolver(&root_type.name, field_name)
            .is_some()
    };
    let root_event_mode = if request.resolvers.as_deref().is_some_and(has_field_resolver)
        || has_field_resolver(schema.resolvers())
    {
        RootEventMode::CustomRootResolver
    } else {
        RootEventMode::EventIsValue
    };
    Ok(RootFieldInfo {
        root_field: field_name.to_owned(),
        root_response_name: (*response_name).to_owned(),
        root_location: location,
        root_event_mode,
        compiled_plan: None,
    })
}

struct RootFieldInfo {
    root_field: String,
    root_response_name: String,
    root_location: Option<SourceLocation>,
    root_event_mode: RootEventMode,
    compiled_plan: Option<CompiledSubPlan>,
}

/// Spec `CreateSourceEventStream`: find the root field, coerce its
/// arguments and call its subscribe resolver.
#[allow(clippy::result_large_err, clippy::too_many_lines)]
async fn create_source_event_stream<'d>(
    schema: &Schema,
    request: &ExecutionRequest,
    operation: &'d ast::OperationDefinition,
    fragments: &HashMap<String, &'d ast::FragmentDefinition>,
    variables: &OrderedMap<String, Value>,
    allow_compiled_plan: bool,
) -> Result<(EventStream, RootFieldInfo), ExecutionResponse> {
    let request_error = |errors: Vec<GraphQLError>| ExecutionResponse::from_errors(errors);
    let source = Some(request.query.as_str());
    let Some(root_type) = schema.subscription_type() else {
        return Err(request_error(vec![GraphQLError::new(
            "Schema is not configured to execute subscription operation.",
        )]));
    };
    // Fast path for the common single plain root field (avoids allocating
    // `OrderedMap` and `Vec<&ast::Field>` inside `collect_fields`).
    let single_field_storage;
    let grouped_storage;
    let (response_name, field_nodes, single_root_field): (&str, &[&ast::Field], bool) =
        if operation.selection_set.selections.len() == 1
            && let ast::Selection::Field(field) = &operation.selection_set.selections[0]
            && field.directives.is_empty()
        {
            let rname = field
                .alias
                .as_ref()
                .map_or_else(|| field.name.as_str(), ast::Name::as_str);
            single_field_storage = [field];
            (rname, &single_field_storage, true)
        } else {
            grouped_storage = collect_fields(
                schema,
                fragments,
                variables,
                root_type,
                &[&operation.selection_set],
            );
            let Some((rname, nodes)) = grouped_storage.iter().next() else {
                return Err(request_error(vec![
                    GraphQLError::new("The subscription operation selects no root field.")
                        .with_span(source, operation.selection_set.span),
                ]));
            };
            (*rname, nodes.as_slice(), grouped_storage.len() == 1)
        };
    let field_node = field_nodes[0];
    let field_name = field_node.name.as_str();
    let mut locator = source.map(SourceLocator::new);
    let location = locator.as_mut().map(|loc| loc.locate(field_node.span));
    let path = [PathSegment::Field(response_name.to_owned())];
    let located = |error: FieldError| error.into_graphql_error(location, path.to_vec());

    let Some(field_def) = schema.get_object_field_def(root_type, field_name) else {
        return Err(request_error(vec![
            GraphQLError::new(format!(
                "The subscription field \"{field_name}\" is not defined."
            ))
            .with_span(source, field_node.span),
        ]));
    };

    let arguments = if field_def.arguments.is_empty() {
        OrderedMap::new()
    } else {
        match coerce_argument_values(
            schema,
            &field_def.arguments,
            &field_node.arguments,
            variables,
            source,
        ) {
            Ok(arguments) => arguments,
            Err(mut error) => {
                if error.locations.is_empty() {
                    error.locations.extend(location);
                }
                error.path = path.to_vec();
                return Err(request_error(vec![*error]));
            }
        }
    };

    let registered = |registry: &crate::ResolverRegistry| {
        registry
            .subscription_resolver(&root_type.name, field_name)
            .cloned()
    };
    let resolver = request
        .resolvers
        .as_deref()
        .and_then(registered)
        .or_else(|| registered(schema.resolvers()));
    let Some(resolver) = resolver else {
        return Err(request_error(vec![located(FieldError::new(format!(
            "Subscription field \"{}.{field_name}\" has no subscribe resolver.",
            root_type.name
        )))]));
    };
    let has_field_resolver = |registry: &crate::ResolverRegistry| {
        registry
            .field_resolver(&root_type.name, field_name)
            .is_some()
    };
    let root_event_mode = if request.resolvers.as_deref().is_some_and(has_field_resolver)
        || has_field_resolver(schema.resolvers())
    {
        RootEventMode::CustomRootResolver
    } else {
        RootEventMode::EventIsValue
    };

    let errors = ErrorSink::new(source);
    let response_headers = crate::ResponseHeaderSink::new();
    let result = {
        let ctx = ResolveContext {
            schema,
            parent: &request.root_value,
            parent_type: root_type,
            field_def,
            field_node,
            field_nodes,
            arguments: &arguments,
            variables,
            path: &path,
            data: &request.data,
            local_context: &request.local_context,
            operation,
            fragments,
            errors: &errors,
            response_headers: &response_headers,
        };
        match resolver.subscribe(ctx) {
            SubscribeFuture::Ready(result) => result,
            SubscribeFuture::Pending(fut) => match &request.dispatcher {
                Some(dispatcher) => DispatchDriver::new(fut, Arc::clone(dispatcher)).await,
                None => fut.await,
            },
        }
    };
    let stream = match result {
        Ok(stream) => stream,
        Err(error) => {
            // Errors the resolver reported through the context, then its own.
            let mut all = errors.into_errors();
            all.push(located(error));
            return Err(request_error(all));
        }
    };

    // Compiled plan or general executor, decided once per subscription (the
    // variables are fixed for its life, so `@skip`/`@include` are evaluated
    // here): no root field resolver mapping the event, no instrumentation
    // (field timing and depth/complexity limits included), and
    // `try_compile` finds no field resolver, child field arguments,
    // abstract type, nested list, unknown field or nesting beyond its depth
    // limit. Checked against the executor by
    // `tests/subscription_plan_equivalence.rs`.
    let probe = request.data.get::<__private::SubscriptionPlanProbe>();
    let compiled_plan = if root_event_mode == RootEventMode::EventIsValue
        && allow_compiled_plan
        && single_root_field
        && !probe.is_some_and(|p| p.force_dynamic)
    {
        CompiledSubPlan::try_compile(
            schema,
            request.resolvers.as_deref(),
            locator.as_mut(),
            fragments,
            variables,
            root_type,
            response_name,
            field_def,
            field_nodes,
            location,
        )
    } else {
        None
    };
    if let Some(probe) = probe {
        probe.record(compiled_plan.is_some());
    }

    let (root_field, root_response_name) = if compiled_plan.is_some() {
        (String::new(), String::new())
    } else {
        (field_name.to_owned(), response_name.to_owned())
    };

    Ok((
        stream,
        RootFieldInfo {
            root_field,
            root_response_name,
            root_location: location,
            root_event_mode,
            compiled_plan,
        },
    ))
}

/// Test support for checking the compiled subscription plan against the
/// general executor. Not part of the public API: no stability guarantees.
#[doc(hidden)]
pub mod __private {
    use std::sync::atomic::{AtomicU8, Ordering};

    /// Inserted into [`ExecutionRequest::data`](crate::ExecutionRequest)
    /// (with `RequestData::insert_arc`, keeping a handle), it records which
    /// per-event execution path [`subscribe`](super::subscribe) chose and can
    /// force the general executor for a selection the compiled plan would
    /// otherwise run, so both paths can be compared on the same request.
    #[derive(Debug, Default)]
    pub struct SubscriptionPlanProbe {
        /// Run every event through the general executor.
        pub force_dynamic: bool,
        /// 0 = not subscribed yet, 1 = dynamic, 2 = compiled.
        chosen: AtomicU8,
    }

    impl SubscriptionPlanProbe {
        /// A probe that leaves the path choice to `subscribe`.
        pub const fn observe() -> Self {
            Self {
                force_dynamic: false,
                chosen: AtomicU8::new(0),
            }
        }

        /// A probe that forces the general executor.
        pub const fn force_dynamic() -> Self {
            Self {
                force_dynamic: true,
                chosen: AtomicU8::new(0),
            }
        }

        pub(crate) fn record(&self, compiled: bool) {
            self.chosen
                .store(if compiled { 2 } else { 1 }, Ordering::SeqCst);
        }

        /// `Some(true)` when the compiled plan runs each event, `Some(false)`
        /// for the general executor, `None` before `CreateSourceEventStream`
        /// finished.
        pub fn compiled(&self) -> Option<bool> {
            match self.chosen.load(Ordering::SeqCst) {
                1 => Some(false),
                2 => Some(true),
                _ => None,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        EventLocalPlan, EventTreeShape, RootEventMode, RoutedEventLocal, event_local_plan,
    };
    use crate::local_context::{LocalContext, LocalContextTree, LocalContextUpdate};
    use crate::map::OrderedMap;

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct KeyA(u8);

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct KeyB(u8);

    /// Pins every one of the 8 `(RootEventMode, EventTreeShape)` pairs of
    /// `event_local_plan` against `RoutePlan(mode, shape)` in
    /// `crates/artemis-core/spec/SubscriptionEventLocal.tla`.
    #[test]
    fn event_local_plan_agrees_with_spec_on_every_pair() {
        use EventLocalPlan as P;
        use EventTreeShape as S;
        use RootEventMode as M;

        let table: &[(M, S, P)] = &[
            (M::EventIsValue, S::None, P::InheritOnly),
            (M::EventIsValue, S::ScopedOnly, P::ApplyNodeOnly),
            (M::EventIsValue, S::ListOnly, P::InheritWithRootItems),
            (M::EventIsValue, S::ScopedList, P::ApplyNodeWithRootItems),
            (M::CustomRootResolver, S::None, P::InheritOnly),
            (M::CustomRootResolver, S::ScopedOnly, P::ApplyNodeOnly),
            (M::CustomRootResolver, S::ListOnly, P::InheritOnly),
            (M::CustomRootResolver, S::ScopedList, P::ApplyNodeOnly),
        ];

        assert_eq!(table.len(), 8, "2 modes x 4 canonical shapes");
        for &(mode, shape, expected) in table {
            assert_eq!(
                event_local_plan(mode, shape),
                expected,
                "mismatch for ({mode:?}, {shape:?})"
            );
        }
    }

    /// Verifies `RoutedEventLocal::route` canonicalizes non-canonical trees
    /// (empty `ExtendMany`, all-`None` item slices) and never leaks
    /// `root_field_local` under `CustomRootResolver`.
    #[test]
    fn routed_event_local_canonicalizes_and_enforces_mode() {
        let base = LocalContext::new().with(KeyA(1)).with(KeyB(1));

        // Non-canonical empty ExtendMany collapses to InheritOnly.
        let r = RoutedEventLocal::route(
            &base,
            RootEventMode::EventIsValue,
            Some(Box::new(LocalContextTree::scoped(
                LocalContextUpdate::ExtendMany(OrderedMap::new()),
            ))),
        );
        assert!(matches!(r, RoutedEventLocal::InheritOnly));
        assert!(r.root_field_local("items").is_none());

        // Non-canonical all-None List collapses to InheritOnly.
        let r = RoutedEventLocal::route(
            &base,
            RootEventMode::EventIsValue,
            Some(Box::new(LocalContextTree::List(Box::new([None, None])))),
        );
        assert!(matches!(r, RoutedEventLocal::InheritOnly));
        assert!(r.root_field_local("items").is_none());

        // Non-canonical Scoped with all-None items collapses to ApplyNodeOnly.
        let r = RoutedEventLocal::route(
            &base,
            RootEventMode::EventIsValue,
            Some(Box::new(LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(KeyA(2)),
                items: Some(Box::new([None, None])),
            })),
        );
        assert!(matches!(r, RoutedEventLocal::ApplyNodeOnly(_)));
        assert_eq!(r.env_local(&base).get::<KeyA>(), Some(&KeyA(2)));
        assert!(r.root_field_local("items").is_none());

        // Canonical ScopedList under EventIsValue produces ApplyNodeWithRootItems
        // with a pure List tree for root_field_local (never Scoped).
        let item0 = Some(LocalContextTree::scoped(LocalContextUpdate::extend(KeyB(
            3,
        ))));
        let r = RoutedEventLocal::route(
            &base,
            RootEventMode::EventIsValue,
            Some(Box::new(LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(KeyA(2)),
                items: Some(Box::new([item0.clone(), None])),
            })),
        );
        assert!(matches!(
            r,
            RoutedEventLocal::ApplyNodeWithRootItems {
                root_items: LocalContextTree::List(_),
                ..
            }
        ));
        assert_eq!(r.env_local(&base).get::<KeyA>(), Some(&KeyA(2)));
        assert!(r.root_field_local("items").is_some());

        // Same ScopedList under CustomRootResolver produces ApplyNodeOnly (no root_field_local).
        let r = RoutedEventLocal::route(
            &base,
            RootEventMode::CustomRootResolver,
            Some(Box::new(LocalContextTree::Scoped {
                update: LocalContextUpdate::extend(KeyA(2)),
                items: Some(Box::new([item0, None])),
            })),
        );
        assert!(matches!(r, RoutedEventLocal::ApplyNodeOnly(_)));
        assert_eq!(r.env_local(&base).get::<KeyA>(), Some(&KeyA(2)));
        assert!(r.root_field_local("mapped").is_none());
    }
}
