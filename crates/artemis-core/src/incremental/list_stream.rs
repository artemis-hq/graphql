//! List-stream resolvers: list fields whose items are produced by a stream.
//!
//! A [`ListStreamResolver`] returns an [`ItemStream`] instead of a complete
//! list (graphql-js' async iterables, graphql-java's `Publisher`-returning
//! list fetchers). What happens to the stream depends on how the field is
//! executed:
//!
//! - With an active `@stream` under incremental execution
//!   ([`crate::execute_incremental`]), the first `initialCount` items are
//!   awaited for the initial result and every later item is delivered in its
//!   own payload as the stream produces it. When the response stream is
//!   dropped (the client went away) or the list becomes unreachable (a null
//!   bubbled above it, its deferred fragment failed), the item stream is
//!   dropped at once: that is the early-termination signal (graphql-js
//!   calls `return()` on the iterator).
//! - Everywhere else (no `@stream`, [`crate::execute`], subscriptions), the
//!   stream is collected into a list before the field completes, so the
//!   field behaves like one with an ordinary [`crate::FieldResolver`].
//!
//! An `Err` item ends the stream with a field error at the list field (like
//! an iterator that throws).
//!
//! ```
//! use artemis_core::incremental::{ItemStream, item_stream};
//! use artemis_core::{ExecutionRequest, SchemaBuilder, Value, execute, subscription};
//!
//! let schema = SchemaBuilder::new()
//!     .add_sdl("type Query { numbers(to: Int!): [Int!]! }")
//!     .sync_list_stream("Query", "numbers", |ctx| {
//!         let to = ctx.arg_value("to").and_then(Value::as_i64).unwrap_or(0);
//!         Ok(item_stream(subscription::iter((1..=to).map(|i| Ok(Value::Int(i))))))
//!     })
//!     .build()
//!     .unwrap();
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! let response = rt.block_on(execute(&schema, ExecutionRequest::new("{ numbers(to: 3) }")));
//! assert_eq!(response.to_json_string(), r#"{"data":{"numbers":[1,2,3]}}"#);
//! # let _: Option<ItemStream> = None;
//! ```

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use futures_core::Stream;

use crate::error::FieldError;
use crate::local_context::{ResolvedListBuilder, ResolvedValue};
use crate::resolver::{BoxFuture, FieldResolver, ResolveContext, ResolveFuture};
use crate::timeout::{Cancellation, REQUEST_TIMEOUT_MESSAGE};
use crate::value::Value;

/// The items of a list stream: boxed, `Send` and `'static` (it can outlive
/// the resolver call and the payload that started it). Each item is one list
/// item ([`ResolvedValue`], carrying the [`Value`] and optional per-item local
/// context), or an error that ends the list.
pub type ItemStream =
    Pin<Box<dyn Stream<Item = Result<ResolvedValue, FieldError>> + Send + 'static>>;

/// Box any suitable stream of [`Value`] items as an [`ItemStream`].
pub fn item_stream<S>(stream: S) -> ItemStream
where
    S: Stream<Item = Result<Value, FieldError>> + Send + 'static,
{
    Box::pin(crate::subscription::MapResolvedStream(Box::pin(stream)))
}

/// Box any suitable stream of [`ResolvedValue`] items (carrying optional
/// per-item local context) as an [`ItemStream`].
pub fn scoped_item_stream<S>(stream: S) -> ItemStream
where
    S: Stream<Item = Result<ResolvedValue, FieldError>> + Send + 'static,
{
    Box::pin(stream)
}

/// Return value of [`ListStreamResolver::resolve_stream`]: the item stream,
/// created synchronously or by an async setup.
pub enum ListStreamFuture<'a> {
    /// The item stream (or the field error) is available immediately.
    Ready(Result<ItemStream, FieldError>),
    /// An async setup producing the item stream (or the field error).
    Pending(BoxFuture<'a, Result<ItemStream, FieldError>>),
}

impl<'a> ListStreamFuture<'a> {
    /// Wrap an async setup future.
    pub fn pending<F>(fut: F) -> Self
    where
        F: Future<Output = Result<ItemStream, FieldError>> + Send + 'a,
    {
        Self::Pending(Box::pin(fut))
    }
}

/// Resolves a list field to a stream of items (a list stream): the
/// resolver-side counterpart of `@stream`. See the [module docs](self).
///
/// It receives the same [`ResolveContext`] as a [`FieldResolver`]. An error
/// returned here is a field error for the list field.
pub trait ListStreamResolver: Send + Sync {
    /// Create the item stream for one execution of the field.
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a>;

    /// Convert into a shared trait object without double-wrapping an existing
    /// [`Arc`].
    #[doc(hidden)]
    #[inline]
    fn into_shared(self) -> Arc<dyn ListStreamResolver>
    where
        Self: Sized + 'static,
    {
        Arc::new(self)
    }
}

impl<T: ListStreamResolver> ListStreamResolver for Arc<T> {
    #[inline]
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        (**self).resolve_stream(ctx)
    }

    #[inline]
    fn into_shared(self) -> Arc<dyn ListStreamResolver>
    where
        Self: Sized + 'static,
    {
        self
    }
}

impl ListStreamResolver for Arc<dyn ListStreamResolver> {
    #[inline]
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        (**self).resolve_stream(ctx)
    }

    #[inline]
    fn into_shared(self) -> Arc<dyn ListStreamResolver>
    where
        Self: Sized + 'static,
    {
        self
    }
}

/// Adapter wrapping a synchronous closure as a [`ListStreamResolver`].
pub struct SyncListStreamer<F>(pub F);

impl<F> ListStreamResolver for SyncListStreamer<F>
where
    F: Fn(ResolveContext<'_>) -> Result<ItemStream, FieldError> + Send + Sync,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        ListStreamFuture::Ready((self.0)(ctx))
    }
}

/// Adapter wrapping an async closure as a [`ListStreamResolver`].
pub struct AsyncListStreamer<F>(pub F);

impl<F, Fut> ListStreamResolver for AsyncListStreamer<F>
where
    F: Fn(ResolveContext<'_>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<ItemStream, FieldError>> + Send + 'static,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        ListStreamFuture::Pending(Box::pin((self.0)(ctx)))
    }
}

#[cold]
#[inline(never)]
fn timeout_field_error() -> FieldError {
    FieldError::new(REQUEST_TIMEOUT_MESSAGE)
        .with_extension("code", Value::from(crate::codes::REQUEST_TIMEOUT))
}

/// The [`FieldResolver`] registered for a list-stream field: collects the
/// whole stream into a list (how the field executes without an active
/// `@stream`).
pub(crate) struct CollectListStream(pub(crate) Arc<dyn ListStreamResolver>);

/// Explicit lifecycle phase of [`CollectStreamFuture`].
///
/// The pure transition table [`collect_transition`] is model-checked by
/// `crates/artemis-core/spec/CollectListStream.tla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CollectPhase {
    /// Waiting for an async [`ListStreamFuture::Pending`] setup future to
    /// produce the [`ItemStream`].
    AwaitingStream,
    /// Draining items from the active [`ItemStream`] into a
    /// [`ResolvedListBuilder`].
    Polling,
    /// Terminal state: returned `Poll::Ready(Ok/Err)` (including cooperative
    /// cancellation), unwound on panic, or dropped. Owns no setup future,
    /// stream, or builder; polling again panics.
    Done,
}

/// Events driving [`collect_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CollectEvent {
    /// `Future::poll` entered while cooperative cancellation is not active.
    PollEntered,
    /// Cooperative `Cancellation::is_cancelled()` observed at a poll or drain
    /// boundary.
    CancelObserved,
    /// `setup_fut.poll(cx)` returned `Poll::Pending`.
    SetupPending,
    /// `setup_fut.poll(cx)` returned `Poll::Ready(Ok(stream))`.
    SetupReadyOk,
    /// `setup_fut.poll(cx)` returned `Poll::Ready(Err(err))`.
    SetupReadyErr,
    /// `drain_ready` returned [`DrainOutcome::Pending`].
    StreamPending,
    /// `drain_ready` returned [`DrainOutcome::Exhausted`].
    StreamExhausted,
    /// `drain_ready` returned [`DrainOutcome::Error`].
    StreamError,
    /// User setup future, `size_hint`, `poll_next`, or `builder.push` unwound.
    PanicUnwind,
    /// [`CollectStreamFuture`] is being dropped.
    Drop,
}

/// Side effect prescribed by [`collect_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CollectAction {
    /// Poll the owned `setup_fut`.
    PollSetup,
    /// Drain ready items from the owned `stream` into `builder`.
    DrainStream,
    /// Restore the active state variant and return `Poll::Pending`.
    RestoreAndPend,
    /// Drop `stream` and return `Poll::Ready(Ok(builder.into_resolved()))`.
    ReturnOk,
    /// Drop any owned `setup_fut`, `stream`, and `builder`, and return
    /// `Poll::Ready(Err(err))`.
    ReturnErr,
    /// Drop any owned `setup_fut`, `stream`, and `builder`, enter `Done`, and
    /// return `Poll::Ready(Err(timeout_field_error()))`.
    ReturnCancelled,
    /// State was already moved to `Done` before polling; drop local resources
    /// during unwind.
    DisposeOnUnwind,
    /// Drop active resources on `Drop`.
    DropResources,
    /// No state or resources left to release.
    Noop,
    /// Panic because a completed, cancelled, or unwound `CollectStreamFuture`
    /// was polled again.
    PanicPolledAfterDone,
    /// Impossible `(CollectPhase, CollectEvent)` pair.
    Invalid,
}

/// Pure transition table for [`CollectStreamFuture`].
///
/// Mirrored row-for-row by `CollectTransition(p, ev)` in
/// `crates/artemis-core/spec/CollectListStream.tla`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn collect_transition(
    phase: CollectPhase,
    event: CollectEvent,
) -> (CollectPhase, CollectAction) {
    match phase {
        CollectPhase::AwaitingStream => match event {
            CollectEvent::PollEntered => (CollectPhase::AwaitingStream, CollectAction::PollSetup),
            CollectEvent::CancelObserved => (CollectPhase::Done, CollectAction::ReturnCancelled),
            CollectEvent::SetupPending => {
                (CollectPhase::AwaitingStream, CollectAction::RestoreAndPend)
            }
            CollectEvent::SetupReadyOk => (CollectPhase::Polling, CollectAction::DrainStream),
            CollectEvent::SetupReadyErr => (CollectPhase::Done, CollectAction::ReturnErr),
            CollectEvent::StreamPending
            | CollectEvent::StreamExhausted
            | CollectEvent::StreamError => (CollectPhase::AwaitingStream, CollectAction::Invalid),
            CollectEvent::PanicUnwind => (CollectPhase::Done, CollectAction::DisposeOnUnwind),
            CollectEvent::Drop => (CollectPhase::Done, CollectAction::DropResources),
        },
        CollectPhase::Polling => match event {
            CollectEvent::PollEntered => (CollectPhase::Polling, CollectAction::DrainStream),
            CollectEvent::CancelObserved => (CollectPhase::Done, CollectAction::ReturnCancelled),
            CollectEvent::SetupPending
            | CollectEvent::SetupReadyOk
            | CollectEvent::SetupReadyErr => (CollectPhase::Polling, CollectAction::Invalid),
            CollectEvent::StreamPending => (CollectPhase::Polling, CollectAction::RestoreAndPend),
            CollectEvent::StreamExhausted => (CollectPhase::Done, CollectAction::ReturnOk),
            CollectEvent::StreamError => (CollectPhase::Done, CollectAction::ReturnErr),
            CollectEvent::PanicUnwind => (CollectPhase::Done, CollectAction::DisposeOnUnwind),
            CollectEvent::Drop => (CollectPhase::Done, CollectAction::DropResources),
        },
        CollectPhase::Done => match event {
            CollectEvent::PollEntered | CollectEvent::CancelObserved => {
                (CollectPhase::Done, CollectAction::PanicPolledAfterDone)
            }
            CollectEvent::SetupPending
            | CollectEvent::SetupReadyOk
            | CollectEvent::SetupReadyErr
            | CollectEvent::StreamPending
            | CollectEvent::StreamExhausted
            | CollectEvent::StreamError
            | CollectEvent::PanicUnwind => (CollectPhase::Done, CollectAction::Invalid),
            CollectEvent::Drop => (CollectPhase::Done, CollectAction::Noop),
        },
    }
}

/// Outcome of draining all currently ready items from an [`ItemStream`].
enum DrainOutcome {
    /// Stream reached `Poll::Ready(None)` (all items collected).
    Exhausted,
    /// Stream yielded `Poll::Ready(Some(Err(err)))`.
    Error(FieldError),
    /// Stream yielded `Poll::Pending`.
    Pending,
    /// Cooperative [`Cancellation`] was observed before polling the next item.
    Cancelled,
}

/// Most items reserved up front from an [`ItemStream`]'s `size_hint`.
const MAX_RESERVED_ITEMS: usize = 1024;

/// An empty builder sized from `stream`'s `size_hint`, up to
/// [`MAX_RESERVED_ITEMS`].
///
/// The lower bound is only a hint and may be `usize::MAX` (an unbounded
/// iterator that ends with an `Err` item or is stopped by a timeout), so
/// reserving all of it could panic or exhaust memory before the first poll.
fn builder_for(stream: &ItemStream) -> ResolvedListBuilder {
    ResolvedListBuilder::with_capacity(stream.size_hint().0.min(MAX_RESERVED_ITEMS))
}

/// Drain whatever `stream` has ready now into `builder`, stopping immediately
/// if cooperative `cancellation` is observed before a poll.
fn drain_ready(
    stream: &mut ItemStream,
    builder: &mut ResolvedListBuilder,
    cx: &mut Context<'_>,
    cancellation: Option<&Cancellation>,
) -> DrainOutcome {
    loop {
        if cancellation.is_some_and(Cancellation::is_cancelled) {
            return DrainOutcome::Cancelled;
        }
        match stream.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(item))) => builder.push(item),
            Poll::Ready(Some(Err(err))) => return DrainOutcome::Error(err),
            Poll::Ready(None) => return DrainOutcome::Exhausted,
            Poll::Pending => return DrainOutcome::Pending,
        }
    }
}

/// Resource-owning state backing [`CollectStreamFuture`].
enum CollectState<'a> {
    /// Waiting for an async `ListStreamFuture::Pending` setup future.
    AwaitingStream(BoxFuture<'a, Result<ItemStream, FieldError>>),
    /// Actively draining `stream` into `builder`.
    Polling {
        stream: ItemStream,
        builder: ResolvedListBuilder,
    },
    /// Terminal state: holds no resources; re-polling panics.
    Done,
}

impl CollectState<'_> {
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn phase(&self) -> CollectPhase {
        match self {
            Self::AwaitingStream(_) => CollectPhase::AwaitingStream,
            Self::Polling { .. } => CollectPhase::Polling,
            Self::Done => CollectPhase::Done,
        }
    }
}

/// Explicit state-machine future collecting a [`ListStreamResolver`]'s output
/// into a [`ResolvedValue`] list.
///
/// Moves the active [`CollectState`] out via `std::mem::replace(&mut self.state,
/// CollectState::Done)` before invoking any user future or stream, so:
/// - `ItemStream` and `ResolvedListBuilder` drop immediately on `Ready(Ok)`,
///   `Ready(Err)`, cooperative cancellation, and panic unwind (never held while
///   sibling futures remain pending);
/// - re-polling after `Ready(Ok/Err)` (including cancellation) or a caught
///   panic traps cleanly on `Done` without touching the exhausted, errored,
///   cancelled, or panicked stream or setup future;
/// - async setup (`ListStreamFuture::Pending`) drains the produced stream using
///   the real task `Context` with a single heap allocation.
struct CollectStreamFuture<'a> {
    state: CollectState<'a>,
    cancellation: Option<Cancellation>,
}

impl<'a> CollectStreamFuture<'a> {
    #[inline]
    fn awaiting(
        fut: BoxFuture<'a, Result<ItemStream, FieldError>>,
        cancellation: Option<Cancellation>,
    ) -> Self {
        Self {
            state: CollectState::AwaitingStream(fut),
            cancellation,
        }
    }

    #[inline]
    fn polling(
        stream: ItemStream,
        builder: ResolvedListBuilder,
        cancellation: Option<Cancellation>,
    ) -> Self {
        Self {
            state: CollectState::Polling { stream, builder },
            cancellation,
        }
    }

    #[inline]
    fn is_cancelled(&self) -> bool {
        self.cancellation
            .as_ref()
            .is_some_and(Cancellation::is_cancelled)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll_setup(
        &mut self,
        phase: CollectPhase,
        mut fut: BoxFuture<'a, Result<ItemStream, FieldError>>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResolvedValue, FieldError>> {
        let mut panic_guard = CollectPanicGuard::arm(phase);
        let poll_res = fut.as_mut().poll(cx);
        panic_guard.disarm();

        match poll_res {
            Poll::Pending => {
                let ev = if self.is_cancelled() {
                    CollectEvent::CancelObserved
                } else {
                    CollectEvent::SetupPending
                };
                let (next, act) = collect_transition(phase, ev);
                match act {
                    CollectAction::RestoreAndPend => {
                        debug_assert_eq!(next, CollectPhase::AwaitingStream);
                        self.state = CollectState::AwaitingStream(fut);
                        Poll::Pending
                    }
                    CollectAction::ReturnCancelled => {
                        debug_assert_eq!(next, CollectPhase::Done);
                        drop(fut);
                        Poll::Ready(Err(timeout_field_error()))
                    }
                    CollectAction::PollSetup
                    | CollectAction::DrainStream
                    | CollectAction::ReturnOk
                    | CollectAction::ReturnErr
                    | CollectAction::DisposeOnUnwind
                    | CollectAction::DropResources
                    | CollectAction::Noop
                    | CollectAction::PanicPolledAfterDone
                    | CollectAction::Invalid => {
                        unreachable!("unexpected action after SetupPending: {act:?}")
                    }
                }
            }
            Poll::Ready(Err(err)) => {
                let (next, act) = collect_transition(phase, CollectEvent::SetupReadyErr);
                debug_assert_eq!((next, act), (CollectPhase::Done, CollectAction::ReturnErr));
                drop(fut);
                Poll::Ready(Err(err))
            }
            Poll::Ready(Ok(stream)) => {
                drop(fut);
                let (next, act) = collect_transition(phase, CollectEvent::SetupReadyOk);
                debug_assert_eq!(
                    (next, act),
                    (CollectPhase::Polling, CollectAction::DrainStream)
                );
                if self.is_cancelled() {
                    let (c_next, c_act) = collect_transition(next, CollectEvent::CancelObserved);
                    debug_assert_eq!(
                        (c_next, c_act),
                        (CollectPhase::Done, CollectAction::ReturnCancelled)
                    );
                    drop(stream);
                    return Poll::Ready(Err(timeout_field_error()));
                }
                let mut size_guard = CollectPanicGuard::arm(next);
                let builder = builder_for(&stream);
                size_guard.disarm();
                self.poll_drain(next, stream, builder, cx)
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll_drain(
        &mut self,
        phase: CollectPhase,
        mut stream: ItemStream,
        mut builder: ResolvedListBuilder,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResolvedValue, FieldError>> {
        let mut panic_guard = CollectPanicGuard::arm(phase);
        let outcome = drain_ready(&mut stream, &mut builder, cx, self.cancellation.as_ref());
        panic_guard.disarm();

        match outcome {
            DrainOutcome::Exhausted => {
                let (next, act) = collect_transition(phase, CollectEvent::StreamExhausted);
                debug_assert_eq!((next, act), (CollectPhase::Done, CollectAction::ReturnOk));
                drop(stream);
                Poll::Ready(Ok(builder.into_resolved()))
            }
            DrainOutcome::Error(err) => {
                let (next, act) = collect_transition(phase, CollectEvent::StreamError);
                debug_assert_eq!((next, act), (CollectPhase::Done, CollectAction::ReturnErr));
                drop(stream);
                drop(builder);
                Poll::Ready(Err(err))
            }
            DrainOutcome::Cancelled => {
                let (next, act) = collect_transition(phase, CollectEvent::CancelObserved);
                debug_assert_eq!(
                    (next, act),
                    (CollectPhase::Done, CollectAction::ReturnCancelled)
                );
                drop(stream);
                drop(builder);
                Poll::Ready(Err(timeout_field_error()))
            }
            DrainOutcome::Pending => {
                let ev = if self.is_cancelled() {
                    CollectEvent::CancelObserved
                } else {
                    CollectEvent::StreamPending
                };
                let (next, act) = collect_transition(phase, ev);
                match act {
                    CollectAction::RestoreAndPend => {
                        debug_assert_eq!(next, CollectPhase::Polling);
                        self.state = CollectState::Polling { stream, builder };
                        Poll::Pending
                    }
                    CollectAction::ReturnCancelled => {
                        debug_assert_eq!(next, CollectPhase::Done);
                        drop(stream);
                        drop(builder);
                        Poll::Ready(Err(timeout_field_error()))
                    }
                    CollectAction::PollSetup
                    | CollectAction::DrainStream
                    | CollectAction::ReturnOk
                    | CollectAction::ReturnErr
                    | CollectAction::DisposeOnUnwind
                    | CollectAction::DropResources
                    | CollectAction::Noop
                    | CollectAction::PanicPolledAfterDone
                    | CollectAction::Invalid => {
                        unreachable!("unexpected action after StreamPending: {act:?}")
                    }
                }
            }
        }
    }
}

/// Debug-only guard asserting that any unwind inside user setup/stream code
/// corresponds to a valid `PanicUnwind -> (Done, DisposeOnUnwind)` transition.
enum CollectPanicGuard {
    Armed(CollectPhase),
    Disarmed,
}

impl CollectPanicGuard {
    #[inline]
    const fn arm(phase: CollectPhase) -> Self {
        Self::Armed(phase)
    }

    #[inline]
    fn disarm(&mut self) {
        *self = Self::Disarmed;
    }
}

impl Drop for CollectPanicGuard {
    fn drop(&mut self) {
        if let Self::Armed(phase) = *self
            && std::thread::panicking()
        {
            let (next, action) = collect_transition(phase, CollectEvent::PanicUnwind);
            debug_assert_eq!(
                (next, action),
                (CollectPhase::Done, CollectAction::DisposeOnUnwind)
            );
        }
    }
}

impl Drop for CollectStreamFuture<'_> {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn drop(&mut self) {
        let state = std::mem::replace(&mut self.state, CollectState::Done);
        let (next, action) = collect_transition(state.phase(), CollectEvent::Drop);
        debug_assert_eq!(next, CollectPhase::Done);
        match action {
            CollectAction::DropResources | CollectAction::Noop => drop(state),
            CollectAction::PollSetup
            | CollectAction::DrainStream
            | CollectAction::RestoreAndPend
            | CollectAction::ReturnOk
            | CollectAction::ReturnErr
            | CollectAction::ReturnCancelled
            | CollectAction::DisposeOnUnwind
            | CollectAction::PanicPolledAfterDone
            | CollectAction::Invalid => unreachable!("unexpected action in Drop: {action:?}"),
        }
    }
}

impl Future for CollectStreamFuture<'_> {
    type Output = Result<ResolvedValue, FieldError>;

    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        // Move active state out before polling any user future or stream:
        // on panic unwind `this.state` is already `Done` and local resources
        // drop immediately.
        let state = std::mem::replace(&mut this.state, CollectState::Done);
        let phase = state.phase();
        let entry_event = if this.is_cancelled() {
            CollectEvent::CancelObserved
        } else {
            CollectEvent::PollEntered
        };
        let (phase, action) = collect_transition(phase, entry_event);

        match action {
            CollectAction::PanicPolledAfterDone => {
                debug_assert_eq!(phase, CollectPhase::Done);
                panic!("CollectStreamFuture polled after completion");
            }
            CollectAction::ReturnCancelled => {
                debug_assert_eq!(phase, CollectPhase::Done);
                drop(state);
                Poll::Ready(Err(timeout_field_error()))
            }
            CollectAction::PollSetup => {
                let CollectState::AwaitingStream(fut) = state else {
                    unreachable!("PollSetup only produced from AwaitingStream");
                };
                this.poll_setup(phase, fut, cx)
            }
            CollectAction::DrainStream => {
                let CollectState::Polling { stream, builder } = state else {
                    unreachable!("DrainStream only produced from Polling");
                };
                this.poll_drain(phase, stream, builder, cx)
            }
            CollectAction::RestoreAndPend
            | CollectAction::ReturnOk
            | CollectAction::ReturnErr
            | CollectAction::DisposeOnUnwind
            | CollectAction::DropResources
            | CollectAction::Noop
            | CollectAction::Invalid => {
                unreachable!("unexpected entry action: {action:?}")
            }
        }
    }
}

/// Collect `stream` with optional cooperative [`Cancellation`]: synchronously
/// when every item is ready now (zero future allocation), otherwise as an
/// explicit [`CollectStreamFuture`].
fn collect_with_cancellation(
    mut stream: ItemStream,
    cancellation: Option<&Cancellation>,
) -> ResolveFuture<'static> {
    if cancellation.is_some_and(Cancellation::is_cancelled) {
        drop(stream);
        return ResolveFuture::err(timeout_field_error());
    }
    let mut builder = builder_for(&stream);
    let mut cx = Context::from_waker(Waker::noop());
    match drain_ready(&mut stream, &mut builder, &mut cx, cancellation) {
        DrainOutcome::Exhausted => {
            drop(stream);
            ResolveFuture::ok(builder.into_resolved())
        }
        DrainOutcome::Error(err) => {
            drop(stream);
            drop(builder);
            ResolveFuture::err(err)
        }
        DrainOutcome::Cancelled => {
            drop(stream);
            drop(builder);
            ResolveFuture::err(timeout_field_error())
        }
        DrainOutcome::Pending => {
            if cancellation.is_some_and(Cancellation::is_cancelled) {
                drop(stream);
                drop(builder);
                return ResolveFuture::err(timeout_field_error());
            }
            ResolveFuture::pending(CollectStreamFuture::polling(
                stream,
                builder,
                cancellation.cloned(),
            ))
        }
    }
}

impl FieldResolver for CollectListStream {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let cancellation = ctx.cancellation();
        if cancellation.is_some_and(Cancellation::is_cancelled) {
            return ResolveFuture::err(timeout_field_error());
        }
        match self.0.resolve_stream(ctx) {
            ListStreamFuture::Ready(Ok(stream)) => collect_with_cancellation(stream, cancellation),
            ListStreamFuture::Ready(Err(err)) => ResolveFuture::err(err),
            ListStreamFuture::Pending(fut) => {
                if cancellation.is_some_and(Cancellation::is_cancelled) {
                    drop(fut);
                    return ResolveFuture::err(timeout_field_error());
                }
                ResolveFuture::pending(CollectStreamFuture::awaiting(fut, cancellation.cloned()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_context::{LocalContext, LocalContextTree, LocalContextUpdate};
    use crate::map::OrderedMap;
    use crate::subscription;

    fn collect(stream: ItemStream) -> ResolveFuture<'static> {
        collect_with_cancellation(stream, None)
    }

    fn noop_tree() -> LocalContextTree {
        LocalContextTree::Scoped {
            update: LocalContextUpdate::ExtendMany(OrderedMap::new()),
            items: None,
        }
    }

    #[test]
    fn drain_ready_does_not_allocate_locals_for_noop_trees() {
        let mut stream = scoped_item_stream(subscription::iter(vec![
            Ok(ResolvedValue::new(Value::Int(1))),
            Ok(ResolvedValue::with_local_updates(
                Value::Int(2),
                Some(Box::new(noop_tree())),
            )),
            Ok(ResolvedValue::with_local_updates(
                Value::Int(3),
                Some(Box::new(LocalContextTree::List(Box::new([None, None])))),
            )),
        ]));
        let mut builder = ResolvedListBuilder::new();
        let mut cx = Context::from_waker(Waker::noop());
        let done = drain_ready(&mut stream, &mut builder, &mut cx, None);
        assert!(matches!(done, DrainOutcome::Exhausted));
        assert!(
            !builder.has_locals(),
            "no-op LocalContextTrees must not eagerly allocate locals"
        );
        let (items, locals) = builder.into_parts();
        assert_eq!(items, vec![Value::Int(1), Value::Int(2), Value::Int(3)]);
        assert!(locals.is_none());
    }

    #[test]
    fn collect_preserves_alignment_and_canonicality_across_multiple_pending_polls() {
        enum Step {
            Item(Result<ResolvedValue, FieldError>),
            Pending,
        }

        struct ScriptedStream {
            steps: std::collections::VecDeque<Step>,
        }

        impl Stream for ScriptedStream {
            type Item = Result<ResolvedValue, FieldError>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                match self.steps.pop_front() {
                    Some(Step::Item(res)) => Poll::Ready(Some(res)),
                    Some(Step::Pending) => {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                    None => Poll::Ready(None),
                }
            }
        }

        let mut single_map = OrderedMap::new();
        single_map.insert(
            std::any::TypeId::of::<u32>(),
            Arc::new(22u32) as Arc<dyn std::any::Any + Send + Sync>,
        );
        let non_canonical_one = LocalContextTree::Scoped {
            update: LocalContextUpdate::ExtendMany(single_map),
            items: None,
        };

        // Drain 2 plain/noop items before first Pending, then Pending again,
        // then first scoped item (non-canonical 1-entry ExtendMany), then
        // Pending, then plain item, then second scoped item, then end.
        let stream = scoped_item_stream(ScriptedStream {
            steps: std::collections::VecDeque::from([
                Step::Item(Ok(ResolvedValue::new(Value::Int(0)))),
                Step::Item(Ok(ResolvedValue::with_local_updates(
                    Value::Int(1),
                    Some(Box::new(noop_tree())),
                ))),
                Step::Pending,
                Step::Pending,
                Step::Item(Ok(ResolvedValue::with_local_updates(
                    Value::Int(2),
                    Some(Box::new(non_canonical_one)),
                ))),
                Step::Pending,
                Step::Item(Ok(ResolvedValue::new(Value::Int(3)))),
                Step::Item(Ok(ResolvedValue::new(Value::Int(4)).with_local(44u32))),
            ]),
        });

        let fut = collect(stream);
        assert!(fut.is_pending());

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let resolved = rt.block_on(fut).expect("collect ok");
        assert_eq!(
            resolved.value,
            Value::List(vec![
                Value::Int(0),
                Value::Int(1),
                Value::Int(2),
                Value::Int(3),
                Value::Int(4),
            ])
        );
        let tree = resolved.local_updates.expect("expected List tree");
        let (_, items) = tree.split_for_value(&LocalContext::new());
        let items = items.expect("list items");
        assert_eq!(items.len(), 5);
        assert!(items[0].is_none());
        assert!(items[1].is_none());
        assert!(matches!(
            items[2],
            Some(LocalContextTree::Scoped {
                update: LocalContextUpdate::ExtendOne { .. },
                items: None,
            })
        ));
        assert_eq!(
            items[2]
                .as_ref()
                .unwrap()
                .split_for_value_ref(&LocalContext::new())
                .0
                .get::<u32>(),
            Some(&22)
        );
        assert!(items[3].is_none());
        assert_eq!(
            items[4]
                .as_ref()
                .unwrap()
                .split_for_value_ref(&LocalContext::new())
                .0
                .get::<u32>(),
            Some(&44)
        );
    }

    struct DropFlag(Arc<std::sync::atomic::AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    enum HostileStep {
        Item(Result<ResolvedValue, FieldError>),
        Pending,
        End,
        Panic(&'static str),
    }

    struct HostileStream {
        steps: std::collections::VecDeque<HostileStep>,
        polls: Arc<std::sync::atomic::AtomicUsize>,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for HostileStream {
        fn drop(&mut self) {
            self.dropped
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl Stream for HostileStream {
        type Item = Result<ResolvedValue, FieldError>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match self.steps.pop_front() {
                Some(HostileStep::Item(res)) => Poll::Ready(Some(res)),
                Some(HostileStep::Pending) => Poll::Pending,
                Some(HostileStep::End) | None => Poll::Ready(None),
                Some(HostileStep::Panic(msg)) => panic!("{msg}"),
            }
        }
    }

    #[test]
    fn collect_drops_stream_immediately_on_ok_completion() {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream = scoped_item_stream(HostileStream {
            steps: std::collections::VecDeque::from([
                HostileStep::Item(Ok(ResolvedValue::new(Value::Int(1)))),
                HostileStep::Pending,
                HostileStep::End,
            ]),
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&stream_dropped),
        });

        let mut fut = match collect(stream).into_step() {
            crate::ResolveStep::Pending(fut) => fut,
            crate::ResolveStep::Ready(_) => panic!("expected Pending future"),
        };
        assert!(!stream_dropped.load(std::sync::atomic::Ordering::SeqCst));

        let mut cx = Context::from_waker(Waker::noop());
        let res = fut.as_mut().poll(&mut cx);
        assert!(matches!(
            res,
            Poll::Ready(Ok(ResolvedValue {
                value: Value::List(ref items),
                ..
            })) if items == &[Value::Int(1)]
        ));
        // Future is still alive (e.g. held while sibling futures run): stream MUST already be dropped!
        assert!(
            stream_dropped.load(std::sync::atomic::Ordering::SeqCst),
            "ItemStream must be dropped immediately upon Poll::Ready(Ok)"
        );
        drop(fut);
    }

    #[test]
    fn collect_drops_stream_and_builder_immediately_on_err_completion() {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let item_local_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let item =
            ResolvedValue::new(Value::Int(1)).with_local(DropFlag(Arc::clone(&item_local_dropped)));
        let stream = scoped_item_stream(HostileStream {
            steps: std::collections::VecDeque::from([
                HostileStep::Item(Ok(item)),
                HostileStep::Pending,
                HostileStep::Item(Err(FieldError::new("boom"))),
            ]),
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&stream_dropped),
        });

        let mut fut = match collect(stream).into_step() {
            crate::ResolveStep::Pending(fut) => fut,
            crate::ResolveStep::Ready(_) => panic!("expected Pending future"),
        };
        assert!(!stream_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(!item_local_dropped.load(std::sync::atomic::Ordering::SeqCst));

        let mut cx = Context::from_waker(Waker::noop());
        let res = fut.as_mut().poll(&mut cx);
        assert!(matches!(res, Poll::Ready(Err(_))));
        assert!(
            stream_dropped.load(std::sync::atomic::Ordering::SeqCst),
            "ItemStream must be dropped immediately upon Poll::Ready(Err)"
        );
        assert!(
            item_local_dropped.load(std::sync::atomic::Ordering::SeqCst),
            "ResolvedListBuilder (and accumulated items) must be dropped immediately upon Poll::Ready(Err)"
        );
        drop(fut);
    }

    #[test]
    fn collect_drops_resources_and_traps_repoll_after_caught_panic() {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let item_local_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let item =
            ResolvedValue::new(Value::Int(1)).with_local(DropFlag(Arc::clone(&item_local_dropped)));
        let stream = scoped_item_stream(HostileStream {
            steps: std::collections::VecDeque::from([
                HostileStep::Item(Ok(item)),
                HostileStep::Pending,
                HostileStep::Panic("stream exploded"),
                HostileStep::End,
            ]),
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&stream_dropped),
        });

        let mut fut = match collect(stream).into_step() {
            crate::ResolveStep::Pending(fut) => fut,
            crate::ResolveStep::Ready(_) => panic!("expected Pending future"),
        };

        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut cx = Context::from_waker(Waker::noop());
            let _ = fut.as_mut().poll(&mut cx);
        }));
        assert!(panic_res.is_err(), "expected stream panic to propagate");
        assert!(
            stream_dropped.load(std::sync::atomic::Ordering::SeqCst),
            "ItemStream must drop immediately on unwind"
        );
        assert!(
            item_local_dropped.load(std::sync::atomic::Ordering::SeqCst),
            "ResolvedListBuilder must drop immediately on unwind"
        );

        let polls_after_panic = polls.load(std::sync::atomic::Ordering::SeqCst);
        let repoll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut cx = Context::from_waker(Waker::noop());
            let _ = fut.as_mut().poll(&mut cx);
        }));
        assert!(repoll.is_err(), "re-polling after panic must trap on Done");
        assert_eq!(
            polls.load(std::sync::atomic::Ordering::SeqCst),
            polls_after_panic,
            "re-polling after panic must not touch ItemStream again"
        );
    }

    #[test]
    fn collect_traps_repoll_after_ok_without_polling_exhausted_stream() {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream = scoped_item_stream(HostileStream {
            steps: std::collections::VecDeque::from([
                HostileStep::Pending,
                HostileStep::End,
                HostileStep::End,
            ]),
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&stream_dropped),
        });

        let mut fut = match collect(stream).into_step() {
            crate::ResolveStep::Pending(fut) => fut,
            crate::ResolveStep::Ready(_) => panic!("expected Pending future"),
        };

        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
        let polls_after_ok = polls.load(std::sync::atomic::Ordering::SeqCst);

        let repoll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut cx = Context::from_waker(Waker::noop());
            let _ = fut.as_mut().poll(&mut cx);
        }));
        assert!(repoll.is_err(), "re-polling after Ok must trap on Done");
        assert_eq!(
            polls.load(std::sync::atomic::Ordering::SeqCst),
            polls_after_ok,
            "re-polling after Ok must not poll exhausted ItemStream"
        );
    }

    #[test]
    fn collect_traps_repoll_after_err_without_polling_errored_stream() {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream = scoped_item_stream(HostileStream {
            steps: std::collections::VecDeque::from([
                HostileStep::Item(Ok(ResolvedValue::new(Value::Int(1)))),
                HostileStep::Pending,
                HostileStep::Item(Err(FieldError::new("boom"))),
                HostileStep::End,
            ]),
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&stream_dropped),
        });

        let mut fut = match collect(stream).into_step() {
            crate::ResolveStep::Pending(fut) => fut,
            crate::ResolveStep::Ready(_) => panic!("expected Pending future"),
        };

        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
        let polls_after_err = polls.load(std::sync::atomic::Ordering::SeqCst);

        let repoll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut cx = Context::from_waker(Waker::noop());
            let _ = fut.as_mut().poll(&mut cx);
        }));
        assert!(repoll.is_err(), "re-polling after Err must trap on Done");
        assert_eq!(
            polls.load(std::sync::atomic::Ordering::SeqCst),
            polls_after_err,
            "re-polling after Err must not poll errored ItemStream"
        );
    }

    #[test]
    fn collect_transition_agrees_with_spec_on_every_pair() {
        use CollectAction as A;
        use CollectEvent as E;
        use CollectPhase as P;

        let expected: &[(P, E, P, A)] = &[
            // AwaitingStream (10)
            (
                P::AwaitingStream,
                E::PollEntered,
                P::AwaitingStream,
                A::PollSetup,
            ),
            (
                P::AwaitingStream,
                E::CancelObserved,
                P::Done,
                A::ReturnCancelled,
            ),
            (
                P::AwaitingStream,
                E::SetupPending,
                P::AwaitingStream,
                A::RestoreAndPend,
            ),
            (
                P::AwaitingStream,
                E::SetupReadyOk,
                P::Polling,
                A::DrainStream,
            ),
            (P::AwaitingStream, E::SetupReadyErr, P::Done, A::ReturnErr),
            (
                P::AwaitingStream,
                E::StreamPending,
                P::AwaitingStream,
                A::Invalid,
            ),
            (
                P::AwaitingStream,
                E::StreamExhausted,
                P::AwaitingStream,
                A::Invalid,
            ),
            (
                P::AwaitingStream,
                E::StreamError,
                P::AwaitingStream,
                A::Invalid,
            ),
            (
                P::AwaitingStream,
                E::PanicUnwind,
                P::Done,
                A::DisposeOnUnwind,
            ),
            (P::AwaitingStream, E::Drop, P::Done, A::DropResources),
            // Polling (10)
            (P::Polling, E::PollEntered, P::Polling, A::DrainStream),
            (P::Polling, E::CancelObserved, P::Done, A::ReturnCancelled),
            (P::Polling, E::SetupPending, P::Polling, A::Invalid),
            (P::Polling, E::SetupReadyOk, P::Polling, A::Invalid),
            (P::Polling, E::SetupReadyErr, P::Polling, A::Invalid),
            (P::Polling, E::StreamPending, P::Polling, A::RestoreAndPend),
            (P::Polling, E::StreamExhausted, P::Done, A::ReturnOk),
            (P::Polling, E::StreamError, P::Done, A::ReturnErr),
            (P::Polling, E::PanicUnwind, P::Done, A::DisposeOnUnwind),
            (P::Polling, E::Drop, P::Done, A::DropResources),
            // Done (10)
            (P::Done, E::PollEntered, P::Done, A::PanicPolledAfterDone),
            (P::Done, E::CancelObserved, P::Done, A::PanicPolledAfterDone),
            (P::Done, E::SetupPending, P::Done, A::Invalid),
            (P::Done, E::SetupReadyOk, P::Done, A::Invalid),
            (P::Done, E::SetupReadyErr, P::Done, A::Invalid),
            (P::Done, E::StreamPending, P::Done, A::Invalid),
            (P::Done, E::StreamExhausted, P::Done, A::Invalid),
            (P::Done, E::StreamError, P::Done, A::Invalid),
            (P::Done, E::PanicUnwind, P::Done, A::Invalid),
            (P::Done, E::Drop, P::Done, A::Noop),
        ];

        assert_eq!(expected.len(), 3 * 10);
        for &(phase, event, next_phase, action) in expected {
            assert_eq!(
                collect_transition(phase, event),
                (next_phase, action),
                "mismatch for ({phase:?}, {event:?})"
            );
        }
    }

    #[test]
    fn collect_sync_fast_path_returns_ready_and_drops_stream_and_builder() {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream = scoped_item_stream(HostileStream {
            steps: std::collections::VecDeque::from([
                HostileStep::Item(Ok(ResolvedValue::new(Value::Int(10)))),
                HostileStep::Item(Ok(ResolvedValue::new(Value::Int(20)))),
                HostileStep::End,
            ]),
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&stream_dropped),
        });

        let fut = collect(stream);
        assert!(
            stream_dropped.load(std::sync::atomic::Ordering::SeqCst),
            "sync fast path must drop ItemStream before returning a ready ResolveFuture"
        );
        match fut.into_step() {
            crate::ResolveStep::Ready(Ok(ResolvedValue {
                value: Value::List(items),
                ..
            })) => assert_eq!(items, vec![Value::Int(10), Value::Int(20)]),
            other => panic!(
                "expected ResolveStep::Ready(Ok), got {}",
                match other {
                    crate::ResolveStep::Ready(Ok(_)) => "Ready(Ok(non-list))",
                    crate::ResolveStep::Ready(Err(_)) => "Ready(Err)",
                    crate::ResolveStep::Pending(_) => "Pending",
                }
            ),
        }

        // Sync error fast path drops both stream and partial builder immediately.
        let err_stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let item_local_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let err_stream = scoped_item_stream(HostileStream {
            steps: std::collections::VecDeque::from([
                HostileStep::Item(Ok(ResolvedValue::new(Value::Int(1))
                    .with_local(DropFlag(Arc::clone(&item_local_dropped))))),
                HostileStep::Item(Err(FieldError::new("sync fail"))),
            ]),
            polls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            dropped: Arc::clone(&err_stream_dropped),
        });
        let err_fut = collect(err_stream);
        assert!(matches!(
            err_fut.into_step(),
            crate::ResolveStep::Ready(Err(_))
        ));
        assert!(err_stream_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(item_local_dropped.load(std::sync::atomic::Ordering::SeqCst));
    }

    enum SetupStep {
        Pending,
        Ready(Result<ItemStream, FieldError>),
        Panic(&'static str),
    }

    struct HostileSetupFuture {
        steps: std::collections::VecDeque<SetupStep>,
        polls: Arc<std::sync::atomic::AtomicUsize>,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for HostileSetupFuture {
        fn drop(&mut self) {
            self.dropped
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl Future for HostileSetupFuture {
        type Output = Result<ItemStream, FieldError>;

        fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match self.steps.pop_front() {
                Some(SetupStep::Pending) => Poll::Pending,
                Some(SetupStep::Ready(res)) => Poll::Ready(res),
                Some(SetupStep::Panic(msg)) => panic!("{msg}"),
                None => panic!("setup future polled past end"),
            }
        }
    }

    enum WakerCheckPhase {
        BeforePending,
        AfterPending,
    }

    struct WakerCheckingStream {
        woke_real_waker: Arc<std::sync::atomic::AtomicBool>,
        phase: WakerCheckPhase,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for WakerCheckingStream {
        fn drop(&mut self) {
            self.dropped
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl Stream for WakerCheckingStream {
        type Item = Result<ResolvedValue, FieldError>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match self.phase {
                WakerCheckPhase::AfterPending => {
                    // Confirm the waker invoked during the first poll after async setup was real.
                    assert!(
                        self.woke_real_waker
                            .load(std::sync::atomic::Ordering::SeqCst)
                    );
                    Poll::Ready(None)
                }
                WakerCheckPhase::BeforePending => {
                    self.phase = WakerCheckPhase::AfterPending;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
        }
    }

    struct FlagWaker(Arc<std::sync::atomic::AtomicBool>);

    impl std::task::Wake for FlagWaker {
        fn wake(self: Arc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[test]
    fn async_setup_drops_setup_before_draining_with_real_waker_and_traps_repoll() {
        let setup_polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let setup_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let woke_real = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let stream = scoped_item_stream(WakerCheckingStream {
            woke_real_waker: Arc::clone(&woke_real),
            phase: WakerCheckPhase::BeforePending,
            dropped: Arc::clone(&stream_dropped),
        });
        let setup = HostileSetupFuture {
            steps: std::collections::VecDeque::from([
                SetupStep::Pending,
                SetupStep::Ready(Ok(stream)),
            ]),
            polls: Arc::clone(&setup_polls),
            dropped: Arc::clone(&setup_dropped),
        };

        let mut fut = CollectStreamFuture::awaiting(Box::pin(setup), None);
        let waker = Waker::from(Arc::new(FlagWaker(Arc::clone(&woke_real))));
        let mut cx = Context::from_waker(&waker);

        // Poll 1: setup returns Pending.
        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));
        assert!(!setup_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(!woke_real.load(std::sync::atomic::Ordering::SeqCst));

        // Poll 2: setup returns Ready(Ok(stream)) -> setup dropped immediately,
        // stream polled with the REAL waker (not Waker::noop()) -> returns Pending.
        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));
        assert!(
            setup_dropped.load(std::sync::atomic::Ordering::SeqCst),
            "setup future must drop before draining stream"
        );
        assert!(
            woke_real.load(std::sync::atomic::Ordering::SeqCst),
            "async setup must drain stream using the caller's real Context waker"
        );
        assert!(!stream_dropped.load(std::sync::atomic::Ordering::SeqCst));

        // Poll 3: stream finishes -> stream dropped immediately while fut is still alive.
        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(Ok(ResolvedValue {
                value: Value::List(ref items),
                ..
            })) if items.is_empty()
        ));
        assert!(stream_dropped.load(std::sync::atomic::Ordering::SeqCst));

        // Poll 4: re-poll after Done traps cleanly.
        let repoll = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut).poll(&mut cx);
        }));
        assert!(repoll.is_err());
        assert_eq!(setup_polls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[test]
    fn async_setup_err_and_panic_drop_setup_and_trap_repoll() {
        // Setup Err
        let err_polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let err_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut fut = CollectStreamFuture::awaiting(
            Box::pin(HostileSetupFuture {
                steps: std::collections::VecDeque::from([SetupStep::Ready(Err(FieldError::new(
                    "setup failed",
                )))]),
                polls: Arc::clone(&err_polls),
                dropped: Arc::clone(&err_dropped),
            }),
            None,
        );
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(Err(_))
        ));
        assert!(err_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = Pin::new(&mut fut).poll(&mut cx);
            }))
            .is_err()
        );
        assert_eq!(err_polls.load(std::sync::atomic::Ordering::SeqCst), 1);

        // Setup Panic
        let panic_polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let panic_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut panic_fut = CollectStreamFuture::awaiting(
            Box::pin(HostileSetupFuture {
                steps: std::collections::VecDeque::from([SetupStep::Panic("setup boom")]),
                polls: Arc::clone(&panic_polls),
                dropped: Arc::clone(&panic_dropped),
            }),
            None,
        );
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = Pin::new(&mut panic_fut).poll(&mut cx);
            }))
            .is_err()
        );
        assert!(panic_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = Pin::new(&mut panic_fut).poll(&mut cx);
            }))
            .is_err()
        );
        assert_eq!(panic_polls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn size_hint_panic_after_async_setup_drops_stream_and_traps_repoll() {
        struct PanicSizeHintStream {
            dropped: Arc<std::sync::atomic::AtomicBool>,
        }

        impl Drop for PanicSizeHintStream {
            fn drop(&mut self) {
                self.dropped
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }

        impl Stream for PanicSizeHintStream {
            type Item = Result<ResolvedValue, FieldError>;

            fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                Poll::Ready(None)
            }

            fn size_hint(&self) -> (usize, Option<usize>) {
                panic!("bad size_hint");
            }
        }

        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let setup_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut fut = CollectStreamFuture::awaiting(
            Box::pin(HostileSetupFuture {
                steps: std::collections::VecDeque::from([SetupStep::Ready(Ok(
                    scoped_item_stream(PanicSizeHintStream {
                        dropped: Arc::clone(&stream_dropped),
                    }),
                ))]),
                polls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                dropped: Arc::clone(&setup_dropped),
            }),
            None,
        );
        let mut cx = Context::from_waker(Waker::noop());
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = Pin::new(&mut fut).poll(&mut cx);
            }))
            .is_err()
        );
        assert!(setup_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(stream_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = Pin::new(&mut fut).poll(&mut cx);
            }))
            .is_err()
        );
    }

    #[test]
    fn cooperative_cancellation_stops_sync_and_async_streams_and_drops_resources() {
        use crate::timeout::CancelGuard;

        // 1. Mid-sync-drain cancellation stops an infinite sync stream deterministically
        //    after item 1 triggers cancellation, dropping stream & builder immediately.
        struct CancelOnFirstItemStream {
            guard: Option<CancelGuard>,
            polls: Arc<std::sync::atomic::AtomicUsize>,
            dropped: Arc<std::sync::atomic::AtomicBool>,
            item_local_dropped: Arc<std::sync::atomic::AtomicBool>,
        }

        impl Drop for CancelOnFirstItemStream {
            fn drop(&mut self) {
                self.dropped
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }

        impl Stream for CancelOnFirstItemStream {
            type Item = Result<ResolvedValue, FieldError>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                let n = self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(mut guard) = self.guard.take() {
                    guard.cancel();
                }
                assert!(n < 5, "drain_ready must stop immediately once cancelled");
                Poll::Ready(Some(Ok(ResolvedValue::new(Value::Int(
                    i64::try_from(n).expect("small index"),
                ))
                .with_local(DropFlag(Arc::clone(&self.item_local_dropped))))))
            }
        }

        let (guard, cancel) = CancelGuard::new(None);
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let item_local_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream = scoped_item_stream(CancelOnFirstItemStream {
            guard: Some(guard),
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&stream_dropped),
            item_local_dropped: Arc::clone(&item_local_dropped),
        });

        let res = collect_with_cancellation(stream, Some(&cancel));
        assert!(
            matches!(res.into_step(), crate::ResolveStep::Ready(Err(ref err)) if err.message == REQUEST_TIMEOUT_MESSAGE),
            "cancelled sync collect must return Ready(Err(REQUEST_TIMEOUT)) without allocating a future"
        );
        assert_eq!(polls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(stream_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(item_local_dropped.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn cooperative_cancellation_while_polling_or_awaiting_setup_drops_and_traps_repoll() {
        use crate::timeout::CancelGuard;

        // 1. Cancellation latching while Polling drops stream & builder, returns Ready(Err),
        //    and traps re-polls on Done without touching the stream again.
        let mut cx = Context::from_waker(Waker::noop());
        let (mut guard2, cancel2) = CancelGuard::new(None);
        let polls2 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stream_dropped2 = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let item_local_dropped2 = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream2 = scoped_item_stream(HostileStream {
            steps: std::collections::VecDeque::from([
                HostileStep::Item(Ok(ResolvedValue::new(Value::Int(7))
                    .with_local(DropFlag(Arc::clone(&item_local_dropped2))))),
                HostileStep::Pending,
                HostileStep::End,
            ]),
            polls: Arc::clone(&polls2),
            dropped: Arc::clone(&stream_dropped2),
        });
        let mut fut2 = match collect_with_cancellation(stream2, Some(&cancel2)).into_step() {
            crate::ResolveStep::Pending(fut) => fut,
            crate::ResolveStep::Ready(_) => panic!("expected Pending"),
        };
        let polls_before_cancel = polls2.load(std::sync::atomic::Ordering::SeqCst);
        guard2.cancel();
        assert!(matches!(
            fut2.as_mut().poll(&mut cx),
            Poll::Ready(Err(ref err)) if err.message == REQUEST_TIMEOUT_MESSAGE
        ));
        assert_eq!(
            polls2.load(std::sync::atomic::Ordering::SeqCst),
            polls_before_cancel,
            "cancelled Polling future must not poll stream again"
        );
        assert!(stream_dropped2.load(std::sync::atomic::Ordering::SeqCst));
        assert!(item_local_dropped2.load(std::sync::atomic::Ordering::SeqCst));
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = fut2.as_mut().poll(&mut cx);
            }))
            .is_err(),
            "re-polling after cancellation must trap on Done"
        );

        // 3. Cancellation latching while AwaitingStream drops setup future without polling it,
        //    returns Ready(Err), and traps re-polls on Done.
        let (mut guard3, cancel3) = CancelGuard::new(None);
        let setup_polls3 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let setup_dropped3 = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut fut3 = CollectStreamFuture::awaiting(
            Box::pin(HostileSetupFuture {
                steps: std::collections::VecDeque::from([SetupStep::Pending]),
                polls: Arc::clone(&setup_polls3),
                dropped: Arc::clone(&setup_dropped3),
            }),
            Some(cancel3),
        );
        guard3.cancel();
        assert!(matches!(
            Pin::new(&mut fut3).poll(&mut cx),
            Poll::Ready(Err(ref err)) if err.message == REQUEST_TIMEOUT_MESSAGE
        ));
        assert_eq!(setup_polls3.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(setup_dropped3.load(std::sync::atomic::Ordering::SeqCst));
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = Pin::new(&mut fut3).poll(&mut cx);
            }))
            .is_err(),
            "re-polling after setup cancellation must trap on Done"
        );
    }

    /// Setup future that cancels the request while it is being polled.
    struct CancelDuringSetup {
        guard: crate::timeout::CancelGuard,
        steps: std::collections::VecDeque<SetupStep>,
        _dropped: DropFlag,
    }

    impl Future for CancelDuringSetup {
        type Output = Result<ItemStream, FieldError>;

        fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            self.guard.cancel();
            match self.steps.pop_front() {
                Some(SetupStep::Pending) => Poll::Pending,
                Some(SetupStep::Ready(res)) => Poll::Ready(res),
                Some(SetupStep::Panic(msg)) => panic!("{msg}"),
                None => panic!("setup future polled past end"),
            }
        }
    }

    #[test]
    fn cancellation_during_setup_poll_drops_setup_and_unpolled_stream() {
        use crate::timeout::CancelGuard;
        let mut cx = Context::from_waker(Waker::noop());

        // Setup returns Pending: the setup future drops in the same poll and resolves Err.
        let (guard, cancel) = CancelGuard::new(None);
        let setup_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut fut = CollectStreamFuture::awaiting(
            Box::pin(CancelDuringSetup {
                guard,
                steps: std::collections::VecDeque::from([SetupStep::Pending]),
                _dropped: DropFlag(Arc::clone(&setup_dropped)),
            }),
            Some(cancel),
        );
        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(Err(ref err)) if err.message == REQUEST_TIMEOUT_MESSAGE
        ));
        assert!(matches!(fut.state, CollectState::Done));
        assert!(setup_dropped.load(std::sync::atomic::Ordering::SeqCst));

        // Setup returns a stream: it drops without ever being polled and resolves Err.
        let (guard, cancel) = CancelGuard::new(None);
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let setup_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream = scoped_item_stream(HostileStream {
            steps: std::collections::VecDeque::from([HostileStep::End]),
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&stream_dropped),
        });
        let mut fut = CollectStreamFuture::awaiting(
            Box::pin(CancelDuringSetup {
                guard,
                steps: std::collections::VecDeque::from([SetupStep::Ready(Ok(stream))]),
                _dropped: DropFlag(Arc::clone(&setup_dropped)),
            }),
            Some(cancel),
        );
        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(Err(ref err)) if err.message == REQUEST_TIMEOUT_MESSAGE
        ));
        assert!(matches!(fut.state, CollectState::Done));
        assert!(setup_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(stream_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(polls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[test]
    fn cancellation_during_pending_stream_poll_drops_stream_and_builder() {
        /// Yields one item, then pends once, then cancels while pending.
        struct CancelWhilePending {
            guard: crate::timeout::CancelGuard,
            steps: std::collections::VecDeque<HostileStep>,
            _dropped: DropFlag,
        }

        impl Stream for CancelWhilePending {
            type Item = Result<ResolvedValue, FieldError>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                match self.steps.pop_front() {
                    Some(HostileStep::Item(res)) => Poll::Ready(Some(res)),
                    Some(HostileStep::Pending) => Poll::Pending,
                    Some(HostileStep::Panic(msg)) => panic!("{msg}"),
                    Some(HostileStep::End) | None => {
                        self.guard.cancel();
                        Poll::Pending
                    }
                }
            }
        }

        let (guard, cancel) = crate::timeout::CancelGuard::new(None);
        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let item_local_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream = scoped_item_stream(CancelWhilePending {
            guard,
            steps: std::collections::VecDeque::from([
                HostileStep::Item(Ok(ResolvedValue::new(Value::Int(1))
                    .with_local(DropFlag(Arc::clone(&item_local_dropped))))),
                HostileStep::Pending,
                HostileStep::End,
            ]),
            _dropped: DropFlag(Arc::clone(&stream_dropped)),
        });
        let mut fut = match collect_with_cancellation(stream, Some(&cancel)).into_step() {
            crate::ResolveStep::Pending(fut) => fut,
            crate::ResolveStep::Ready(_) => panic!("expected Pending"),
        };
        assert!(!stream_dropped.load(std::sync::atomic::Ordering::SeqCst));

        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            fut.as_mut().poll(&mut cx),
            Poll::Ready(Err(ref err)) if err.message == REQUEST_TIMEOUT_MESSAGE
        ));
        assert!(stream_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(item_local_dropped.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn nested_execute_with_inherited_cancellation_does_not_hang() {
        use crate::timeout::CancelGuard;
        use crate::{ExecutionRequest, SchemaBuilder, execute};

        struct CancelOnItemOne {
            guard_slot: Arc<std::sync::Mutex<Option<CancelGuard>>>,
            polls: Arc<std::sync::atomic::AtomicUsize>,
            dropped: Arc<std::sync::atomic::AtomicBool>,
        }

        impl Drop for CancelOnItemOne {
            fn drop(&mut self) {
                self.dropped
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }

        impl Stream for CancelOnItemOne {
            type Item = Result<ResolvedValue, FieldError>;

            fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                let n = self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(mut g) = self.guard_slot.lock().unwrap().take() {
                    g.cancel();
                }
                assert!(n < 5, "stream must stop immediately after cancel");
                Poll::Ready(Some(Ok(ResolvedValue::new(Value::Int(
                    i64::try_from(n).expect("small index"),
                )))))
            }
        }

        let (guard, cancel) = CancelGuard::new(None);
        let guard_slot = Arc::new(std::sync::Mutex::new(Some(guard)));
        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let guard_for_resolver = Arc::clone(&guard_slot);
        let polls_for_resolver = Arc::clone(&polls);
        let dropped_for_resolver = Arc::clone(&stream_dropped);
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { items: [Int!]! }")
            .sync_list_stream("Query", "items", move |_| {
                Ok(scoped_item_stream(CancelOnItemOne {
                    guard_slot: Arc::clone(&guard_for_resolver),
                    polls: Arc::clone(&polls_for_resolver),
                    dropped: Arc::clone(&dropped_for_resolver),
                }))
            })
            .build()
            .unwrap();

        // Nested `execute` receives `Cancellation` in `.data(...)` with NO
        // enclosing `TimeoutFuture`: it must return REQUEST_TIMEOUT immediately
        // instead of hanging in `Poll::Pending`.
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let resp = rt.block_on(execute(
            &schema,
            ExecutionRequest::new("{ items }").data(cancel),
        ));
        assert!(resp.data.is_none());
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(resp.errors[0].message, REQUEST_TIMEOUT_MESSAGE);
        assert!(stream_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(polls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn unbounded_size_hint_is_not_reserved_up_front() {
        fn endless_until_error() -> ItemStream {
            // The lower `size_hint` bound of this iterator is `usize::MAX`.
            item_stream(subscription::iter((0i64..).map(|i| {
                if i < 3 {
                    Ok(Value::Int(i))
                } else {
                    Err(FieldError::new("stop"))
                }
            })))
        }

        assert!(matches!(
            collect(endless_until_error()).into_step(),
            crate::ResolveStep::Ready(Err(_))
        ));

        let mut fut = CollectStreamFuture::awaiting(
            Box::pin(std::future::ready(Ok(endless_until_error()))),
            None,
        );
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(Err(_))
        ));
    }

    #[test]
    fn mid_flight_drop_releases_setup_and_polling_resources() {
        let setup_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fut = CollectStreamFuture::awaiting(
            Box::pin(HostileSetupFuture {
                steps: std::collections::VecDeque::from([SetupStep::Pending]),
                polls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                dropped: Arc::clone(&setup_dropped),
            }),
            None,
        );
        assert!(!setup_dropped.load(std::sync::atomic::Ordering::SeqCst));
        drop(fut);
        assert!(setup_dropped.load(std::sync::atomic::Ordering::SeqCst));

        let stream_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let item_local_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream = scoped_item_stream(HostileStream {
            steps: std::collections::VecDeque::from([
                HostileStep::Item(Ok(ResolvedValue::new(Value::Int(1))
                    .with_local(DropFlag(Arc::clone(&item_local_dropped))))),
                HostileStep::Pending,
                HostileStep::End,
            ]),
            polls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            dropped: Arc::clone(&stream_dropped),
        });
        let fut2 = collect(stream);
        assert!(fut2.is_pending());
        assert!(!stream_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(!item_local_dropped.load(std::sync::atomic::Ordering::SeqCst));
        drop(fut2);
        assert!(stream_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(item_local_dropped.load(std::sync::atomic::Ordering::SeqCst));
    }
}
