//! Subscriptions: adapters from server-style subscribe closures to
//! `artemis-core`'s [`SubscriptionResolver`], and the per-event scope.
//!
//! What lives how long:
//!
//! - **Per subscription:** the [`crate::Request`]'s data and extensions, the
//!   application data, and the request scope the subscribe resolver runs in
//!   (with its own dataloaders, for loads made while setting up the
//!   stream, and by the source stream through a loader taken from the
//!   subscribe `Ctx`: the response stream dispatches them while it waits
//!   for the source). They are created once by [`crate::Server::subscribe`]
//!   and live until the response stream is dropped.
//! - **Per event:** each source event is executed with a fresh request scope
//!   ([`EventLoaders`]): fresh per-event loaders, so loads are batched
//!   within the event and nothing is served from an earlier event's cache
//!   (entities do not go stale over a long subscription, and loaded values
//!   are released after each event: the graphql-java / DGS rule). The
//!   request data and extensions are the subscription's.

use std::future::Future;
use std::marker::PhantomData;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;

use artemis_core::incremental::{ListStreamFuture, ListStreamResolver};
use artemis_core::{
    EventContext, EventScope, RequestData, ResolveContext, ResolvedValue, Schema, Stream,
    SubscribeFuture, SubscriptionResolver,
};
use futures_util::{FutureExt, StreamExt};

use crate::__private::{MapErr, MapOk, SplitResult};
use crate::context::{Ctx, RequestScope, Shared};
use crate::error::Error;
use crate::handler::AsyncCtxFn;
use crate::local::{IntoResolvedValue, WithLocal};
use crate::resolver::{DetachedErrResolver, DetachedOkResolver};
use crate::server::ServerInner;

/// A boxed source stream of `T` events: `Send`, `'static`, each item an event
/// or an [`Error`] that ends the subscription. Useful when a resolver branches
/// between distinct concrete stream types; any `Stream` whose items implement
/// [`IntoEvent`] (or [`StreamItem<T>`] for generated traits) works directly
/// without boxing.
pub type EventStream<T> = Pin<Box<dyn Stream<Item = Result<T, Error>> + Send + 'static>>;

/// The response stream of a subscription (see [`crate::Server::subscribe`]):
/// `artemis-core`'s [`artemis_core::ResponseStream`], owning everything it
/// needs (`'static`, `Send`), so a transport can move it to its own task.
pub type ResponseStream = artemis_core::ResponseStream<'static>;

/// An item of a subscription's source stream: an event value (or
/// [`crate::WithLocal`] attaching per-event local context), or a `Result`
/// whose error ends the subscription.
///
/// Implemented for every [`IntoResolvedValue`] type (an infallible source) and
/// for `Result<T, E>` with `T: IntoResolvedValue` and `E: Into<Error>`.
pub trait IntoEvent {
    /// The event's resolved value, or the error that ends the stream.
    fn into_event(self) -> Result<ResolvedValue, Error>;
}

impl<T: IntoResolvedValue> IntoEvent for T {
    #[inline]
    fn into_event(self) -> Result<ResolvedValue, Error> {
        Ok(self.into_resolved_value())
    }
}

impl<T: IntoResolvedValue, E: Into<Error>> IntoEvent for Result<T, E> {
    #[inline]
    fn into_event(self) -> Result<ResolvedValue, Error> {
        self.map(IntoResolvedValue::into_resolved_value)
            .map_err(Into::into)
    }
}

/// An item of a typed subscription or list stream for schema item type
/// `T`: either `T` directly (infallible), [`WithLocal<T>`], or
/// `Result<Item, E>` where `E: Into<Error>` (a fallible item whose error ends
/// the stream).
///
/// Used as the item bound on generated stream resolver traits
/// (`impl Stream<Item: StreamItem<T>> + Send`), so implementations can yield
/// `T` directly or `Result<T, E>` without boxing the stream or wrapping
/// infallible items in `Ok(...)`.
pub trait StreamItem<T>: IntoEvent {}

impl<T: IntoResolvedValue> StreamItem<T> for T {}

impl<T: IntoResolvedValue, E: Into<Error>> StreamItem<T> for Result<T, E> {}

impl<T: IntoResolvedValue> StreamItem<T> for WithLocal<T> {}

impl<T: IntoResolvedValue, E: Into<Error>> StreamItem<T> for Result<WithLocal<T>, E> {}

fn map_events<S>(stream: S, shared: &Arc<Shared>) -> artemis_core::EventStream
where
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    let shared = Arc::clone(shared);
    Box::pin(stream.map(move |item| item.into_event().map_err(|e| shared.policy.map(e))))
}

/// A synchronous subscribe closure: `Fn(Ctx) -> Result<S, Error>`.
pub(crate) struct SubscribeFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, S> SubscriptionResolver for SubscribeFn<F, S>
where
    F: Fn(Ctx<'_>) -> Result<S, Error> + Send + Sync,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        SubscribeFuture::Ready(match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(stream) => Ok(map_events(stream, &self.shared)),
            Err(e) => Err(self.shared.policy.map(e)),
        })
    }
}

/// An async subscribe closure: `Fn(Ctx) -> impl Future<Output =
/// Result<S, Error>> + Send + 'static`.
pub(crate) struct SubscribeAsyncFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S> SubscriptionResolver for SubscribeAsyncFn<F, S>
where
    F: Fn(Ctx<'_>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<S, Error>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared));
        let shared = &self.shared;
        SubscribeFuture::pending(fut.map(move |res| match res {
            Ok(stream) => Ok(map_events(stream, shared)),
            Err(e) => Err(shared.policy.map(e)),
        }))
    }
}

/// A fallible-setup async subscribe closure: `Fn(Ctx) -> Result<Fut, Error>`
/// where `Fut: Future<Output = Result<S, Error>> + Send + 'static`.
pub(crate) struct TrySubscribeAsyncFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S> SubscriptionResolver for TrySubscribeAsyncFn<F, S>
where
    F: Fn(Ctx<'_>) -> Result<Fut, Error> + Send + Sync,
    Fut: Future<Output = Result<S, Error>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return SubscribeFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let shared = &self.shared;
        SubscribeFuture::pending(fut.map(move |res| match res {
            Ok(stream) => Ok(map_events(stream, shared)),
            Err(e) => Err(shared.policy.map(e)),
        }))
    }
}

/// An async stream-producing resolver (for subscriptions or list streams) whose
/// setup future may borrow `&self` and [`Ctx`], returning an unboxed stream.
///
/// Register with [`crate::ServerBuilder::subscription_impl`] or
/// [`crate::ServerBuilder::list_stream_impl`]. Because the setup future can
/// borrow `&Ctx` across `.await` and the stream is returned via RPITIT,
/// implementations can be written as `async fn` without boxing either the
/// future or the stream.
pub trait AsyncStreamResolver: Send + Sync + 'static {
    /// Produce the stream asynchronously.
    fn resolve(
        &self,
        ctx: &Ctx<'_>,
    ) -> impl Future<Output = Result<impl Stream<Item: IntoEvent> + Send + use<Self>, Error>> + Send;
}

/// Adapter for [`AsyncStreamResolver`] as a [`SubscriptionResolver`].
pub(crate) struct BorrowingSubscribeAsyncFn<R> {
    pub(crate) resolver: R,
    pub(crate) shared: Arc<Shared>,
}

/// Zero-sized adapter turning a named `async fn(&Ctx<'_>) -> Result<S, Error>`
/// into an [`AsyncStreamResolver`] without extra boxing or dynamic dispatch.
pub(crate) struct AsyncStreamFnAdapter<F, S> {
    pub(crate) f: F,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, S> AsyncStreamResolver for AsyncStreamFnAdapter<F, S>
where
    F: for<'a> AsyncCtxFn<'a>,
    for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<S, Error>> + Send,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    #[inline]
    fn resolve(
        &self,
        ctx: &Ctx<'_>,
    ) -> impl Future<Output = Result<impl Stream<Item: IntoEvent> + Send + use<F, S>, Error>> + Send
    {
        (self.f)(ctx)
    }
}

impl<R> SubscriptionResolver for BorrowingSubscribeAsyncFn<R>
where
    R: AsyncStreamResolver,
{
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        let shared = &self.shared;
        SubscribeFuture::pending(async move {
            let ctx = Ctx::new(&ctx, shared);
            match self.resolver.resolve(&ctx).await {
                Ok(stream) => Ok(map_events(stream, shared)),
                Err(e) => Err(shared.policy.map(e)),
            }
        })
    }
}

/// Adapter for [`AsyncStreamResolver`] as a [`ListStreamResolver`].
pub(crate) struct BorrowingListStreamAsyncFn<R> {
    pub(crate) resolver: R,
    pub(crate) shared: Arc<Shared>,
}

impl<R> ListStreamResolver for BorrowingListStreamAsyncFn<R>
where
    R: AsyncStreamResolver,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        let shared = &self.shared;
        ListStreamFuture::pending(async move {
            let ctx = Ctx::new(&ctx, shared);
            match self.resolver.resolve(&ctx).await {
                Ok(stream) => Ok(map_events(stream, shared)),
                Err(e) => Err(shared.policy.map(e)),
            }
        })
    }
}

/// The per-event scope of a server with dataloaders: a fresh lazy scope (and
/// batch dispatcher) for every event.
pub(crate) struct EventLoaders;

impl EventScope for EventLoaders {
    fn event_context(&self, subscription_data: &RequestData) -> EventContext {
        let mut data = subscription_data.clone();
        let scope = Arc::new(RequestScope::new());
        data.insert_arc(Arc::clone(&scope));
        EventContext {
            data,
            dispatcher: Some(scope),
        }
    }

    #[inline]
    fn resolver_only(&self) -> bool {
        true
    }
}

/// The server's schema as an owned handle (keeps the server alive while a
/// subscription streams).
pub(crate) struct ServerSchema(pub(crate) Arc<ServerInner>);

impl Deref for ServerSchema {
    type Target = Schema;

    fn deref(&self) -> &Schema {
        self.0.built.schema()
    }
}

// ---------------------------------------------------------------------------
// List-stream resolvers (streams returned from `query` / `mutation` / `resolver`)
// ---------------------------------------------------------------------------

/// A synchronous list-stream closure: `Fn(Ctx) -> Result<S, Error>`, its
/// items mapped like subscription events (errors through the policy).
pub(crate) struct ListStreamFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, S> ListStreamResolver for ListStreamFn<F, S>
where
    F: Fn(Ctx<'_>) -> Result<S, Error> + Send + Sync,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        ListStreamFuture::Ready(match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(stream) => Ok(map_events(stream, &self.shared)),
            Err(e) => Err(self.shared.policy.map(e)),
        })
    }
}

/// An async list-stream setup: `Fn(Ctx) -> impl Future<Output =
/// Result<S, Error>> + Send + 'static`.
pub(crate) struct ListStreamAsyncFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S> ListStreamResolver for ListStreamAsyncFn<F, S>
where
    F: Fn(Ctx<'_>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<S, Error>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared));
        let shared = &self.shared;
        ListStreamFuture::pending(fut.map(move |res| match res {
            Ok(stream) => Ok(map_events(stream, shared)),
            Err(e) => Err(shared.policy.map(e)),
        }))
    }
}

/// A fallible-setup async list-stream closure: `Fn(Ctx) -> Result<Fut, Error>`
/// where `Fut: Future<Output = Result<S, Error>> + Send + 'static`.
pub(crate) struct TryListStreamAsyncFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S> ListStreamResolver for TryListStreamAsyncFn<F, S>
where
    F: Fn(Ctx<'_>) -> Result<Fut, Error> + Send + Sync,
    Fut: Future<Output = Result<S, Error>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return ListStreamFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let shared = &self.shared;
        ListStreamFuture::pending(fut.map(move |res| match res {
            Ok(stream) => Ok(map_events(stream, shared)),
            Err(e) => Err(shared.policy.map(e)),
        }))
    }
}

/// Infallible-future subscribe closure: `Fn(Ctx) -> MapOk<Fut>`.
pub(crate) struct SubscribeAsyncOkFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S> SubscriptionResolver for SubscribeAsyncOkFn<F, S>
where
    F: Fn(Ctx<'_>) -> MapOk<Fut> + Send + Sync,
    Fut: Future<Output = S> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared)).0;
        let shared = &self.shared;
        SubscribeFuture::pending(fut.map(move |stream| Ok(map_events(stream, shared))))
    }
}

/// Fallible-setup, infallible-future subscribe closure: `Fn(Ctx) -> Result<MapOk<Fut>, Error>`.
pub(crate) struct TrySubscribeAsyncOkFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S> SubscriptionResolver for TrySubscribeAsyncOkFn<F, S>
where
    F: Fn(Ctx<'_>) -> Result<MapOk<Fut>, Error> + Send + Sync,
    Fut: Future<Output = S> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut.0,
            Err(e) => return SubscribeFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let shared = &self.shared;
        SubscribeFuture::pending(fut.map(move |stream| Ok(map_events(stream, shared))))
    }
}

/// Fallible-future subscribe closure (`E: Into<Error>`): `Fn(Ctx) -> MapErr<Fut>`.
pub(crate) struct SubscribeAsyncErrFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S, E> SubscriptionResolver for SubscribeAsyncErrFn<F, S>
where
    F: Fn(Ctx<'_>) -> MapErr<Fut> + Send + Sync,
    Fut: Future<Output = Result<S, E>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
    E: Into<Error>,
{
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared)).0;
        let shared = &self.shared;
        SubscribeFuture::pending(fut.map(move |res| match res {
            Ok(stream) => Ok(map_events(stream, shared)),
            Err(e) => Err(shared.policy.map(e.into())),
        }))
    }
}

/// Fallible-setup, fallible-future subscribe closure (`E: Into<Error>`).
pub(crate) struct TrySubscribeAsyncErrFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S, E> SubscriptionResolver for TrySubscribeAsyncErrFn<F, S>
where
    F: Fn(Ctx<'_>) -> Result<MapErr<Fut>, Error> + Send + Sync,
    Fut: Future<Output = Result<S, E>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
    E: Into<Error>,
{
    fn subscribe<'a>(&'a self, ctx: ResolveContext<'a>) -> SubscribeFuture<'a> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut.0,
            Err(e) => return SubscribeFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let shared = &self.shared;
        SubscribeFuture::pending(fut.map(move |res| match res {
            Ok(stream) => Ok(map_events(stream, shared)),
            Err(e) => Err(shared.policy.map(e.into())),
        }))
    }
}

/// Infallible-future list-stream closure: `Fn(Ctx) -> MapOk<Fut>`.
pub(crate) struct ListStreamAsyncOkFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S> ListStreamResolver for ListStreamAsyncOkFn<F, S>
where
    F: Fn(Ctx<'_>) -> MapOk<Fut> + Send + Sync,
    Fut: Future<Output = S> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared)).0;
        let shared = &self.shared;
        ListStreamFuture::pending(fut.map(move |stream| Ok(map_events(stream, shared))))
    }
}

/// Fallible-setup, infallible-future list-stream closure: `Fn(Ctx) -> Result<MapOk<Fut>, Error>`.
pub(crate) struct TryListStreamAsyncOkFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S> ListStreamResolver for TryListStreamAsyncOkFn<F, S>
where
    F: Fn(Ctx<'_>) -> Result<MapOk<Fut>, Error> + Send + Sync,
    Fut: Future<Output = S> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut.0,
            Err(e) => return ListStreamFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let shared = &self.shared;
        ListStreamFuture::pending(fut.map(move |stream| Ok(map_events(stream, shared))))
    }
}

/// Fallible-future list-stream closure (`E: Into<Error>`).
pub(crate) struct ListStreamAsyncErrFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S, E> ListStreamResolver for ListStreamAsyncErrFn<F, S>
where
    F: Fn(Ctx<'_>) -> MapErr<Fut> + Send + Sync,
    Fut: Future<Output = Result<S, E>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
    E: Into<Error>,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared)).0;
        let shared = &self.shared;
        ListStreamFuture::pending(fut.map(move |res| match res {
            Ok(stream) => Ok(map_events(stream, shared)),
            Err(e) => Err(shared.policy.map(e.into())),
        }))
    }
}

/// Fallible-setup, fallible-future list-stream closure (`E: Into<Error>`).
pub(crate) struct TryListStreamAsyncErrFn<F, S> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _stream: PhantomData<fn() -> S>,
}

impl<F, Fut, S, E> ListStreamResolver for TryListStreamAsyncErrFn<F, S>
where
    F: Fn(Ctx<'_>) -> Result<MapErr<Fut>, Error> + Send + Sync,
    Fut: Future<Output = Result<S, E>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
    E: Into<Error>,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut.0,
            Err(e) => return ListStreamFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let shared = &self.shared;
        ListStreamFuture::pending(fut.map(move |res| match res {
            Ok(stream) => Ok(map_events(stream, shared)),
            Err(e) => Err(shared.policy.map(e.into())),
        }))
    }
}

/// Adapter for [`DetachedOkResolver`] producing a list stream.
pub(crate) struct DetachedListStreamAsyncOkFn<R> {
    pub(crate) resolver: R,
    pub(crate) shared: Arc<Shared>,
}

impl<R> ListStreamResolver for DetachedListStreamAsyncOkFn<R>
where
    R: DetachedOkResolver,
    R::Output: Stream + Send + 'static,
    <R::Output as Stream>::Item: IntoEvent,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        let fut = match self.resolver.resolve(&Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return ListStreamFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let shared = &self.shared;
        ListStreamFuture::pending(fut.map(move |stream| Ok(map_events(stream, shared))))
    }
}

/// Adapter for [`DetachedErrResolver`] producing a list stream.
pub(crate) struct DetachedListStreamAsyncErrFn<R> {
    pub(crate) resolver: R,
    pub(crate) shared: Arc<Shared>,
}

impl<R> ListStreamResolver for DetachedListStreamAsyncErrFn<R>
where
    R: DetachedErrResolver,
    <R::Output as SplitResult>::Ok: Stream + Send + 'static,
    <<R::Output as SplitResult>::Ok as Stream>::Item: IntoEvent,
{
    fn resolve_stream<'a>(&'a self, ctx: ResolveContext<'a>) -> ListStreamFuture<'a> {
        let fut = match self.resolver.resolve(&Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return ListStreamFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let shared = &self.shared;
        ListStreamFuture::pending(fut.map(move |res| match res.split() {
            Ok(stream) => Ok(map_events(stream, shared)),
            Err(e) => Err(shared.policy.map(e.into())),
        }))
    }
}
