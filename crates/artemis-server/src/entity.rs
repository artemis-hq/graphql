//! Entity resolver adapters that feed `artemis-federation`'s per-type
//! [`EntityResolver`] batches, including a dataloader-backed resolver.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use artemis_core::{BoxFuture, FieldError, ResolvedValue, Value};
use artemis_dataloader::BatchLoader;
use artemis_federation::{EntityBatchResult, EntityContext, EntityResolver, Representation};
use futures_util::FutureExt;

use crate::__private::{MapErr, MapOk};
use crate::context::{EntityCtx, Shared};
use crate::error::{Error, ErrorPolicy, codes};
use crate::handler::{AsyncEntityBatchCtxFn, AsyncEntityCtxFn};
use crate::local::IntoResolvedValue;
use crate::value::FromValue;

/// One representation at a time, synchronously.
pub(crate) struct EntityFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, T> EntityResolver for EntityFn<F>
where
    F: Fn(EntityCtx<'_>, Representation) -> Result<T, Error> + Send + Sync,
    T: IntoResolvedValue,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let ctx = EntityCtx::new(ctx, &self.shared);
        let mut out = Vec::with_capacity(representations.len());
        for r in representations {
            if ctx.is_cancelled() {
                return Box::pin(std::future::ready(Err(FieldError::new(
                    artemis_core::timeout::REQUEST_TIMEOUT_MESSAGE,
                )
                .with_extension("code", Value::from(artemis_core::codes::REQUEST_TIMEOUT)))));
            }
            out.push(match (self.f)(ctx, r) {
                Ok(v) => Ok(v.into_resolved_value()),
                Err(e) => Err(self.shared.policy.map(e)),
            });
        }
        Box::pin(std::future::ready(Ok(out)))
    }
}

/// One representation at a time, asynchronously: the futures of a batch
/// run concurrently (so their dataloader loads share one dispatch).
pub(crate) struct EntityAsyncFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T> EntityResolver for EntityAsyncFn<F>
where
    F: Fn(EntityCtx<'_>, Representation) -> Fut + Send + Sync,
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let ctx = EntityCtx::new(ctx, &self.shared);
        let policy = &self.shared.policy;
        if representations.len() == 1 {
            let fut = (self.f)(ctx, representations.pop().expect("len == 1"));
            return Box::pin(fut.map(move |res| {
                let item = match res {
                    Ok(v) => Ok(v.into_resolved_value()),
                    Err(e) => Err(policy.map(e)),
                };
                Ok(vec![item])
            }));
        }
        let futures: Vec<Slot<Fut>> = representations
            .into_iter()
            .map(|r| Slot::Pending(Box::pin((self.f)(ctx, r))))
            .collect();
        Box::pin(JoinAll {
            slots: futures,
            policy,
        })
    }
}

/// One representation at a time, asynchronously, with fallible synchronous
/// setup (`Fn(EntityCtx, Representation) -> Result<Fut, Error>`): setup
/// errors resolve without boxing a future, and the remaining futures of
/// one batch run concurrently in one wave.
pub(crate) struct EntityTryAsyncFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T> EntityResolver for EntityTryAsyncFn<F>
where
    F: Fn(EntityCtx<'_>, Representation) -> Result<Fut, Error> + Send + Sync,
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let ctx = EntityCtx::new(ctx, &self.shared);
        let policy = &self.shared.policy;
        if representations.len() == 1 {
            return match (self.f)(ctx, representations.pop().expect("len == 1")) {
                Ok(fut) => Box::pin(fut.map(move |res| {
                    let item = match res {
                        Ok(v) => Ok(v.into_resolved_value()),
                        Err(e) => Err(policy.map(e)),
                    };
                    Ok(vec![item])
                })),
                Err(e) => Box::pin(std::future::ready(Ok(vec![Err(policy.map(e))]))),
            };
        }
        let futures: Vec<Slot<Fut>> = representations
            .into_iter()
            .map(|r| match (self.f)(ctx, r) {
                Ok(fut) => Slot::Pending(Box::pin(fut)),
                Err(e) => Slot::Ready(Err(policy.map(e))),
            })
            .collect();
        Box::pin(JoinAll {
            slots: futures,
            policy,
        })
    }
}

enum Slot<Fut: Future> {
    Pending(Pin<Box<Fut>>),
    Ready(Result<ResolvedValue, FieldError>),
    Taken,
}

/// Polls every future of a batch until all are ready, mapping outputs directly
/// into `Result<ResolvedValue, FieldError>` without an intermediate `Vec`.
struct JoinAll<'a, Fut: Future> {
    slots: Vec<Slot<Fut>>,
    policy: &'a ErrorPolicy,
}

impl<Fut: Future> Unpin for JoinAll<'_, Fut> {}

impl<Fut, T, E> Future for JoinAll<'_, Fut>
where
    Fut: Future<Output = Result<T, E>>,
    T: IntoResolvedValue,
    E: Into<Error>,
{
    type Output = EntityBatchResult;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let policy = this.policy;
        let mut pending = false;
        for slot in &mut this.slots {
            if let Slot::Pending(fut) = slot {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(Ok(v)) => *slot = Slot::Ready(Ok(v.into_resolved_value())),
                    Poll::Ready(Err(e)) => *slot = Slot::Ready(Err(policy.map(e.into()))),
                    Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            return Poll::Pending;
        }
        Poll::Ready(Ok(this
            .slots
            .iter_mut()
            .map(|slot| match std::mem::replace(slot, Slot::Taken) {
                Slot::Ready(v) => v,
                Slot::Pending(_) | Slot::Taken => {
                    unreachable!("JoinAll polled after completion")
                }
            })
            .collect()))
    }
}

/// Polls every infallible future of a batch until all are ready, mapping
/// outputs directly into `Result<ResolvedValue, FieldError>` without an
/// intermediate `futures_util::future::Map` or `&ErrorPolicy`.
struct JoinAllOk<Fut: Future> {
    slots: Vec<Slot<Fut>>,
}

impl<Fut: Future> Unpin for JoinAllOk<Fut> {}

impl<Fut, T> Future for JoinAllOk<Fut>
where
    Fut: Future<Output = T>,
    T: IntoResolvedValue,
{
    type Output = EntityBatchResult;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let mut pending = false;
        for slot in &mut this.slots {
            if let Slot::Pending(fut) = slot {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(v) => *slot = Slot::Ready(Ok(v.into_resolved_value())),
                    Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            return Poll::Pending;
        }
        Poll::Ready(Ok(this
            .slots
            .iter_mut()
            .map(|slot| match std::mem::replace(slot, Slot::Taken) {
                Slot::Ready(v) => v,
                Slot::Pending(_) | Slot::Taken => {
                    unreachable!("JoinAllOk polled after completion")
                }
            })
            .collect()))
    }
}

/// Per-representation infallible-future entity resolver (`Fn(...) -> MapOk<Fut>`).
pub(crate) struct EntityAsyncOkFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T> EntityResolver for EntityAsyncOkFn<F>
where
    F: Fn(EntityCtx<'_>, Representation) -> MapOk<Fut> + Send + Sync,
    Fut: Future<Output = T> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let ctx = EntityCtx::new(ctx, &self.shared);
        if representations.len() == 1 {
            let fut = (self.f)(ctx, representations.pop().expect("len == 1")).0;
            return Box::pin(fut.map(|v| Ok(vec![Ok(v.into_resolved_value())])));
        }
        let slots: Vec<Slot<Fut>> = representations
            .into_iter()
            .map(|r| Slot::Pending(Box::pin((self.f)(ctx, r).0)))
            .collect();
        Box::pin(JoinAllOk { slots })
    }
}

/// Per-representation fallible-setup, infallible-future entity resolver.
pub(crate) struct EntityTryAsyncOkFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T> EntityResolver for EntityTryAsyncOkFn<F>
where
    F: Fn(EntityCtx<'_>, Representation) -> Result<MapOk<Fut>, Error> + Send + Sync,
    Fut: Future<Output = T> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let ctx = EntityCtx::new(ctx, &self.shared);
        let policy = &self.shared.policy;
        if representations.len() == 1 {
            return match (self.f)(ctx, representations.pop().expect("len == 1")) {
                Ok(fut) => Box::pin(fut.0.map(|v| Ok(vec![Ok(v.into_resolved_value())]))),
                Err(e) => Box::pin(std::future::ready(Ok(vec![Err(policy.map(e))]))),
            };
        }
        let slots: Vec<Slot<Fut>> = representations
            .into_iter()
            .map(|r| match (self.f)(ctx, r) {
                Ok(fut) => Slot::Pending(Box::pin(fut.0)),
                Err(e) => Slot::Ready(Err(policy.map(e))),
            })
            .collect();
        Box::pin(JoinAllOk { slots })
    }
}

/// Per-representation fallible-future entity resolver (`E: Into<Error>`).
pub(crate) struct EntityAsyncErrFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T, E> EntityResolver for EntityAsyncErrFn<F>
where
    F: Fn(EntityCtx<'_>, Representation) -> MapErr<Fut> + Send + Sync,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
    E: Into<Error>,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let ctx = EntityCtx::new(ctx, &self.shared);
        let policy = &self.shared.policy;
        if representations.len() == 1 {
            let fut = (self.f)(ctx, representations.pop().expect("len == 1")).0;
            return Box::pin(fut.map(move |res| {
                let item = match res {
                    Ok(v) => Ok(v.into_resolved_value()),
                    Err(e) => Err(policy.map(e.into())),
                };
                Ok(vec![item])
            }));
        }
        let slots: Vec<Slot<Fut>> = representations
            .into_iter()
            .map(|r| Slot::Pending(Box::pin((self.f)(ctx, r).0)))
            .collect();
        Box::pin(JoinAll { slots, policy })
    }
}

/// Per-representation fallible-setup, fallible-future entity resolver (`E: Into<Error>`).
pub(crate) struct EntityTryAsyncErrFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T, E> EntityResolver for EntityTryAsyncErrFn<F>
where
    F: Fn(EntityCtx<'_>, Representation) -> Result<MapErr<Fut>, Error> + Send + Sync,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
    E: Into<Error>,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let ctx = EntityCtx::new(ctx, &self.shared);
        let policy = &self.shared.policy;
        if representations.len() == 1 {
            return match (self.f)(ctx, representations.pop().expect("len == 1")) {
                Ok(fut) => Box::pin(fut.0.map(move |res| {
                    let item = match res {
                        Ok(v) => Ok(v.into_resolved_value()),
                        Err(e) => Err(policy.map(e.into())),
                    };
                    Ok(vec![item])
                })),
                Err(e) => Box::pin(std::future::ready(Ok(vec![Err(policy.map(e))]))),
            };
        }
        let slots: Vec<Slot<Fut>> = representations
            .into_iter()
            .map(|r| match (self.f)(ctx, r) {
                Ok(fut) => Slot::Pending(Box::pin(fut.0)),
                Err(e) => Slot::Ready(Err(policy.map(e))),
            })
            .collect();
        Box::pin(JoinAll { slots, policy })
    }
}

/// An async per-representation entity resolver whose future may borrow `&self`
/// and [`EntityCtx`].
///
/// Register with [`crate::ServerBuilder::entity_impl`]. All representations
/// in a batch run concurrently inside one batch wave so their dataloader loads
/// share a single dispatch, and implementations can be written as `async fn`
/// without boxing or hoisting context lookups.
pub trait AsyncEntityResolver: Send + Sync + 'static {
    /// The resolved entity value type.
    type Output: IntoResolvedValue + Send + 'static;

    /// Resolve one federation entity representation asynchronously.
    fn resolve(
        &self,
        ctx: &EntityCtx<'_>,
        representation: Representation,
    ) -> impl Future<Output = Result<Self::Output, Error>> + Send;
}

/// Adapter for [`AsyncEntityResolver`] whose per-representation futures borrow
/// `&self` and `&EntityCtx`.
pub(crate) struct BorrowingEntityAsyncFn<R> {
    pub(crate) resolver: R,
    pub(crate) shared: Arc<Shared>,
}

/// Zero-sized adapter turning a named
/// `async fn(&EntityCtx<'_>, Representation) -> Result<T, Error>` into an
/// [`AsyncEntityResolver`] without extra boxing or dynamic dispatch.
pub(crate) struct AsyncEntityFnAdapter<F, T> {
    pub(crate) f: F,
    pub(crate) _out: PhantomData<fn() -> T>,
}

impl<F, T> AsyncEntityResolver for AsyncEntityFnAdapter<F, T>
where
    F: for<'a> AsyncEntityCtxFn<'a>,
    for<'a> <F as AsyncEntityCtxFn<'a>>::Fut: Future<Output = Result<T, Error>> + Send,
    T: IntoResolvedValue + Send + 'static,
{
    type Output = T;

    #[inline]
    fn resolve(
        &self,
        ctx: &EntityCtx<'_>,
        representation: Representation,
    ) -> impl Future<Output = Result<Self::Output, Error>> + Send {
        (self.f)(ctx, representation)
    }
}

impl<R: AsyncEntityResolver> EntityResolver for BorrowingEntityAsyncFn<R> {
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        mut representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        if representations.is_empty() {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        let policy = &self.shared.policy;
        if representations.len() == 1 {
            let rep = representations.pop().expect("len == 1");
            return Box::pin(async move {
                let ctx = EntityCtx::new(ctx, &self.shared);
                let item = match self.resolver.resolve(&ctx, rep).await {
                    Ok(v) => Ok(v.into_resolved_value()),
                    Err(e) => Err(policy.map(e)),
                };
                Ok(vec![item])
            });
        }
        Box::pin(async move {
            let ctx = EntityCtx::new(ctx, &self.shared);
            let slots: Vec<Slot<_>> = representations
                .into_iter()
                .map(|r| Slot::Pending(Box::pin(self.resolver.resolve(&ctx, r))))
                .collect();
            JoinAll { slots, policy }.await
        })
    }
}

/// A whole batch at once, asynchronously.
pub(crate) struct EntityBatchFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

/// One element of a macro-generated batch entity resolver's `Vec<Item>` output,
/// mapped directly into `Result<ResolvedValue, FieldError>` without an
/// intermediate `Vec<Result<T, Error>>`.
#[doc(hidden)]
#[allow(missing_docs)]
pub trait MacroBatchItem<M: crate::handler::marker::Sealed>: Sized {
    fn into_batch_item(self, policy: &ErrorPolicy) -> Result<ResolvedValue, FieldError>;
}

impl<T: IntoResolvedValue> MacroBatchItem<crate::handler::marker::BatchPlain> for T {
    #[inline]
    fn into_batch_item(self, _policy: &ErrorPolicy) -> Result<ResolvedValue, FieldError> {
        Ok(self.into_resolved_value())
    }
}

impl<T, E> MacroBatchItem<crate::handler::marker::BatchItemResult> for Result<T, E>
where
    T: IntoResolvedValue,
    E: Into<Error>,
{
    #[inline]
    fn into_batch_item(self, policy: &ErrorPolicy) -> Result<ResolvedValue, FieldError> {
        match self {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e.into())),
        }
    }
}

/// Output of a macro-generated batch entity resolver (`Vec<T>`,
/// `Vec<Result<T, E>>`, `Result<Vec<T>, E>`, or `Result<Vec<Result<T, E1>>, E2>`).
#[doc(hidden)]
#[allow(missing_docs)]
pub trait MacroBatchItems<M: crate::handler::marker::Sealed>: Sized {
    fn into_entity_batch(self, policy: &ErrorPolicy) -> EntityBatchResult;
}

impl<Item, M> MacroBatchItems<crate::handler::marker::BatchOuterPlain<M>> for Vec<Item>
where
    M: crate::handler::marker::Sealed,
    Item: MacroBatchItem<M>,
{
    #[inline]
    fn into_entity_batch(self, policy: &ErrorPolicy) -> EntityBatchResult {
        Ok(self
            .into_iter()
            .map(|item| item.into_batch_item(policy))
            .collect())
    }
}

impl<Item, E, M> MacroBatchItems<crate::handler::marker::BatchOuterResult<M>>
    for Result<Vec<Item>, E>
where
    M: crate::handler::marker::Sealed,
    Item: MacroBatchItem<M>,
    E: Into<Error>,
{
    #[inline]
    fn into_entity_batch(self, policy: &ErrorPolicy) -> EntityBatchResult {
        let items = self.map_err(|e| policy.map(e.into()))?;
        Ok(items
            .into_iter()
            .map(|item| item.into_batch_item(policy))
            .collect())
    }
}

/// Synchronous macro batch entity resolver: `Fn(EntityCtx, Vec<Rep>) -> Result<Out, Error>`.
pub(crate) struct MacroEntityBatchSyncFn<F, M> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _marker: PhantomData<fn() -> M>,
}

impl<F, Out, M> EntityResolver for MacroEntityBatchSyncFn<F, M>
where
    F: Fn(EntityCtx<'_>, Vec<Representation>) -> Result<Out, Error> + Send + Sync,
    M: crate::handler::marker::Sealed,
    Out: MacroBatchItems<M>,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let policy = &self.shared.policy;
        let res = match (self.f)(EntityCtx::new(ctx, &self.shared), representations) {
            Ok(out) => out.into_entity_batch(policy),
            Err(e) => Err(policy.map(e)),
        };
        Box::pin(std::future::ready(res))
    }
}

/// Async macro batch entity resolver (infallible setup): `Fn(...) -> MapOk<Fut>`.
pub(crate) struct MacroEntityBatchAsyncFn<F, M> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _marker: PhantomData<fn() -> M>,
}

impl<F, Fut, Out, M> EntityResolver for MacroEntityBatchAsyncFn<F, M>
where
    F: Fn(EntityCtx<'_>, Vec<Representation>) -> MapOk<Fut> + Send + Sync,
    Fut: Future<Output = Out> + Send + 'static,
    M: crate::handler::marker::Sealed,
    Out: MacroBatchItems<M>,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let fut = (self.f)(EntityCtx::new(ctx, &self.shared), representations).0;
        let policy = &self.shared.policy;
        Box::pin(fut.map(move |out| out.into_entity_batch(policy)))
    }
}

/// Async macro batch entity resolver (fallible setup): `Fn(...) -> Result<MapOk<Fut>, Error>`.
pub(crate) struct MacroEntityBatchTryAsyncFn<F, M> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _marker: PhantomData<fn() -> M>,
}

impl<F, Fut, Out, M> EntityResolver for MacroEntityBatchTryAsyncFn<F, M>
where
    F: Fn(EntityCtx<'_>, Vec<Representation>) -> Result<MapOk<Fut>, Error> + Send + Sync,
    Fut: Future<Output = Out> + Send + 'static,
    M: crate::handler::marker::Sealed,
    Out: MacroBatchItems<M>,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let policy = &self.shared.policy;
        let fut = match (self.f)(EntityCtx::new(ctx, &self.shared), representations) {
            Ok(fut) => fut.0,
            Err(e) => return Box::pin(std::future::ready(Err(policy.map(e)))),
        };
        Box::pin(fut.map(move |out| out.into_entity_batch(policy)))
    }
}

impl<F, Fut, T> EntityResolver for EntityBatchFn<F>
where
    F: Fn(EntityCtx<'_>, Vec<Representation>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<Vec<Result<T, Error>>, Error>> + Send + 'static,
    T: IntoResolvedValue,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let fut = (self.f)(EntityCtx::new(ctx, &self.shared), representations);
        let policy = &self.shared.policy;
        Box::pin(fut.map(move |res| {
            let items = res.map_err(|e| policy.map(e))?;
            Ok(items
                .into_iter()
                .map(|r| match r {
                    Ok(v) => Ok(v.into_resolved_value()),
                    Err(e) => Err(policy.map(e)),
                })
                .collect())
        }))
    }
}

/// A whole batch at once, asynchronously, with a named `async fn` whose
/// future may borrow `&EntityCtx<'_>` across `.await`.
pub(crate) struct BorrowingEntityBatchAsyncFn<F, T> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _out: PhantomData<fn() -> T>,
}

impl<F, T> EntityResolver for BorrowingEntityBatchAsyncFn<F, T>
where
    F: for<'a> AsyncEntityBatchCtxFn<'a>,
    for<'a> <F as AsyncEntityBatchCtxFn<'a>>::Fut:
        Future<Output = Result<Vec<Result<T, Error>>, Error>> + Send,
    T: IntoResolvedValue + 'static,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let policy = &self.shared.policy;
        Box::pin(async move {
            let ctx = EntityCtx::new(ctx, &self.shared);
            let items = (self.f)(&ctx, representations)
                .await
                .map_err(|e| policy.map(e))?;
            Ok(items
                .into_iter()
                .map(|r| match r {
                    Ok(v) => Ok(v.into_resolved_value()),
                    Err(e) => Err(policy.map(e)),
                })
                .collect())
        })
    }
}

/// How [`LoaderEntity`] extracts a loader key from a federation representation.
pub(crate) trait EntityKey<K>: Send + Sync {
    fn extract(&self, rep: &Representation) -> Option<K>;

    /// The named `@key` field extracted by a by-name entity loader, if any.
    fn key_field(&self) -> Option<&str> {
        None
    }
}

/// Extracts a single named key field from a representation via [`FromValue`].
pub(crate) struct FieldKey {
    pub(crate) field: String,
}

impl<K: FromValue> EntityKey<K> for FieldKey {
    #[inline]
    fn extract(&self, rep: &Representation) -> Option<K> {
        rep.get(&self.field).and_then(|v| K::from_value(v).ok())
    }

    fn key_field(&self) -> Option<&str> {
        Some(&self.field)
    }
}

impl<K, F> EntityKey<K> for F
where
    F: Fn(&Representation) -> Option<K> + Send + Sync,
{
    #[inline]
    fn extract(&self, rep: &Representation) -> Option<K> {
        self(rep)
    }
}

/// Resolves a batch through this request's `DataLoader<L>`: each
/// representation is projected to a key with `key`, the keys go through
/// one `load_many_ordered`, and the values come back in representation
/// order. A key the loader does not return resolves to `null` (not found).
///
/// The batch is dispatched by the executor together with any other loads of
/// the same level, and the loader's per-request cache is shared with field
/// resolvers using the same loader.
pub(crate) struct LoaderEntity<L, K> {
    pub(crate) key: K,
    pub(crate) name: Option<String>,
    pub(crate) shared: Arc<Shared>,
    pub(crate) _types: PhantomData<fn() -> L>,
}

impl<L, K> EntityResolver for LoaderEntity<L, K>
where
    L: BatchLoader + 'static,
    L::Value: IntoResolvedValue,
    L::Error: Into<Error>,
    K: EntityKey<L::Key>,
{
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let ctx = EntityCtx::new(ctx, &self.shared);
        let loader = match &self.name {
            None => ctx.loader::<L>(),
            Some(name) => ctx.loader_named::<L>(name),
        };
        let loader = match loader {
            Ok(loader) => loader,
            Err(e) => return Box::pin(std::future::ready(Err(self.shared.policy.map(e)))),
        };
        let len = representations.len();
        let mut keys = Vec::with_capacity(len);
        // Only allocate a presence mask when some representation is missing
        // its key fields (the error path); valid batches allocate nothing extra.
        let mut has_key: Option<Vec<bool>> = None;
        for (i, r) in representations.iter().enumerate() {
            if let Some(k) = self.key.extract(r) {
                keys.push(k);
                if let Some(mask) = &mut has_key {
                    mask.push(true);
                }
            } else {
                let mask = has_key.get_or_insert_with(|| {
                    let mut v = Vec::with_capacity(len);
                    v.resize(i, true);
                    v
                });
                mask.push(false);
            }
        }
        let fut = loader.load_many_ordered(keys);
        let policy = &self.shared.policy;
        let type_name = ctx.type_name();
        Box::pin(fut.map(move |res| {
            let values = res.map_err(|e| policy.map(e.into()))?;
            match has_key {
                None => Ok(values
                    .into_iter()
                    .map(|opt| {
                        Ok(opt.map_or_else(
                            || ResolvedValue::new(Value::Null),
                            IntoResolvedValue::into_resolved_value,
                        ))
                    })
                    .collect()),
                Some(mask) => {
                    let mut values = values.into_iter();
                    Ok(mask
                        .into_iter()
                        .map(|has| {
                            if has {
                                Ok(values.next().flatten().map_or_else(
                                    || ResolvedValue::new(Value::Null),
                                    IntoResolvedValue::into_resolved_value,
                                ))
                            } else {
                                Err(FieldError::new(format!(
                                    "representation of {type_name} does not contain its key fields"
                                ))
                                .with_extension("code", Value::from(codes::BAD_USER_INPUT)))
                            }
                        })
                        .collect())
                }
            }
        }))
    }
}
