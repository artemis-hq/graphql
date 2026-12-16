//! Adapters from server-style resolver closures to `artemis-core`'s dynamic
//! [`FieldResolver`] interface, plus small resolver building blocks.

use std::future::Future;
use std::sync::Arc;

use artemis_core::{
    FieldError, FieldResolver, OwnedResolveContext, ResolveContext, ResolveFuture, ResolvedValue,
    Value, default_field_resolver,
};
use futures_util::FutureExt;

use crate::__private::{MapErr, MapOk, SplitResult};
use crate::context::{Ctx, Shared};
use crate::error::Error;
use crate::handler::AsyncCtxFn;
use crate::local::IntoResolvedValue;

/// A synchronous resolver closure: `Fn(Ctx) -> Result<T, Error>`.
pub(crate) struct SyncFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, T> FieldResolver for SyncFn<F>
where
    F: Fn(Ctx<'_>) -> Result<T, Error> + Send + Sync,
    T: IntoResolvedValue,
{
    #[inline]
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::Ready(self.call(&ctx))
    }

    #[inline]
    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        Some(ResolveFuture::Ready(self.call(&ctx)))
    }
}

impl<F, T> SyncFn<F>
where
    F: Fn(Ctx<'_>) -> Result<T, Error> + Send + Sync,
    T: IntoResolvedValue,
{
    #[inline]
    fn call(&self, ctx: &ResolveContext<'_>) -> Result<ResolvedValue, FieldError> {
        match (self.f)(Ctx::new(ctx, &self.shared)) {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(self.shared.policy.map(e)),
        }
    }
}

/// An async resolver closure: `Fn(Ctx) -> impl Future<Output = Result<T,
/// Error>> + Send + 'static`.
pub(crate) struct AsyncFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T> FieldResolver for AsyncFn<F>
where
    F: Fn(Ctx<'_>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue,
{
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared));
        let policy = &self.shared.policy;
        ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e)),
        }))
    }

    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared));
        let shared = Arc::clone(&self.shared);
        Some(ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(shared.policy.map(e)),
        })))
    }

    /// Borrows the error policy from `&self` (which outlives execution)
    /// instead of cloning the `Arc<Shared>` per call: under concurrent load
    /// that refcount is one cache line contended by every worker thread.
    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared));
        let policy = &self.shared.policy;
        Some(ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e)),
        })))
    }
}

/// A fallible-setup async resolver closure: `Fn(Ctx) -> Result<Fut, Error>`
/// where `Fut: Future<Output = Result<T, Error>> + Send + 'static`.
///
/// Setup errors short-circuit synchronously as [`ResolveFuture::Ready`]
/// without boxing a future, and `Fut` does not need an outer `async move`
/// wrapper to hold `Result<_, Error>` locals.
pub(crate) struct TryAsyncFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T> FieldResolver for TryAsyncFn<F>
where
    F: Fn(Ctx<'_>) -> Result<Fut, Error> + Send + Sync,
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue,
{
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return ResolveFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let policy = &self.shared.policy;
        ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e)),
        }))
    }

    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return Some(ResolveFuture::Ready(Err(self.shared.policy.map(e)))),
        };
        let shared = Arc::clone(&self.shared);
        Some(ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(shared.policy.map(e)),
        })))
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return Some(ResolveFuture::Ready(Err(self.shared.policy.map(e)))),
        };
        let policy = &self.shared.policy;
        Some(ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e)),
        })))
    }
}

/// An infallible-future async resolver closure (`Fn(Ctx) -> MapOk<Fut>`).
pub(crate) struct AsyncOkFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T> FieldResolver for AsyncOkFn<F>
where
    F: Fn(Ctx<'_>) -> MapOk<Fut> + Send + Sync,
    Fut: Future<Output = T> + Send + 'static,
    T: IntoResolvedValue,
{
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared)).0;
        ResolveFuture::pending(fut.map(|v| Ok(v.into_resolved_value())))
    }

    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared)).0;
        Some(ResolveFuture::pending(
            fut.map(|v| Ok(v.into_resolved_value())),
        ))
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared)).0;
        Some(ResolveFuture::pending(
            fut.map(|v| Ok(v.into_resolved_value())),
        ))
    }
}

/// A fallible-setup, infallible-future async resolver closure
/// (`Fn(Ctx) -> Result<MapOk<Fut>, Error>`).
pub(crate) struct TryAsyncOkFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T> FieldResolver for TryAsyncOkFn<F>
where
    F: Fn(Ctx<'_>) -> Result<MapOk<Fut>, Error> + Send + Sync,
    Fut: Future<Output = T> + Send + 'static,
    T: IntoResolvedValue,
{
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut.0,
            Err(e) => return ResolveFuture::Ready(Err(self.shared.policy.map(e))),
        };
        ResolveFuture::pending(fut.map(|v| Ok(v.into_resolved_value())))
    }

    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut.0,
            Err(e) => return Some(ResolveFuture::Ready(Err(self.shared.policy.map(e)))),
        };
        Some(ResolveFuture::pending(
            fut.map(|v| Ok(v.into_resolved_value())),
        ))
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut.0,
            Err(e) => return Some(ResolveFuture::Ready(Err(self.shared.policy.map(e)))),
        };
        Some(ResolveFuture::pending(
            fut.map(|v| Ok(v.into_resolved_value())),
        ))
    }
}

/// A fallible-future async resolver closure (`Fn(Ctx) -> MapErr<Fut>`) where
/// `Fut: Future<Output = Result<T, E>>` and `E: Into<Error>`.
pub(crate) struct AsyncErrFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T, E> FieldResolver for AsyncErrFn<F>
where
    F: Fn(Ctx<'_>) -> MapErr<Fut> + Send + Sync,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: IntoResolvedValue,
    E: Into<Error>,
{
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared)).0;
        let policy = &self.shared.policy;
        ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e.into())),
        }))
    }

    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared)).0;
        let shared = Arc::clone(&self.shared);
        Some(ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(shared.policy.map(e.into())),
        })))
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let fut = (self.f)(Ctx::new(&ctx, &self.shared)).0;
        let policy = &self.shared.policy;
        Some(ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e.into())),
        })))
    }
}

/// A fallible-setup, fallible-future async resolver closure
/// (`Fn(Ctx) -> Result<MapErr<Fut>, Error>`) with `E: Into<Error>`.
pub(crate) struct TryAsyncErrFn<F> {
    pub(crate) f: F,
    pub(crate) shared: Arc<Shared>,
}

impl<F, Fut, T, E> FieldResolver for TryAsyncErrFn<F>
where
    F: Fn(Ctx<'_>) -> Result<MapErr<Fut>, Error> + Send + Sync,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: IntoResolvedValue,
    E: Into<Error>,
{
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut.0,
            Err(e) => return ResolveFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let policy = &self.shared.policy;
        ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e.into())),
        }))
    }

    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut.0,
            Err(e) => return Some(ResolveFuture::Ready(Err(self.shared.policy.map(e)))),
        };
        let shared = Arc::clone(&self.shared);
        Some(ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(shared.policy.map(e.into())),
        })))
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let fut = match (self.f)(Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut.0,
            Err(e) => return Some(ResolveFuture::Ready(Err(self.shared.policy.map(e)))),
        };
        let policy = &self.shared.policy;
        Some(ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e.into())),
        })))
    }
}

/// Adapt a `Future<Output = Result<T, E>>` to `Future<Output = Result<T, Error>>`
/// without an extra `async` state machine (used by `artemis-macros-impl`).
#[doc(hidden)]
#[inline]
pub fn map_future_err<Fut, T, E>(fut: Fut) -> impl Future<Output = Result<T, Error>> + Send
where
    Fut: Future<Output = Result<T, E>> + Send,
    E: Into<Error>,
{
    fn convert<T, E: Into<Error>>(res: Result<T, E>) -> Result<T, Error> {
        res.map_err(Into::into)
    }
    fut.map(convert)
}

/// Adapt an infallible `Future<Output = T>` to `Future<Output = Result<T, Error>>`
/// without an extra `async` state machine (used by `artemis-macros-impl`).
#[doc(hidden)]
#[inline]
pub fn map_future_ok<Fut, T>(fut: Fut) -> impl Future<Output = Result<T, Error>> + Send
where
    Fut: Future<Output = T> + Send,
{
    fut.map(Result::Ok)
}

/// An async field resolver whose future may borrow `&self` and [`Ctx`].
///
/// Register with [`crate::ServerBuilder::resolver_impl`],
/// [`crate::ServerBuilder::query_impl`],
/// [`crate::ServerBuilder::mutation_impl`], or
/// [`crate::ServerBuilder::subscription_event_impl`]. Because the returned
/// future can borrow `&Ctx` (and any typed parent borrowed from it via
/// [`Ctx::parent`]) across `.await`, implementations can be written as
/// `async fn` without boxing or hoisting context lookups.
///
/// The adapter implements [`FieldResolver::resolve_owned`] so the executor
/// moves [`OwnedResolveContext`] (cloning only an `Arc` for
/// [`artemis_core::Value::Typed`] parents) directly into a single boxed future
/// on its detached list-join path. For raw [`Value::Object`] parents that
/// cannot be cheaply cloned, use [`DetachedFieldResolver`] instead.
pub trait AsyncFieldResolver: Send + Sync + 'static {
    /// The resolved GraphQL value type.
    type Output: IntoResolvedValue;

    /// Resolve the field asynchronously.
    fn resolve(&self, ctx: &Ctx<'_>) -> impl Future<Output = Result<Self::Output, Error>> + Send;
}

/// Adapter for [`AsyncFieldResolver`] whose future borrows `&self` and `ctx`.
pub(crate) struct BorrowingAsyncFn<R> {
    pub(crate) resolver: R,
    pub(crate) shared: Arc<Shared>,
}

/// Zero-sized adapter turning a named `async fn(&Ctx<'_>) -> Result<T, Error>`
/// into an [`AsyncFieldResolver`] without extra boxing or dynamic dispatch.
pub(crate) struct AsyncFnAdapter<F, T> {
    pub(crate) f: F,
    pub(crate) _out: std::marker::PhantomData<fn() -> T>,
}

impl<F, T> AsyncFieldResolver for AsyncFnAdapter<F, T>
where
    F: for<'a> AsyncCtxFn<'a>,
    for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<T, Error>> + Send,
    T: IntoResolvedValue + 'static,
{
    type Output = T;

    #[inline]
    fn resolve(&self, ctx: &Ctx<'_>) -> impl Future<Output = Result<Self::Output, Error>> + Send {
        (self.f)(ctx)
    }
}

impl<R: AsyncFieldResolver> FieldResolver for BorrowingAsyncFn<R> {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::pending(async move {
            let ctx = Ctx::new(&ctx, &self.shared);
            match self.resolver.resolve(&ctx).await {
                Ok(v) => Ok(v.into_resolved_value()),
                Err(e) => Err(self.shared.policy.map(e)),
            }
        })
    }

    fn resolve_owned<'a>(
        &'a self,
        owned: &mut Option<OwnedResolveContext<'a>>,
    ) -> Option<ResolveFuture<'a>> {
        let owned = owned.take()?;
        Some(ResolveFuture::pending(async move {
            let ctx = Ctx::from_owned(&owned, &self.shared);
            match self.resolver.resolve(&ctx).await {
                Ok(v) => Ok(v.into_resolved_value()),
                Err(e) => Err(self.shared.policy.map(e)),
            }
        }))
    }
}

/// A detached async field resolver whose synchronous setup reads what it needs
/// from [`Ctx`] and whose returned future may borrow `&self` (but not `ctx`).
///
/// Register with [`crate::ServerBuilder::resolver_impl`],
/// [`crate::ServerBuilder::query_impl`], or
/// [`crate::ServerBuilder::mutation_impl`]. Setup
/// errors short-circuit synchronously as [`ResolveFuture::Ready`] without
/// boxing, and the future stays on the executor's zero-clone detached fast
/// path (`FieldResolver::resolve_detached_borrowed`) while still avoiding a
/// second heap box for the future.
pub trait DetachedFieldResolver: Send + Sync + 'static {
    /// The resolved GraphQL value type.
    type Output: IntoResolvedValue;

    /// Extract synchronous inputs from `ctx` and return the resolution future.
    fn resolve<'a>(
        &'a self,
        ctx: &Ctx<'_>,
    ) -> Result<impl Future<Output = Result<Self::Output, Error>> + Send + use<'a, Self>, Error>;
}

/// Adapter for [`DetachedFieldResolver`] using `resolve_detached_borrowed`.
pub(crate) struct DetachedAsyncFn<R> {
    pub(crate) resolver: R,
    pub(crate) shared: Arc<Shared>,
}

impl<R: DetachedFieldResolver> FieldResolver for DetachedAsyncFn<R> {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let fut = match self.resolver.resolve(&Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return ResolveFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let policy = &self.shared.policy;
        ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e)),
        }))
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let fut = match self.resolver.resolve(&Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return Some(ResolveFuture::Ready(Err(self.shared.policy.map(e)))),
        };
        let policy = &self.shared.policy;
        Some(ResolveFuture::pending(fut.map(move |res| match res {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e)),
        })))
    }
}

/// Detached macro-generated resolver returning an infallible future (`Output = T`).
#[doc(hidden)]
#[allow(missing_docs)]
pub trait DetachedOkResolver: Send + Sync + 'static {
    type Output: 'static;

    fn resolve<'a>(
        &'a self,
        ctx: &Ctx<'_>,
    ) -> Result<impl Future<Output = Self::Output> + Send + use<'a, Self>, Error>;
}

/// Detached macro-generated resolver returning a fallible future
/// (`Output = Result<T, E>` where `E: Into<Error>`).
#[doc(hidden)]
#[allow(missing_docs)]
pub trait DetachedErrResolver: Send + Sync + 'static {
    type Output: SplitResult + 'static;

    fn resolve<'a>(
        &'a self,
        ctx: &Ctx<'_>,
    ) -> Result<impl Future<Output = Self::Output> + Send + use<'a, Self>, Error>;
}

/// Adapter for [`DetachedOkResolver`] producing a single value.
pub(crate) struct DetachedAsyncOkFn<R> {
    pub(crate) resolver: R,
    pub(crate) shared: Arc<Shared>,
}

impl<R> FieldResolver for DetachedAsyncOkFn<R>
where
    R: DetachedOkResolver,
    R::Output: IntoResolvedValue,
{
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let fut = match self.resolver.resolve(&Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return ResolveFuture::Ready(Err(self.shared.policy.map(e))),
        };
        ResolveFuture::pending(fut.map(|v| Ok(v.into_resolved_value())))
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let fut = match self.resolver.resolve(&Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return Some(ResolveFuture::Ready(Err(self.shared.policy.map(e)))),
        };
        Some(ResolveFuture::pending(
            fut.map(|v| Ok(v.into_resolved_value())),
        ))
    }
}

/// Adapter for [`DetachedErrResolver`] producing a single value.
pub(crate) struct DetachedAsyncErrFn<R> {
    pub(crate) resolver: R,
    pub(crate) shared: Arc<Shared>,
}

impl<R> FieldResolver for DetachedAsyncErrFn<R>
where
    R: DetachedErrResolver,
    <R::Output as SplitResult>::Ok: IntoResolvedValue,
{
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let fut = match self.resolver.resolve(&Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return ResolveFuture::Ready(Err(self.shared.policy.map(e))),
        };
        let policy = &self.shared.policy;
        ResolveFuture::pending(fut.map(move |res| match res.split() {
            Ok(v) => Ok(v.into_resolved_value()),
            Err(e) => Err(policy.map(e.into())),
        }))
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let fut = match self.resolver.resolve(&Ctx::new(&ctx, &self.shared)) {
            Ok(fut) => fut,
            Err(e) => return Some(ResolveFuture::Ready(Err(self.shared.policy.map(e)))),
        };
        let policy = &self.shared.policy;
        Some(ResolveFuture::pending(fut.map(
            move |res| match res.split() {
                Ok(v) => Ok(v.into_resolved_value()),
                Err(e) => Err(policy.map(e.into())),
            },
        )))
    }
}

/// The default property resolver as a [`FieldResolver`]: reads the field's
/// name from the parent object (what the executor does for fields without a
/// resolver). Directive wirings receive it for such fields.
#[derive(Debug, Clone, Copy, Default)]
pub struct PropertyResolver;

impl FieldResolver for PropertyResolver {
    #[inline]
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::ready_value(default_field_resolver(ctx.parent, &ctx.field_def.name))
    }

    #[inline]
    fn resolve_detached(&self, ctx: ResolveContext<'_>) -> Option<ResolveFuture<'static>> {
        Some(ResolveFuture::ready_value(default_field_resolver(
            ctx.parent,
            &ctx.field_def.name,
        )))
    }
}

/// Wraps a resolver and post-processes its result (sync or async). The
/// building block for directive wirings such as `@uppercase` or `@mask`.
///
/// ```
/// use std::sync::Arc;
/// use artemis_core::{FieldResolver, Value};
/// use artemis_server::{MapResult, PropertyResolver};
///
/// let upper: Arc<dyn FieldResolver> = Arc::new(MapResult::new(
///     Arc::new(PropertyResolver),
///     |result| result.map(|v| match v {
///         Value::String(s) => Value::String(s.to_uppercase()),
///         other => other,
///     }),
/// ));
/// ```
pub struct MapResult<F> {
    inner: Arc<dyn FieldResolver>,
    f: F,
}

impl<F> MapResult<F>
where
    F: Fn(Result<Value, FieldError>) -> Result<Value, FieldError> + Send + Sync,
{
    /// Apply `f` to every result of `inner`.
    pub fn new(inner: Arc<dyn FieldResolver>, f: F) -> Self {
        Self { inner, f }
    }
}

impl<F> FieldResolver for MapResult<F>
where
    F: Fn(Result<Value, FieldError>) -> Result<Value, FieldError> + Send + Sync,
{
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        self.inner.resolve(ctx).map_value(|r| (self.f)(r))
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        self.inner
            .resolve_detached_borrowed(ctx)
            .map(|fut| fut.map_value(|r| (self.f)(r)))
    }

    fn resolve_owned<'a>(
        &'a self,
        ctx: &mut Option<OwnedResolveContext<'a>>,
    ) -> Option<ResolveFuture<'a>> {
        self.inner
            .resolve_owned(ctx)
            .map(|fut| fut.map_value(|r| (self.f)(r)))
    }
}
