//! Unified registration traits for [`crate::ServerBuilder`].
//!
//! Each closure registration method (`query`, `mutation`, `resolver`,
//! `subscription`, `subscription_event`, `entity`) keeps a direct `Fn(...)`
//! bound so rustc always infers unannotated closure parameters (`|ctx| ...`),
//! while a marker-generic output trait dispatches synchronously,
//! asynchronously, with fallible synchronous setup (`Result<Fut, Error>`), or
//! (for field resolvers) as a list stream — with zero extra allocations
//! or boxing on the synchronous and detached-async fast paths.
//!
//! The low-level trait entry points (`resolver_impl`, `query_impl`,
//! `mutation_impl`, `list_stream_impl`, `subscription_impl`,
//! `subscription_event_impl`, `entity_impl`)
//! accept both `artemis-core` / `artemis-federation` trait implementations and
//! `artemis-server`'s borrowing / detached async resolver traits.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use artemis_core::incremental::ListStreamResolver;
use artemis_core::{FieldResolver, Stream, SubscriptionResolver};
use artemis_federation::{EntityResolver, Representation};

use crate::__private::{MapErr, MapOk, SplitResult};
use crate::builder::{EntityMake, FieldKind, Make, PlainEntity, SubscribeResolverMake};
use crate::context::{Ctx, EntityCtx};
use crate::entity::{
    AsyncEntityFnAdapter, AsyncEntityResolver, BorrowingEntityAsyncFn, EntityAsyncErrFn,
    EntityAsyncFn, EntityAsyncOkFn, EntityFn, EntityTryAsyncErrFn, EntityTryAsyncFn,
    EntityTryAsyncOkFn, MacroBatchItems, MacroEntityBatchAsyncFn, MacroEntityBatchSyncFn,
    MacroEntityBatchTryAsyncFn,
};
use crate::error::Error;
use crate::local::IntoResolvedValue;
use crate::resolver::{
    AsyncErrFn, AsyncFieldResolver, AsyncFn, AsyncFnAdapter, AsyncOkFn, BorrowingAsyncFn,
    DetachedAsyncErrFn, DetachedAsyncFn, DetachedAsyncOkFn, DetachedErrResolver,
    DetachedFieldResolver, DetachedOkResolver, SyncFn, TryAsyncErrFn, TryAsyncFn, TryAsyncOkFn,
};
use crate::subscription::{
    AsyncStreamFnAdapter, AsyncStreamResolver, BorrowingListStreamAsyncFn,
    BorrowingSubscribeAsyncFn, DetachedListStreamAsyncErrFn, DetachedListStreamAsyncOkFn,
    IntoEvent, ListStreamAsyncErrFn, ListStreamAsyncFn, ListStreamAsyncOkFn, ListStreamFn,
    SubscribeAsyncErrFn, SubscribeAsyncFn, SubscribeAsyncOkFn, SubscribeFn,
    TryListStreamAsyncErrFn, TryListStreamAsyncFn, TryListStreamAsyncOkFn, TrySubscribeAsyncErrFn,
    TrySubscribeAsyncFn, TrySubscribeAsyncOkFn,
};

/// Internal marker types and opaque builder tokens used by the unified
/// [`crate::ServerBuilder`] registration traits.
#[doc(hidden)]
#[allow(missing_docs)]
pub mod marker {
    use std::marker::PhantomData;

    use crate::builder::{EntityMake, FieldKind, Make, SubscribeResolverMake};

    /// Sealed marker supertrait preventing external implementations of the
    /// registration traits.
    pub trait Sealed {}

    /// Crate-private capability token for internal trait methods.
    pub struct Token(pub(crate) ());

    /// Opaque field registration payload.
    pub struct BuiltField {
        pub(crate) kind: FieldKind,
        pub(crate) make: Make,
    }

    /// Opaque subscribe resolver payload.
    pub struct BuiltSubscribeResolver {
        pub(crate) make: SubscribeResolverMake,
    }

    /// Opaque entity resolver payload.
    pub struct BuiltEntity {
        pub(crate) make: EntityMake,
    }

    /// Single-value output item ([`crate::IntoResolvedValue`]).
    pub struct Value;
    /// Stream-of-items output for list fields ([`artemis_core::Stream`]).
    pub struct Stream;

    /// Synchronous closure (`Fn(...) -> Result<T, Error>`).
    pub struct Sync<Item = Value>(PhantomData<fn() -> Item>);
    /// Async closure (`Fn(...) -> impl Future<Output = Result<T, Error>>`).
    pub struct Async<Item = Value>(PhantomData<fn() -> Item>);
    /// Fallible-setup async closure (`Fn(...) -> Result<impl Future<...>, Error>`).
    pub struct TryAsync<Item = Value>(PhantomData<fn() -> Item>);
    /// Infallible-future async closure (`Fn(...) -> MapOk<Fut>`).
    pub struct AsyncOk<Item = Value>(PhantomData<fn() -> Item>);
    /// Fallible-setup, infallible-future async closure (`Fn(...) -> Result<MapOk<Fut>, Error>`).
    pub struct TryAsyncOk<Item = Value>(PhantomData<fn() -> Item>);
    /// Fallible-future async closure (`Fn(...) -> MapErr<Fut>`).
    pub struct AsyncErr<Item = Value>(PhantomData<fn() -> Item>);
    /// Fallible-setup, fallible-future async closure (`Fn(...) -> Result<MapErr<Fut>, Error>`).
    pub struct TryAsyncErr<Item = Value>(PhantomData<fn() -> Item>);

    /// Low-level `artemis-core` / `artemis-federation` trait implementation.
    pub struct Core;
    /// Borrowing async resolver trait (`AsyncFieldResolver`, `AsyncStreamResolver`, `AsyncEntityResolver`).
    pub struct Borrowing;
    /// Detached async field resolver trait (`DetachedFieldResolver`).
    pub struct Detached;
    /// Macro-generated detached async resolver (`DetachedOkResolver`).
    pub struct DetachedOk<Item = Value>(PhantomData<fn() -> Item>);
    /// Macro-generated detached async resolver (`DetachedErrResolver`).
    pub struct DetachedErr<Item = Value>(PhantomData<fn() -> Item>);
    /// Plain item in a batch entity `Vec<T>`.
    pub struct BatchPlain;
    /// Fallible item in a batch entity `Vec<Result<T, E>>`.
    pub struct BatchItemResult;
    /// Plain `Vec<Item>` batch entity output.
    pub struct BatchOuterPlain<Item>(PhantomData<fn() -> Item>);
    /// Fallible `Result<Vec<Item>, E>` batch entity output.
    pub struct BatchOuterResult<Item>(PhantomData<fn() -> Item>);

    impl Sealed for Value {}
    impl Sealed for Stream {}
    impl<Item: Sealed> Sealed for Sync<Item> {}
    impl<Item: Sealed> Sealed for Async<Item> {}
    impl<Item: Sealed> Sealed for TryAsync<Item> {}
    impl<Item: Sealed> Sealed for AsyncOk<Item> {}
    impl<Item: Sealed> Sealed for TryAsyncOk<Item> {}
    impl<Item: Sealed> Sealed for AsyncErr<Item> {}
    impl<Item: Sealed> Sealed for TryAsyncErr<Item> {}
    impl Sealed for Core {}
    impl Sealed for Borrowing {}
    impl Sealed for Detached {}
    impl<Item: Sealed> Sealed for DetachedOk<Item> {}
    impl<Item: Sealed> Sealed for DetachedErr<Item> {}
    impl Sealed for BatchPlain {}
    impl Sealed for BatchItemResult {}
    impl<Item: Sealed> Sealed for BatchOuterPlain<Item> {}
    impl<Item: Sealed> Sealed for BatchOuterResult<Item> {}
}

// ---------------------------------------------------------------------------
// Higher-ranked helper traits for named `async fn` resolvers
// ---------------------------------------------------------------------------

/// A named `async fn(&Ctx<'_>) -> Result<T, Error>` (or any `Fn(&'a Ctx<'a>)`
/// returning a future tied to `'a`) accepted by the `*_async_fn` methods on
/// [`crate::ServerBuilder`].
///
/// Implemented automatically for every `async fn(&Ctx<'_>) -> …`,
/// `async fn<'a>(&'a Ctx<'a>) -> …`, and `async fn<'a, 'b>(&'a Ctx<'b>) -> …`.
pub trait AsyncCtxFn<'a>: Fn(&'a Ctx<'a>) -> Self::Fut + Send + Sync + 'static {
    /// The future returned when invoked with a context borrowed for `'a`.
    type Fut: Future + 'a;
}

impl<'a, F, Fut> AsyncCtxFn<'a> for F
where
    F: Fn(&'a Ctx<'a>) -> Fut + Send + Sync + 'static,
    Fut: Future + 'a,
{
    type Fut = Fut;
}

/// A named `async fn(&EntityCtx<'_>, Representation) -> Result<T, Error>`
/// accepted by [`crate::ServerBuilder::entity_async_fn`].
pub trait AsyncEntityCtxFn<'a>:
    Fn(&'a EntityCtx<'a>, Representation) -> Self::Fut + Send + Sync + 'static
{
    /// The future returned when invoked with an entity context borrowed for `'a`.
    type Fut: Future + 'a;
}

impl<'a, F, Fut> AsyncEntityCtxFn<'a> for F
where
    F: Fn(&'a EntityCtx<'a>, Representation) -> Fut + Send + Sync + 'static,
    Fut: Future + 'a,
{
    type Fut = Fut;
}

/// A named `async fn(&EntityCtx<'_>, Vec<Representation>) -> Result<Vec<Result<T, Error>>, Error>`
/// accepted by [`crate::ServerBuilder::entity_batch_async_fn`].
pub trait AsyncEntityBatchCtxFn<'a>:
    Fn(&'a EntityCtx<'a>, Vec<Representation>) -> Self::Fut + Send + Sync + 'static
{
    /// The future returned when invoked with an entity context borrowed for `'a`.
    type Fut: Future + 'a;
}

impl<'a, F, Fut> AsyncEntityBatchCtxFn<'a> for F
where
    F: Fn(&'a EntityCtx<'a>, Vec<Representation>) -> Fut + Send + Sync + 'static,
    Fut: Future + 'a,
{
    type Fut = Fut;
}

// ---------------------------------------------------------------------------
// Field closure outputs (`query`, `mutation`, `resolver`)
// ---------------------------------------------------------------------------

/// A value or list-item stream produced by a field resolver closure.
///
/// Implemented for:
/// - any [`IntoResolvedValue`] type (every [`crate::IntoValue`] type,
///   [`crate::Value`], [`crate::WithLocal`], etc.);
/// - any [`Stream`] whose items implement [`IntoEvent`] (registers the field
///   as a list-stream resolver for `@stream` and list collection).
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be returned from a field resolver",
    label = "expected a GraphQL value (`IntoResolvedValue` / `IntoValue`) or a `Stream` of list items (`Stream<Item: IntoEvent> + Send + 'static`)"
)]
pub trait FieldItem<M: marker::Sealed>: Sized {
    #[doc(hidden)]
    fn build_sync<F>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<Self, Error> + Send + Sync + 'static;

    #[doc(hidden)]
    fn build_async<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, Error>> + Send + 'static;

    #[doc(hidden)]
    fn build_try_async<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<Fut, Error> + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, Error>> + Send + 'static;

    #[doc(hidden)]
    fn build_borrowing_async<F>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: for<'a> AsyncCtxFn<'a>,
        for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<Self, Error>> + Send;

    #[doc(hidden)]
    fn build_async_ok<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> MapOk<Fut> + Send + Sync + 'static,
        Fut: Future<Output = Self> + Send + 'static;

    #[doc(hidden)]
    fn build_try_async_ok<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<MapOk<Fut>, Error> + Send + Sync + 'static,
        Fut: Future<Output = Self> + Send + 'static;

    #[doc(hidden)]
    fn build_async_err<F, Fut, E>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> MapErr<Fut> + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, E>> + Send + 'static,
        E: Into<Error>;

    #[doc(hidden)]
    fn build_try_async_err<F, Fut, E>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<MapErr<Fut>, Error> + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, E>> + Send + 'static,
        E: Into<Error>;

    #[doc(hidden)]
    fn build_detached_ok<R>(r: R, is_event: bool, _: marker::Token) -> marker::BuiltField
    where
        R: DetachedOkResolver<Output = Self>;

    #[doc(hidden)]
    fn build_detached_err<R, Out>(r: R, is_event: bool, _: marker::Token) -> marker::BuiltField
    where
        Out: SplitResult<Ok = Self> + 'static,
        R: DetachedErrResolver<Output = Out>;
}

impl<T: IntoResolvedValue + 'static> FieldItem<marker::Value> for T {
    fn build_sync<F>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<Self, Error> + Send + Sync + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::Resolver,
            make: Make::Field(Box::new(move |shared| {
                Arc::new(SyncFn {
                    f,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }

    fn build_async<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, Error>> + Send + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::Resolver,
            make: Make::Field(Box::new(move |shared| {
                Arc::new(AsyncFn {
                    f,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }

    fn build_try_async<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<Fut, Error> + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, Error>> + Send + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::Resolver,
            make: Make::Field(Box::new(move |shared| {
                Arc::new(TryAsyncFn {
                    f,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }

    fn build_borrowing_async<F>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: for<'a> AsyncCtxFn<'a>,
        for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<Self, Error>> + Send,
    {
        marker::BuiltField {
            kind: FieldKind::Resolver,
            make: Make::Field(Box::new(move |shared| {
                Arc::new(BorrowingAsyncFn {
                    resolver: AsyncFnAdapter {
                        f,
                        _out: PhantomData::<fn() -> Self>,
                    },
                    shared: Arc::clone(shared),
                })
            })),
        }
    }

    fn build_async_ok<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> MapOk<Fut> + Send + Sync + 'static,
        Fut: Future<Output = Self> + Send + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::Resolver,
            make: Make::Field(Box::new(move |shared| {
                Arc::new(AsyncOkFn {
                    f,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }

    fn build_try_async_ok<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<MapOk<Fut>, Error> + Send + Sync + 'static,
        Fut: Future<Output = Self> + Send + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::Resolver,
            make: Make::Field(Box::new(move |shared| {
                Arc::new(TryAsyncOkFn {
                    f,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }

    fn build_async_err<F, Fut, E>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> MapErr<Fut> + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, E>> + Send + 'static,
        E: Into<Error>,
    {
        marker::BuiltField {
            kind: FieldKind::Resolver,
            make: Make::Field(Box::new(move |shared| {
                Arc::new(AsyncErrFn {
                    f,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }

    fn build_try_async_err<F, Fut, E>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<MapErr<Fut>, Error> + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, E>> + Send + 'static,
        E: Into<Error>,
    {
        marker::BuiltField {
            kind: FieldKind::Resolver,
            make: Make::Field(Box::new(move |shared| {
                Arc::new(TryAsyncErrFn {
                    f,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }

    fn build_detached_ok<R>(r: R, is_event: bool, _: marker::Token) -> marker::BuiltField
    where
        R: DetachedOkResolver<Output = Self>,
    {
        marker::BuiltField {
            kind: if is_event {
                FieldKind::SubscriptionEvent
            } else {
                FieldKind::Resolver
            },
            make: Make::Field(Box::new(move |shared| {
                Arc::new(DetachedAsyncOkFn {
                    resolver: r,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }

    fn build_detached_err<R, Out>(r: R, is_event: bool, _: marker::Token) -> marker::BuiltField
    where
        Out: SplitResult<Ok = Self> + 'static,
        R: DetachedErrResolver<Output = Out>,
    {
        marker::BuiltField {
            kind: if is_event {
                FieldKind::SubscriptionEvent
            } else {
                FieldKind::Resolver
            },
            make: Make::Field(Box::new(move |shared| {
                Arc::new(DetachedAsyncErrFn {
                    resolver: r,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }
}

impl<S> FieldItem<marker::Stream> for S
where
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn build_sync<F>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<Self, Error> + Send + Sync + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStream(Box::new(move |shared| {
                Arc::new(ListStreamFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }

    fn build_async<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, Error>> + Send + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStream(Box::new(move |shared| {
                Arc::new(ListStreamAsyncFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }

    fn build_try_async<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<Fut, Error> + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, Error>> + Send + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStream(Box::new(move |shared| {
                Arc::new(TryListStreamAsyncFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }

    fn build_borrowing_async<F>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: for<'a> AsyncCtxFn<'a>,
        for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<Self, Error>> + Send,
    {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStream(Box::new(move |shared| {
                Arc::new(BorrowingListStreamAsyncFn {
                    resolver: AsyncStreamFnAdapter {
                        f,
                        _stream: PhantomData::<fn() -> Self>,
                    },
                    shared: Arc::clone(shared),
                })
            })),
        }
    }

    fn build_async_ok<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> MapOk<Fut> + Send + Sync + 'static,
        Fut: Future<Output = Self> + Send + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStream(Box::new(move |shared| {
                Arc::new(ListStreamAsyncOkFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }

    fn build_try_async_ok<F, Fut>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<MapOk<Fut>, Error> + Send + Sync + 'static,
        Fut: Future<Output = Self> + Send + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStream(Box::new(move |shared| {
                Arc::new(TryListStreamAsyncOkFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }

    fn build_async_err<F, Fut, E>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> MapErr<Fut> + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, E>> + Send + 'static,
        E: Into<Error>,
    {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStream(Box::new(move |shared| {
                Arc::new(ListStreamAsyncErrFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }

    fn build_try_async_err<F, Fut, E>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Result<MapErr<Fut>, Error> + Send + Sync + 'static,
        Fut: Future<Output = Result<Self, E>> + Send + 'static,
        E: Into<Error>,
    {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStream(Box::new(move |shared| {
                Arc::new(TryListStreamAsyncErrFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }

    fn build_detached_ok<R>(r: R, _is_event: bool, _: marker::Token) -> marker::BuiltField
    where
        R: DetachedOkResolver<Output = Self>,
    {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStream(Box::new(move |shared| {
                Arc::new(DetachedListStreamAsyncOkFn {
                    resolver: r,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }

    fn build_detached_err<R, Out>(r: R, _is_event: bool, _: marker::Token) -> marker::BuiltField
    where
        Out: SplitResult<Ok = Self> + 'static,
        R: DetachedErrResolver<Output = Out>,
    {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStream(Box::new(move |shared| {
                Arc::new(DetachedListStreamAsyncErrFn {
                    resolver: r,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }
}

/// Return type accepted by [`crate::ServerBuilder::query`],
/// [`crate::ServerBuilder::mutation`], and [`crate::ServerBuilder::resolver`].
///
/// Implemented for:
/// - `Result<T, Error>` (synchronous, zero boxing);
/// - `Fut` where `Fut: Future<Output = Result<T, Error>> + Send + 'static`
///   (async on the zero-clone detached fast path);
/// - `Result<Fut, Error>` where `Fut: Future<Output = Result<T, Error>> + Send + 'static`
///   (fallible synchronous setup where `?` works at the lookup and setup errors
///   short-circuit without boxing);
///
/// where `T` is either a single GraphQL value ([`IntoResolvedValue`]) or a
/// [`Stream`] of list items ([`IntoEvent`]) for a list field.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid field resolver return type",
    label = "expected `Result<T, Error>`, an `async` future resolving to `Result<T, Error>`, or `Result<Fut, Error>` (where `T` is a GraphQL value or a `Stream` for a list field)"
)]
pub trait FieldOutput<M: marker::Sealed>: Sized {
    #[doc(hidden)]
    fn into_built<F>(f: F, token: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static;
}

impl<T, M> FieldOutput<marker::Sync<M>> for Result<T, Error>
where
    M: marker::Sealed,
    T: FieldItem<M>,
{
    fn into_built<F>(f: F, token: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        T::build_sync(f, token)
    }
}

impl<Fut, T, M> FieldOutput<marker::Async<M>> for Fut
where
    M: marker::Sealed,
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: FieldItem<M>,
{
    fn into_built<F>(f: F, token: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        T::build_async(f, token)
    }
}

impl<Fut, T, M> FieldOutput<marker::TryAsync<M>> for Result<Fut, Error>
where
    M: marker::Sealed,
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: FieldItem<M>,
{
    fn into_built<F>(f: F, token: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        T::build_try_async(f, token)
    }
}

// ---------------------------------------------------------------------------
// Single-value closure outputs (`subscription_event`)
// ---------------------------------------------------------------------------

/// Return type accepted by [`crate::ServerBuilder::subscription_event`]:
/// `Result<T, Error>`, an `async` future resolving to `Result<T, Error>`, or
/// `Result<Fut, Error>` with fallible synchronous setup, where `T` implements
/// [`IntoResolvedValue`].
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid event resolver return type",
    label = "expected `Result<T, Error>`, an `async` future resolving to `Result<T, Error>`, or `Result<Fut, Error>`"
)]
pub trait EventOutput<M: marker::Sealed>: Sized {
    #[doc(hidden)]
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static;
}

impl<T> EventOutput<marker::Sync> for Result<T, Error>
where
    T: IntoResolvedValue + 'static,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::SubscriptionEvent,
            make: Make::Field(Box::new(move |shared| {
                Arc::new(SyncFn {
                    f,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }
}

impl<Fut, T> EventOutput<marker::Async> for Fut
where
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + 'static,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::SubscriptionEvent,
            make: Make::Field(Box::new(move |shared| {
                Arc::new(AsyncFn {
                    f,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }
}

impl<Fut, T> EventOutput<marker::TryAsync> for Result<Fut, Error>
where
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + 'static,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltField {
            kind: FieldKind::SubscriptionEvent,
            make: Make::Field(Box::new(move |shared| {
                Arc::new(TryAsyncFn {
                    f,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }
}

// ---------------------------------------------------------------------------
// Subscribe closure outputs (`subscription`)
// ---------------------------------------------------------------------------

/// Return type accepted by [`crate::ServerBuilder::subscription`]:
/// `Result<S, Error>`, an `async` future resolving to `Result<S, Error>`, or
/// `Result<Fut, Error>` with fallible synchronous setup, where `S` is a
/// [`Stream`] whose items implement [`IntoEvent`].
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid subscribe resolver return type",
    label = "expected `Result<S, Error>`, an `async` future resolving to `Result<S, Error>`, or `Result<Fut, Error>` where `S: Stream<Item: IntoEvent> + Send + 'static`"
)]
pub trait SubscriptionOutput<M: marker::Sealed>: Sized {
    #[doc(hidden)]
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltSubscribeResolver
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static;
}

impl<S> SubscriptionOutput<marker::Sync> for Result<S, Error>
where
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltSubscribeResolver
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltSubscribeResolver {
            make: SubscribeResolverMake::Factory(Box::new(move |shared| {
                Arc::new(SubscribeFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }
}

impl<Fut, S> SubscriptionOutput<marker::Async> for Fut
where
    Fut: Future<Output = Result<S, Error>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltSubscribeResolver
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltSubscribeResolver {
            make: SubscribeResolverMake::Factory(Box::new(move |shared| {
                Arc::new(SubscribeAsyncFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }
}

impl<Fut, S> SubscriptionOutput<marker::TryAsync> for Result<Fut, Error>
where
    Fut: Future<Output = Result<S, Error>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltSubscribeResolver
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltSubscribeResolver {
            make: SubscribeResolverMake::Factory(Box::new(move |shared| {
                Arc::new(TrySubscribeAsyncFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }
}

// ---------------------------------------------------------------------------
// Per-representation entity closure outputs (`entity`)
// ---------------------------------------------------------------------------

/// Return type accepted by [`crate::ServerBuilder::entity`]:
/// `Result<T, Error>`, an `async` future resolving to `Result<T, Error>`, or
/// `Result<Fut, Error>` with fallible synchronous setup, where `T` implements
/// [`IntoResolvedValue`].
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid entity resolver return type",
    label = "expected `Result<T, Error>`, an `async` future resolving to `Result<T, Error>`, or `Result<Fut, Error>`"
)]
pub trait EntityOutput<M: marker::Sealed>: Sized {
    #[doc(hidden)]
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Representation) -> Self + Send + Sync + 'static;
}

impl<T> EntityOutput<marker::Sync> for Result<T, Error>
where
    T: IntoResolvedValue + 'static,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Representation) -> Self + Send + Sync + 'static,
    {
        marker::BuiltEntity {
            make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
                Arc::new(EntityFn {
                    f,
                    shared: Arc::clone(shared),
                }) as Arc<dyn EntityResolver>
            }))),
        }
    }
}

impl<Fut, T> EntityOutput<marker::Async> for Fut
where
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Representation) -> Self + Send + Sync + 'static,
    {
        marker::BuiltEntity {
            make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
                Arc::new(EntityAsyncFn {
                    f,
                    shared: Arc::clone(shared),
                }) as Arc<dyn EntityResolver>
            }))),
        }
    }
}

impl<Fut, T> EntityOutput<marker::TryAsync> for Result<Fut, Error>
where
    Fut: Future<Output = Result<T, Error>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Representation) -> Self + Send + Sync + 'static,
    {
        marker::BuiltEntity {
            make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
                Arc::new(EntityTryAsyncFn {
                    f,
                    shared: Arc::clone(shared),
                }) as Arc<dyn EntityResolver>
            }))),
        }
    }
}

/// Build a borrowing event resolver from a named `async fn`.
pub(crate) fn build_subscription_event_async_fn<F, T>(f: F) -> marker::BuiltField
where
    F: for<'a> AsyncCtxFn<'a>,
    for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<T, Error>> + Send,
    T: IntoResolvedValue + 'static,
{
    marker::BuiltField {
        kind: FieldKind::SubscriptionEvent,
        make: Make::Field(Box::new(move |shared| {
            Arc::new(BorrowingAsyncFn {
                resolver: AsyncFnAdapter {
                    f,
                    _out: PhantomData::<fn() -> T>,
                },
                shared: Arc::clone(shared),
            })
        })),
    }
}

/// Build a borrowing subscribe resolver from a named `async fn`.
pub(crate) fn build_subscription_async_fn<F, S>(f: F) -> marker::BuiltSubscribeResolver
where
    F: for<'a> AsyncCtxFn<'a>,
    for<'a> <F as AsyncCtxFn<'a>>::Fut: Future<Output = Result<S, Error>> + Send,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    marker::BuiltSubscribeResolver {
        make: SubscribeResolverMake::Factory(Box::new(move |shared| {
            Arc::new(BorrowingSubscribeAsyncFn {
                resolver: AsyncStreamFnAdapter {
                    f,
                    _stream: PhantomData::<fn() -> S>,
                },
                shared: Arc::clone(shared),
            })
        })),
    }
}

/// Build a borrowing per-representation entity resolver from a named `async fn`.
pub(crate) fn build_entity_async_fn<F, T>(f: F) -> marker::BuiltEntity
where
    F: for<'a> AsyncEntityCtxFn<'a>,
    for<'a> <F as AsyncEntityCtxFn<'a>>::Fut: Future<Output = Result<T, Error>> + Send,
    T: IntoResolvedValue + Send + 'static,
{
    marker::BuiltEntity {
        make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
            Arc::new(BorrowingEntityAsyncFn {
                resolver: AsyncEntityFnAdapter {
                    f,
                    _out: PhantomData::<fn() -> T>,
                },
                shared: Arc::clone(shared),
            }) as Arc<dyn EntityResolver>
        }))),
    }
}

// ---------------------------------------------------------------------------
// Low-level trait entry points (`*_impl`)
// ---------------------------------------------------------------------------

/// A trait-based field resolver accepted by
/// [`crate::ServerBuilder::resolver_impl`],
/// [`crate::ServerBuilder::query_impl`],
/// [`crate::ServerBuilder::mutation_impl`], and
/// [`crate::ServerBuilder::subscription_event_impl`].
///
/// Implemented for `artemis-core`'s [`FieldResolver`], [`AsyncFieldResolver`], and
/// [`DetachedFieldResolver`].
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a field resolver",
    label = "expected a type implementing `FieldResolver`, `AsyncFieldResolver`, or `DetachedFieldResolver`"
)]
pub trait IntoFieldResolver<M: marker::Sealed>: Sized {
    #[doc(hidden)]
    fn into_built(self, is_event: bool, _: marker::Token) -> marker::BuiltField;
}

impl<R> IntoFieldResolver<marker::Core> for R
where
    R: FieldResolver + 'static,
{
    fn into_built(self, is_event: bool, _: marker::Token) -> marker::BuiltField {
        marker::BuiltField {
            kind: if is_event {
                FieldKind::SubscriptionEvent
            } else {
                FieldKind::Resolver
            },
            make: Make::FieldReady(self.into_shared()),
        }
    }
}

impl<R> IntoFieldResolver<marker::Borrowing> for R
where
    R: AsyncFieldResolver,
{
    fn into_built(self, is_event: bool, _: marker::Token) -> marker::BuiltField {
        marker::BuiltField {
            kind: if is_event {
                FieldKind::SubscriptionEvent
            } else {
                FieldKind::Resolver
            },
            make: Make::Field(Box::new(move |shared| {
                Arc::new(BorrowingAsyncFn {
                    resolver: self,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }
}

impl<R> IntoFieldResolver<marker::Detached> for R
where
    R: DetachedFieldResolver,
{
    fn into_built(self, is_event: bool, _: marker::Token) -> marker::BuiltField {
        marker::BuiltField {
            kind: if is_event {
                FieldKind::SubscriptionEvent
            } else {
                FieldKind::Resolver
            },
            make: Make::Field(Box::new(move |shared| {
                Arc::new(DetachedAsyncFn {
                    resolver: self,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }
}

/// A trait-based list-stream resolver accepted by
/// [`crate::ServerBuilder::list_stream_impl`].
///
/// Implemented for `artemis-core`'s [`ListStreamResolver`] and
/// [`AsyncStreamResolver`].
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a list-stream resolver",
    label = "expected a type implementing `ListStreamResolver` or `AsyncStreamResolver`"
)]
pub trait IntoListStreamResolver<M: marker::Sealed>: Sized {
    #[doc(hidden)]
    fn into_built(self, _: marker::Token) -> marker::BuiltField;
}

impl<R> IntoListStreamResolver<marker::Core> for R
where
    R: ListStreamResolver + 'static,
{
    fn into_built(self, _: marker::Token) -> marker::BuiltField {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStreamReady(self.into_shared()),
        }
    }
}

impl<R> IntoListStreamResolver<marker::Borrowing> for R
where
    R: AsyncStreamResolver,
{
    fn into_built(self, _: marker::Token) -> marker::BuiltField {
        marker::BuiltField {
            kind: FieldKind::ListStream,
            make: Make::ListStream(Box::new(move |shared| {
                Arc::new(BorrowingListStreamAsyncFn {
                    resolver: self,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }
}

/// A trait-based subscribe resolver accepted by
/// [`crate::ServerBuilder::subscription_impl`].
///
/// Implemented for `artemis-core`'s [`SubscriptionResolver`] and
/// [`AsyncStreamResolver`].
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a subscribe resolver",
    label = "expected a type implementing `SubscriptionResolver` or `AsyncStreamResolver`"
)]
pub trait IntoSubscriptionResolver<M: marker::Sealed>: Sized {
    #[doc(hidden)]
    fn into_built(self, _: marker::Token) -> marker::BuiltSubscribeResolver;
}

impl<R> IntoSubscriptionResolver<marker::Core> for R
where
    R: SubscriptionResolver + 'static,
{
    fn into_built(self, _: marker::Token) -> marker::BuiltSubscribeResolver {
        marker::BuiltSubscribeResolver {
            make: SubscribeResolverMake::Ready(self.into_shared()),
        }
    }
}

impl<R> IntoSubscriptionResolver<marker::Borrowing> for R
where
    R: AsyncStreamResolver,
{
    fn into_built(self, _: marker::Token) -> marker::BuiltSubscribeResolver {
        marker::BuiltSubscribeResolver {
            make: SubscribeResolverMake::Factory(Box::new(move |shared| {
                Arc::new(BorrowingSubscribeAsyncFn {
                    resolver: self,
                    shared: Arc::clone(shared),
                })
            })),
        }
    }
}

/// A trait-based entity resolver accepted by
/// [`crate::ServerBuilder::entity_impl`].
///
/// Implemented for `artemis-federation`'s [`EntityResolver`] and
/// [`AsyncEntityResolver`].
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an entity resolver",
    label = "expected a type implementing `EntityResolver` or `AsyncEntityResolver`"
)]
pub trait IntoEntityResolver<M: marker::Sealed>: Sized {
    #[doc(hidden)]
    fn into_built(self, _: marker::Token) -> marker::BuiltEntity;
}

impl<R> IntoEntityResolver<marker::Core> for R
where
    R: EntityResolver + 'static,
{
    fn into_built(self, _: marker::Token) -> marker::BuiltEntity {
        marker::BuiltEntity {
            make: EntityMake::Ready(self.into_shared()),
        }
    }
}

impl<R> IntoEntityResolver<marker::Borrowing> for R
where
    R: AsyncEntityResolver,
{
    fn into_built(self, _: marker::Token) -> marker::BuiltEntity {
        marker::BuiltEntity {
            make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
                Arc::new(BorrowingEntityAsyncFn {
                    resolver: self,
                    shared: Arc::clone(shared),
                }) as Arc<dyn EntityResolver>
            }))),
        }
    }
}

// ---------------------------------------------------------------------------
// Internal macro-only registration traits (kept separate from public
// `FieldOutput` / `SubscriptionOutput` / `EntityOutput` / `IntoFieldResolver`
// so hand-written API diagnostics never mention `__private` wrappers).
// ---------------------------------------------------------------------------

#[doc(hidden)]
#[allow(missing_docs)]
pub trait MacroFieldOutput<M: marker::Sealed>: Sized {
    fn into_built<F>(f: F, token: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static;
}

impl<Fut, T, M> MacroFieldOutput<marker::AsyncOk<M>> for MapOk<Fut>
where
    M: marker::Sealed,
    Fut: Future<Output = T> + Send + 'static,
    T: FieldItem<M>,
{
    fn into_built<F>(f: F, token: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        T::build_async_ok(f, token)
    }
}

impl<Fut, T, M> MacroFieldOutput<marker::TryAsyncOk<M>> for Result<MapOk<Fut>, Error>
where
    M: marker::Sealed,
    Fut: Future<Output = T> + Send + 'static,
    T: FieldItem<M>,
{
    fn into_built<F>(f: F, token: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        T::build_try_async_ok(f, token)
    }
}

impl<Fut, T, E, M> MacroFieldOutput<marker::AsyncErr<M>> for MapErr<Fut>
where
    M: marker::Sealed,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: FieldItem<M>,
    E: Into<Error>,
{
    fn into_built<F>(f: F, token: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        T::build_async_err(f, token)
    }
}

impl<Fut, T, E, M> MacroFieldOutput<marker::TryAsyncErr<M>> for Result<MapErr<Fut>, Error>
where
    M: marker::Sealed,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: FieldItem<M>,
    E: Into<Error>,
{
    fn into_built<F>(f: F, token: marker::Token) -> marker::BuiltField
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        T::build_try_async_err(f, token)
    }
}

#[doc(hidden)]
#[allow(missing_docs)]
pub trait MacroDetachedFieldResolver<M: marker::Sealed>: Sized {
    fn into_built(self, token: marker::Token) -> marker::BuiltField;
}

impl<R, M> MacroDetachedFieldResolver<marker::DetachedOk<M>> for R
where
    M: marker::Sealed,
    R: DetachedOkResolver,
    R::Output: FieldItem<M>,
{
    fn into_built(self, token: marker::Token) -> marker::BuiltField {
        R::Output::build_detached_ok(self, false, token)
    }
}

impl<R, M> MacroDetachedFieldResolver<marker::DetachedErr<M>> for R
where
    M: marker::Sealed,
    R: DetachedErrResolver,
    <R::Output as SplitResult>::Ok: FieldItem<M>,
{
    fn into_built(self, token: marker::Token) -> marker::BuiltField {
        <R::Output as SplitResult>::Ok::build_detached_err(self, false, token)
    }
}

#[doc(hidden)]
#[allow(missing_docs)]
pub trait MacroSubscriptionOutput<M: marker::Sealed>: Sized {
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltSubscribeResolver
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static;
}

impl<Fut, S> MacroSubscriptionOutput<marker::AsyncOk> for MapOk<Fut>
where
    Fut: Future<Output = S> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltSubscribeResolver
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltSubscribeResolver {
            make: SubscribeResolverMake::Factory(Box::new(move |shared| {
                Arc::new(SubscribeAsyncOkFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }
}

impl<Fut, S> MacroSubscriptionOutput<marker::TryAsyncOk> for Result<MapOk<Fut>, Error>
where
    Fut: Future<Output = S> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltSubscribeResolver
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltSubscribeResolver {
            make: SubscribeResolverMake::Factory(Box::new(move |shared| {
                Arc::new(TrySubscribeAsyncOkFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }
}

impl<Fut, S, E> MacroSubscriptionOutput<marker::AsyncErr> for MapErr<Fut>
where
    Fut: Future<Output = Result<S, E>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
    E: Into<Error>,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltSubscribeResolver
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltSubscribeResolver {
            make: SubscribeResolverMake::Factory(Box::new(move |shared| {
                Arc::new(SubscribeAsyncErrFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }
}

impl<Fut, S, E> MacroSubscriptionOutput<marker::TryAsyncErr> for Result<MapErr<Fut>, Error>
where
    Fut: Future<Output = Result<S, E>> + Send + 'static,
    S: Stream + Send + 'static,
    S::Item: IntoEvent,
    E: Into<Error>,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltSubscribeResolver
    where
        F: Fn(Ctx<'_>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltSubscribeResolver {
            make: SubscribeResolverMake::Factory(Box::new(move |shared| {
                Arc::new(TrySubscribeAsyncErrFn {
                    f,
                    shared: Arc::clone(shared),
                    _stream: PhantomData,
                })
            })),
        }
    }
}

#[doc(hidden)]
#[allow(missing_docs)]
pub trait MacroEntityOutput<M: marker::Sealed>: Sized {
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Representation) -> Self + Send + Sync + 'static;
}

impl<Fut, T> MacroEntityOutput<marker::AsyncOk> for MapOk<Fut>
where
    Fut: Future<Output = T> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Representation) -> Self + Send + Sync + 'static,
    {
        marker::BuiltEntity {
            make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
                Arc::new(EntityAsyncOkFn {
                    f,
                    shared: Arc::clone(shared),
                }) as Arc<dyn EntityResolver>
            }))),
        }
    }
}

impl<Fut, T> MacroEntityOutput<marker::TryAsyncOk> for Result<MapOk<Fut>, Error>
where
    Fut: Future<Output = T> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Representation) -> Self + Send + Sync + 'static,
    {
        marker::BuiltEntity {
            make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
                Arc::new(EntityTryAsyncOkFn {
                    f,
                    shared: Arc::clone(shared),
                }) as Arc<dyn EntityResolver>
            }))),
        }
    }
}

impl<Fut, T, E> MacroEntityOutput<marker::AsyncErr> for MapErr<Fut>
where
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
    E: Into<Error>,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Representation) -> Self + Send + Sync + 'static,
    {
        marker::BuiltEntity {
            make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
                Arc::new(EntityAsyncErrFn {
                    f,
                    shared: Arc::clone(shared),
                }) as Arc<dyn EntityResolver>
            }))),
        }
    }
}

impl<Fut, T, E> MacroEntityOutput<marker::TryAsyncErr> for Result<MapErr<Fut>, Error>
where
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: IntoResolvedValue + Send + 'static,
    E: Into<Error>,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Representation) -> Self + Send + Sync + 'static,
    {
        marker::BuiltEntity {
            make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
                Arc::new(EntityTryAsyncErrFn {
                    f,
                    shared: Arc::clone(shared),
                }) as Arc<dyn EntityResolver>
            }))),
        }
    }
}

#[doc(hidden)]
#[allow(missing_docs)]
pub trait MacroEntityBatchOutput<M: marker::Sealed>: Sized {
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Vec<Representation>) -> Self + Send + Sync + 'static;
}

impl<Out, M> MacroEntityBatchOutput<marker::Sync<M>> for Result<Out, Error>
where
    M: marker::Sealed + 'static,
    Out: MacroBatchItems<M> + 'static,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Vec<Representation>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltEntity {
            make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
                Arc::new(MacroEntityBatchSyncFn::<F, M> {
                    f,
                    shared: Arc::clone(shared),
                    _marker: PhantomData,
                }) as Arc<dyn EntityResolver>
            }))),
        }
    }
}

impl<Fut, Out, M> MacroEntityBatchOutput<marker::AsyncOk<M>> for MapOk<Fut>
where
    M: marker::Sealed + 'static,
    Fut: Future<Output = Out> + Send + 'static,
    Out: MacroBatchItems<M> + 'static,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Vec<Representation>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltEntity {
            make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
                Arc::new(MacroEntityBatchAsyncFn::<F, M> {
                    f,
                    shared: Arc::clone(shared),
                    _marker: PhantomData,
                }) as Arc<dyn EntityResolver>
            }))),
        }
    }
}

impl<Fut, Out, M> MacroEntityBatchOutput<marker::TryAsyncOk<M>> for Result<MapOk<Fut>, Error>
where
    M: marker::Sealed + 'static,
    Fut: Future<Output = Out> + Send + 'static,
    Out: MacroBatchItems<M> + 'static,
{
    fn into_built<F>(f: F, _: marker::Token) -> marker::BuiltEntity
    where
        F: Fn(EntityCtx<'_>, Vec<Representation>) -> Self + Send + Sync + 'static,
    {
        marker::BuiltEntity {
            make: EntityMake::Factory(Box::new(PlainEntity(move |shared: &Arc<_>| {
                Arc::new(MacroEntityBatchTryAsyncFn::<F, M> {
                    f,
                    shared: Arc::clone(shared),
                    _marker: PhantomData,
                }) as Arc<dyn EntityResolver>
            }))),
        }
    }
}
