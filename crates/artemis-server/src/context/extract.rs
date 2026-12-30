use std::borrow::Cow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use artemis_core::{
    CacheHint, Cancellation, LocalContext, OrderedMap, ResponseHeadersHandle, Schema,
    SelectionSetLookahead, Value,
};
use artemis_dataloader::{BatchLoader, DataLoader, TryBatchLoader, TryLoader};

use super::app_data::{ContextData, missing_data, missing_local};
use super::ctx::Ctx;
use super::entity_ctx::EntityCtx;
use crate::error::Error;

/// Shared request context interface implemented by both [`Ctx`] and
/// [`EntityCtx`].
///
/// Covers the common surface shared by field resolvers and Apollo Federation
/// `_entities` resolvers — dependency injection, local context, request-scoped
/// dataloaders, schema access, request extensions, selection-set lookahead,
/// cancellation/deadlines, response headers, cache hints, and
/// [`FromRequestCtx`] extraction — so shared helpers and custom extractors can
/// be written once against `&impl RequestCtx` without duplicating code for
/// [`Ctx`] and [`EntityCtx`].
///
/// Because methods such as [`data`](Self::data) and [`loader`](Self::loader)
/// are generic, `RequestCtx` is not dyn-compatible; accept `&impl RequestCtx`
/// or `<C: RequestCtx>(ctx: &C)` for zero-overhead monomorphization.
pub trait RequestCtx {
    /// Look up an injected value of type `T` (request data shadowing
    /// application data), returning `None` when absent.
    fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&T>;

    /// Look up an injected value as a shared `Arc<T>` (cloning only the
    /// `Arc`, never `T`), returning `None` when absent.
    fn data_arc_opt<T: Send + Sync + 'static>(&self) -> Option<Arc<T>>;

    /// Snapshot this request's dependency-injection data, extensions, and
    /// cancellation handle into an owned, `'static` [`ContextData`].
    fn context_data(&self) -> ContextData;

    /// The full subtree-scoped [`LocalContext`] inherited by this resolver.
    fn local_context(&self) -> &LocalContext;

    /// This request's typed dataloader for `L`.
    fn loader<L: BatchLoader + 'static>(&self) -> Result<DataLoader<L>, Error>;

    /// This request's dataloader registered under `name`.
    fn loader_named<L: BatchLoader + 'static>(&self, name: &str) -> Result<DataLoader<L>, Error>;

    /// Shorthand for `self.loader::<TryLoader<L>>()` to look up a registered
    /// [`TryBatchLoader`].
    #[inline]
    fn loader_try<L: TryBatchLoader + 'static>(&self) -> Result<DataLoader<TryLoader<L>>, Error> {
        self.loader::<TryLoader<L>>()
    }

    /// Shorthand for `self.loader_named::<TryLoader<L>>(name)` to look up a
    /// named [`TryBatchLoader`].
    #[inline]
    fn loader_try_named<L: TryBatchLoader + 'static>(
        &self,
        name: &str,
    ) -> Result<DataLoader<TryLoader<L>>, Error> {
        self.loader_named::<TryLoader<L>>(name)
    }

    /// The executable [`Schema`].
    fn schema(&self) -> &Schema;

    /// The request's `extensions` map, if available.
    fn request_extensions(&self) -> Option<&OrderedMap<String, Value>>;

    /// Lazy lookahead view over this resolver's selection set.
    fn selection_set(&self) -> SelectionSetLookahead<'_>;

    /// Cooperative cancellation and deadline handle for this request, if a
    /// timeout or deadline is active.
    fn cancellation(&self) -> Option<&Cancellation>;

    /// Set an outgoing HTTP response header, replacing any earlier value for
    /// the same header name.
    fn set_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    );

    /// Append an outgoing HTTP response header value without removing earlier
    /// values for the same header name.
    fn append_response_header(
        &self,
        name: impl Into<Cow<'static, str>>,
        value: impl Into<Cow<'static, str>>,
    );

    /// Return a cloneable `'static` handle for setting or appending HTTP
    /// response headers from inside an `async move` block.
    fn response_headers(&self) -> ResponseHeadersHandle;

    /// Set a dynamic cache control hint for this field or entity batch.
    fn set_cache_hint(&self, hint: CacheHint);

    /// Look up an injected value of type `T` (request data shadowing
    /// application data), failing with an internal error when absent.
    #[inline]
    fn data<T: Send + Sync + 'static>(&self) -> Result<&T, Error> {
        self.data_opt::<T>().ok_or_else(missing_data::<T>)
    }

    /// Look up an injected value as a shared `Arc<T>`, failing with an
    /// internal error when absent.
    #[inline]
    fn data_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        self.data_arc_opt::<T>().ok_or_else(missing_data::<T>)
    }

    /// Look up a subtree-scoped local context value of type `T`, failing with
    /// an internal error when absent.
    #[inline]
    fn local<T: Send + Sync + 'static>(&self) -> Result<&T, Error> {
        self.local_opt::<T>().ok_or_else(missing_local::<T>)
    }

    /// Look up a subtree-scoped local context value of type `T`, returning
    /// `None` when absent.
    #[inline]
    fn local_opt<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.local_context().get::<T>()
    }

    /// Look up a subtree-scoped local context value as a shared `Arc<T>`,
    /// failing with an internal error when absent.
    #[inline]
    fn local_arc<T: Send + Sync + 'static>(&self) -> Result<Arc<T>, Error> {
        self.local_context()
            .get_arc::<T>()
            .ok_or_else(missing_local::<T>)
    }

    /// Absolute deadline for this request, if a timeout is configured.
    #[inline]
    fn deadline(&self) -> Option<Instant> {
        self.cancellation().and_then(Cancellation::deadline)
    }

    /// Remaining time until this request's deadline (`Some(Duration::ZERO)`
    /// once cancelled or expired, `None` if no timeout is configured).
    #[inline]
    fn remaining_timeout(&self) -> Option<Duration> {
        self.cancellation().and_then(Cancellation::remaining)
    }

    /// Return `true` if this request has been cancelled or its deadline has
    /// elapsed.
    #[inline]
    fn is_cancelled(&self) -> bool {
        self.cancellation().is_some_and(Cancellation::is_cancelled)
    }

    /// Extract a value implementing [`FromRequestCtx`] synchronously from this
    /// context.
    ///
    /// Always runs [`FromRequestCtx::from_request_ctx`], even when `T` also has
    /// its own [`FromCtx`] / [`FromEntityCtx`] impl (which `#[extract]`,
    /// [`Ctx::extract`], and [`EntityCtx::extract`] use instead).
    #[inline]
    fn extract<T: FromRequestCtx>(&self) -> Result<T, Error>
    where
        Self: Sized,
    {
        T::from_request_ctx(self)
    }

    /// Optionally extract a value implementing [`FromRequestCtx`] synchronously
    /// from this context (delegating to
    /// [`FromRequestCtx::from_request_ctx_opt`]).
    #[inline]
    fn extract_opt<T: FromRequestCtx>(&self) -> Result<Option<T>, Error>
    where
        Self: Sized,
    {
        T::from_request_ctx_opt(self)
    }
}

macro_rules! impl_request_ctx_forwarding {
    ($ty:ty) => {
        impl RequestCtx for $ty {
            #[inline]
            fn data_opt<T: Send + Sync + 'static>(&self) -> Option<&T> {
                Self::data_opt(self)
            }

            #[inline]
            fn data_arc_opt<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
                Self::data_arc_opt(self)
            }

            #[inline]
            fn context_data(&self) -> ContextData {
                Self::context_data(self)
            }

            #[inline]
            fn local_context(&self) -> &LocalContext {
                Self::local_context(self)
            }

            #[inline]
            fn loader<L: BatchLoader + 'static>(&self) -> Result<DataLoader<L>, Error> {
                Self::loader(self)
            }

            #[inline]
            fn loader_named<L: BatchLoader + 'static>(
                &self,
                name: &str,
            ) -> Result<DataLoader<L>, Error> {
                Self::loader_named(self, name)
            }

            #[inline]
            fn schema(&self) -> &Schema {
                Self::schema(self)
            }

            #[inline]
            fn request_extensions(&self) -> Option<&OrderedMap<String, Value>> {
                Self::request_extensions(self)
            }

            #[inline]
            fn selection_set(&self) -> SelectionSetLookahead<'_> {
                Self::selection_set(self)
            }

            #[inline]
            fn cancellation(&self) -> Option<&Cancellation> {
                Self::cancellation(self)
            }

            #[inline]
            fn set_response_header(
                &self,
                name: impl Into<Cow<'static, str>>,
                value: impl Into<Cow<'static, str>>,
            ) {
                Self::set_response_header(self, name, value);
            }

            #[inline]
            fn append_response_header(
                &self,
                name: impl Into<Cow<'static, str>>,
                value: impl Into<Cow<'static, str>>,
            ) {
                Self::append_response_header(self, name, value);
            }

            #[inline]
            fn response_headers(&self) -> ResponseHeadersHandle {
                Self::response_headers(self)
            }

            #[inline]
            fn set_cache_hint(&self, hint: CacheHint) {
                Self::set_cache_hint(self, hint);
            }
        }
    };
}

impl_request_ctx_forwarding!(Ctx<'_>);
impl_request_ctx_forwarding!(EntityCtx<'_>);

/// Extract an owned value synchronously from any [`RequestCtx`] ([`Ctx`] or
/// [`EntityCtx`]).
///
/// Implement this once instead of duplicating [`FromCtx`] and [`FromEntityCtx`]
/// for extractors that only read shared request context (request/app data,
/// [`ContextData`], [`LocalContext`], dataloaders, schema, extensions, or
/// cancellation).
///
/// - In `artemis-schema-first` / `artemis-code-first` resolvers (`#[query]`,
///   `#[mutation]`, `#[resolver]`, `#[subscription]`, `#[entity]`, and
///   `#[entity(batch)]`), `#[extract] x: MyType` and
///   `#[extract] x: Option<MyType>` work directly with `FromRequestCtx` (no
///   bridge macro needed).
/// - For direct [`Ctx::extract`] / [`Ctx::extract_opt`] or
///   [`EntityCtx::extract`] / [`EntityCtx::extract_opt`] calls (or generic code
///   bounded by `FromCtx` / `FromEntityCtx`), also invoke
///   [`impl_from_request_ctx!`](crate::impl_from_request_ctx) to forward both
///   traits without breaking existing `Option<T>` blanket impls.
///
/// `Option<T>` implements `FromRequestCtx` for every `T: FromRequestCtx` by
/// delegating to [`FromRequestCtx::from_request_ctx_opt`]. Override
/// [`FromRequestCtx::from_request_ctx_opt`] when absence (`Ok(None)`) should
/// be distinguished from invalid data (`Err(_)`).
///
/// A hand-written [`FromCtx`] / [`FromEntityCtx`] impl on the same type takes
/// precedence for `#[extract]`, including for `Option<T>`. Such an impl does
/// not inherit a custom [`FromRequestCtx::from_request_ctx_opt`]: also override
/// [`FromCtx::from_ctx_opt`] / [`FromEntityCtx::from_entity_ctx_opt`], or their
/// defaults turn invalid data into `Ok(None)`.
/// [`impl_from_request_ctx!`](crate::impl_from_request_ctx) forwards both.
///
/// # Example
///
/// ```
/// use artemis_server::{Error, FromRequestCtx, RequestCtx, impl_from_request_ctx};
///
/// struct Locale(&'static str);
///
/// #[derive(Debug, PartialEq, Eq)]
/// struct Market(&'static str);
///
/// impl FromRequestCtx for Market {
///     fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
///         Ok(Self(ctx.data::<Locale>()?.0))
///     }
/// }
///
/// impl_from_request_ctx!(Market);
///
/// fn read_market(ctx: &impl RequestCtx) -> Result<Market, Error> {
///     Market::from_request_ctx(ctx)
/// }
/// # fn _check(c: &artemis_server::Ctx<'_>, e: &artemis_server::EntityCtx<'_>) -> Result<(), Error> {
/// #     let _ = read_market(c)?;
/// #     let _ = read_market(e)?;
/// #     Ok(())
/// # }
/// ```
#[diagnostic::on_unimplemented(
    note = "implement `FromRequestCtx` to share one extractor across both `Ctx` and `EntityCtx`, or implement `FromCtx` (resolvers) / `FromEntityCtx` (`#[entity]` functions) for context-specific extraction"
)]
pub trait FromRequestCtx: Sized {
    /// Extract `Self` synchronously from `ctx`.
    fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error>;

    /// Optional extraction used by `Option<Self>`, `#[extract] x: Option<Self>`,
    /// and [`RequestCtx::extract_opt`].
    ///
    /// The default implementation calls [`FromRequestCtx::from_request_ctx`]
    /// and turns any `Err` into `Ok(None)`. Override this when absence
    /// (`Ok(None)`) should not swallow validation or parsing errors (`Err(_)`).
    #[inline]
    fn from_request_ctx_opt(ctx: &impl RequestCtx) -> Result<Option<Self>, Error> {
        Ok(Self::from_request_ctx(ctx).ok())
    }
}

impl<T: FromRequestCtx> FromRequestCtx for Option<T> {
    #[inline]
    fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
        T::from_request_ctx_opt(ctx)
    }
}

/// Forward both [`FromCtx`](crate::FromCtx) and
/// [`FromEntityCtx`](crate::FromEntityCtx) (including `from_ctx_opt` and
/// `from_entity_ctx_opt`) to an existing
/// [`FromRequestCtx`](crate::FromRequestCtx) implementation.
///
/// Because [`FromCtx`](crate::FromCtx) and
/// [`FromEntityCtx`](crate::FromEntityCtx) already have blanket impls for
/// `Option<T>`, Rust's coherence rules forbid blanket-impl'ing them for all
/// `T: FromRequestCtx`. This macro bridges one or more concrete (or generic)
/// types in a single line while preserving custom
/// [`FromRequestCtx::from_request_ctx_opt`](crate::FromRequestCtx::from_request_ctx_opt)
/// error-propagation semantics.
///
/// Note that `#[extract]` parameters in `artemis-schema-first` and
/// `artemis-code-first` accept `FromRequestCtx` directly even without invoking
/// this macro. Use `impl_from_request_ctx!` when calling
/// [`Ctx::extract`](crate::Ctx::extract) /
/// [`EntityCtx::extract`](crate::EntityCtx::extract) or satisfying `FromCtx` /
/// `FromEntityCtx` trait bounds.
///
/// # Forms
///
/// - Single type: `impl_from_request_ctx!(MyType);`
/// - Multiple types: `impl_from_request_ctx!(TypeA, TypeB);`
/// - Generic type: `impl_from_request_ctx!(for [T: Clone + Send + Sync + 'static] Wrap<T>);`
/// - Generic type with `where` clause:
///   `impl_from_request_ctx!(for [T] Wrap<T> where T: Clone + Send + Sync + 'static);`
///
/// # Example
///
/// ```
/// use artemis_server::{Error, FromCtx, FromEntityCtx, FromRequestCtx, RequestCtx, impl_from_request_ctx};
///
/// struct Tenant(String);
///
/// impl FromRequestCtx for Tenant {
///     fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
///         Ok(Self(ctx.data::<String>()?.clone()))
///     }
/// }
///
/// impl_from_request_ctx!(Tenant);
///
/// fn _assert_bounds<T: FromCtx + FromEntityCtx>() {}
/// _assert_bounds::<Tenant>();
/// ```
#[macro_export]
macro_rules! impl_from_request_ctx {
    (
        for [ $($generics:tt)+ ] $ty:ty
        $(where $($where_clause:tt)+)?
    ) => {
        impl<$($generics)+> $crate::FromCtx for $ty
        $(where $($where_clause)+)?
        {
            #[inline]
            fn from_ctx(ctx: &$crate::Ctx<'_>) -> $crate::Result<Self> {
                <Self as $crate::FromRequestCtx>::from_request_ctx(ctx)
            }

            #[inline]
            fn from_ctx_opt(
                ctx: &$crate::Ctx<'_>,
            ) -> $crate::Result<::core::option::Option<Self>> {
                <Self as $crate::FromRequestCtx>::from_request_ctx_opt(ctx)
            }
        }

        impl<$($generics)+> $crate::FromEntityCtx for $ty
        $(where $($where_clause)+)?
        {
            #[inline]
            fn from_entity_ctx(ctx: &$crate::EntityCtx<'_>) -> $crate::Result<Self> {
                <Self as $crate::FromRequestCtx>::from_request_ctx(ctx)
            }

            #[inline]
            fn from_entity_ctx_opt(
                ctx: &$crate::EntityCtx<'_>,
            ) -> $crate::Result<::core::option::Option<Self>> {
                <Self as $crate::FromRequestCtx>::from_request_ctx_opt(ctx)
            }
        }
    };
    ($($ty:ty),+ $(,)?) => {
        $(
            impl $crate::FromCtx for $ty {
                #[inline]
                fn from_ctx(ctx: &$crate::Ctx<'_>) -> $crate::Result<Self> {
                    <Self as $crate::FromRequestCtx>::from_request_ctx(ctx)
                }

                #[inline]
                fn from_ctx_opt(
                    ctx: &$crate::Ctx<'_>,
                ) -> $crate::Result<::core::option::Option<Self>> {
                    <Self as $crate::FromRequestCtx>::from_request_ctx_opt(ctx)
                }
            }

            impl $crate::FromEntityCtx for $ty {
                #[inline]
                fn from_entity_ctx(ctx: &$crate::EntityCtx<'_>) -> $crate::Result<Self> {
                    <Self as $crate::FromRequestCtx>::from_request_ctx(ctx)
                }

                #[inline]
                fn from_entity_ctx_opt(
                    ctx: &$crate::EntityCtx<'_>,
                ) -> $crate::Result<::core::option::Option<Self>> {
                    <Self as $crate::FromRequestCtx>::from_request_ctx_opt(ctx)
                }
            }
        )+
    };
}

impl FromRequestCtx for ContextData {
    #[inline]
    fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
        Ok(ctx.context_data())
    }
}

impl FromRequestCtx for LocalContext {
    #[inline]
    fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
        Ok(ctx.local_context().clone())
    }
}

/// Extract an owned value synchronously from a resolver's [`Ctx`].
///
/// Implement this for field-specific extractors that need [`Ctx`]-only APIs
/// (arguments, parent, field definition, response path). For extractors that
/// only read data shared with [`EntityCtx`], implement [`FromRequestCtx`]
/// instead (and optionally invoke
/// [`impl_from_request_ctx!`](crate::impl_from_request_ctx) to also satisfy
/// `FromCtx` and `FromEntityCtx`).
///
/// Consume extractors via `#[extract]` parameters in
/// `artemis-schema-first` / `artemis-code-first` or directly via
/// [`Ctx::extract`] / [`Ctx::extract_opt`].
///
/// In `async fn` resolvers, `#[extract]` runs [`FromCtx::from_ctx`]
/// synchronously *before* the returned future starts, keeping the future
/// `'static` with zero lifetime issues and propagating extraction errors before
/// polling.
///
/// `Option<T>` implements `FromCtx` for every `T: FromCtx` by delegating to
/// [`FromCtx::from_ctx_opt`], so `#[extract] x: Option<MyType>` works out of
/// the box. Override [`FromCtx::from_ctx_opt`] when absence (`Ok(None)`)
/// should be distinguished from invalid data (`Err(_)`).
#[diagnostic::on_unimplemented(
    note = "implement `FromRequestCtx` (with `artemis_server::impl_from_request_ctx!({Self});` for `ctx.extract()`) to share one extractor across both `Ctx` and `EntityCtx`, or implement `FromCtx` directly"
)]
pub trait FromCtx: Sized {
    /// Extract `Self` synchronously from `ctx`.
    fn from_ctx(ctx: &Ctx<'_>) -> Result<Self, Error>;

    /// Optional extraction used by `Option<Self>` and [`Ctx::extract_opt`].
    ///
    /// The default implementation calls [`FromCtx::from_ctx`] and turns any
    /// `Err` into `Ok(None)`. Override this when absence (`Ok(None)`) should
    /// not swallow validation or parsing errors (`Err(_)`).
    #[inline]
    fn from_ctx_opt(ctx: &Ctx<'_>) -> Result<Option<Self>, Error> {
        Ok(Self::from_ctx(ctx).ok())
    }
}

impl<T: FromCtx> FromCtx for Option<T> {
    #[inline]
    fn from_ctx(ctx: &Ctx<'_>) -> Result<Self, Error> {
        T::from_ctx_opt(ctx)
    }
}

/// Extract an owned value synchronously from a federation entity resolver's
/// [`EntityCtx`].
///
/// The entity-resolver counterpart to [`FromCtx`], consumed via `#[extract]`
/// parameters in `#[entity]` / `#[entity(batch)]` functions or directly via
/// [`EntityCtx::extract`] / [`EntityCtx::extract_opt`]. For extractors that
/// only read data shared with [`Ctx`], implement [`FromRequestCtx`] instead
/// (and optionally invoke
/// [`impl_from_request_ctx!`](crate::impl_from_request_ctx) to also satisfy
/// `FromCtx` and `FromEntityCtx`).
///
/// `Option<T>` implements `FromEntityCtx` for every `T: FromEntityCtx` by
/// delegating to [`FromEntityCtx::from_entity_ctx_opt`].
#[diagnostic::on_unimplemented(
    note = "implement `FromRequestCtx` (with `artemis_server::impl_from_request_ctx!({Self});` for `ctx.extract()`) to share one extractor across both `Ctx` and `EntityCtx`, or implement `FromEntityCtx` directly"
)]
pub trait FromEntityCtx: Sized {
    /// Extract `Self` synchronously from `ctx`.
    fn from_entity_ctx(ctx: &EntityCtx<'_>) -> Result<Self, Error>;

    /// Optional extraction used by `Option<Self>` and
    /// [`EntityCtx::extract_opt`].
    ///
    /// The default implementation calls [`FromEntityCtx::from_entity_ctx`] and
    /// turns any `Err` into `Ok(None)`. Override this when absence (`Ok(None)`)
    /// should not swallow validation or parsing errors (`Err(_)`).
    #[inline]
    fn from_entity_ctx_opt(ctx: &EntityCtx<'_>) -> Result<Option<Self>, Error> {
        Ok(Self::from_entity_ctx(ctx).ok())
    }
}

impl<T: FromEntityCtx> FromEntityCtx for Option<T> {
    #[inline]
    fn from_entity_ctx(ctx: &EntityCtx<'_>) -> Result<Self, Error> {
        T::from_entity_ctx_opt(ctx)
    }
}

crate::impl_from_request_ctx!(ContextData, LocalContext);
