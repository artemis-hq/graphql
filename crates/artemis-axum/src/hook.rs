//! Unified hook output traits for [`crate::GraphQL::context`],
//! [`crate::GraphQL::and_context`], and `GraphQLWs::on_connection_init`
//! (feature `ws`).
//!
//! Each registration method keeps a direct `Fn(...)` bound so rustc always
//! infers unannotated closure parameters (`|parts, request| ...`,
//! `|init| ...`), while a sealed marker-generic output trait selects the
//! synchronous (unboxed, zero-allocation) or asynchronous path.

use std::future::Future;
use std::sync::Arc;

use artemis_server::Request;
use axum::response::Response;
use http::request::Parts;

use crate::service::{AsyncBorrowedContextFn, AsyncContextFn, BorrowedContextHook, ContextHook};

/// Internal marker types and opaque hook tokens used by the unified hook
/// registration traits.
#[doc(hidden)]
#[allow(missing_docs)]
pub mod marker {
    use crate::service::{BorrowedContextHook, ContextHook};
    #[cfg(feature = "ws")]
    use crate::ws::InitHook;

    /// Sealed marker supertrait preventing external implementations of the
    /// hook output traits.
    pub trait Sealed {}

    /// Crate-private capability token for internal trait methods.
    pub struct Token(pub(crate) ());

    /// Synchronous hook (`Fn(...) -> Result<..., ...>`).
    pub struct Sync;
    /// Asynchronous hook (`Fn(...) -> impl Future<Output = Result<..., ...>>`).
    pub struct Async;

    impl Sealed for Sync {}
    impl Sealed for Async {}

    /// Opaque owned-`Parts` HTTP context hook payload.
    pub struct BuiltContextHook {
        pub(crate) hook: ContextHook,
    }

    /// Opaque borrowed-`&Parts` HTTP context hook payload.
    pub struct BuiltBorrowedContextHook {
        pub(crate) hook: BorrowedContextHook,
    }

    /// Opaque WebSocket connection init hook payload.
    #[cfg(feature = "ws")]
    pub struct BuiltInitHook {
        pub(crate) hook: InitHook,
    }
}

/// Return type accepted by [`crate::GraphQL::context`] and
/// [`crate::GraphQL::and_context`].
///
/// Implemented for:
/// - `Result<Request, Response>` (synchronous, zero future boxing);
/// - any `Future<Output = Result<Request, Response>> + Send + 'static`
///   (asynchronous).
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid context hook return type",
    label = "expected `Result<Request, Response>` or a `Send + 'static` future resolving to `Result<Request, Response>`"
)]
pub trait ContextOutput<M: marker::Sealed>: Sized {
    #[doc(hidden)]
    fn into_hook<F>(f: F, token: marker::Token) -> marker::BuiltContextHook
    where
        F: Fn(Parts, Request) -> Self + Send + Sync + 'static;

    #[doc(hidden)]
    fn into_borrowed_hook<F>(f: F, token: marker::Token) -> marker::BuiltBorrowedContextHook
    where
        F: Fn(&Parts, Request) -> Self + Send + Sync + 'static;
}

impl ContextOutput<marker::Sync> for Result<Request, Response> {
    fn into_hook<F>(f: F, _: marker::Token) -> marker::BuiltContextHook
    where
        F: Fn(Parts, Request) -> Self + Send + Sync + 'static,
    {
        marker::BuiltContextHook {
            hook: ContextHook::Sync(Arc::new(f)),
        }
    }

    fn into_borrowed_hook<F>(f: F, _: marker::Token) -> marker::BuiltBorrowedContextHook
    where
        F: Fn(&Parts, Request) -> Self + Send + Sync + 'static,
    {
        marker::BuiltBorrowedContextHook {
            hook: BorrowedContextHook::Sync(Arc::new(f)),
        }
    }
}

impl<Fut> ContextOutput<marker::Async> for Fut
where
    Fut: Future<Output = Result<Request, Response>> + Send + 'static,
{
    fn into_hook<F>(f: F, _: marker::Token) -> marker::BuiltContextHook
    where
        F: Fn(Parts, Request) -> Self + Send + Sync + 'static,
    {
        let hook: Arc<AsyncContextFn> = Arc::new(move |parts, request| Box::pin(f(parts, request)));
        marker::BuiltContextHook {
            hook: ContextHook::Async(hook),
        }
    }

    fn into_borrowed_hook<F>(f: F, _: marker::Token) -> marker::BuiltBorrowedContextHook
    where
        F: Fn(&Parts, Request) -> Self + Send + Sync + 'static,
    {
        let hook: Arc<AsyncBorrowedContextFn> =
            Arc::new(move |parts, request| Box::pin(f(parts, request)));
        marker::BuiltBorrowedContextHook {
            hook: BorrowedContextHook::Async(hook),
        }
    }
}
