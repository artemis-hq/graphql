//! Context and outbound response hook registries for [`super::GraphQL`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use artemis_server::Request;
use axum::response::Response;
use http::request::Parts;

use crate::response::ResponseSerializeMetrics;

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub(crate) type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

pub(crate) type SyncContextFn = dyn Fn(Parts, Request) -> Result<Request, Response> + Send + Sync;
pub(crate) type AsyncContextFn =
    dyn Fn(Parts, Request) -> BoxFuture<Result<Request, Response>> + Send + Sync;
pub(crate) type SyncBorrowedContextFn =
    dyn Fn(&Parts, Request) -> Result<Request, Response> + Send + Sync;
pub(crate) type AsyncBorrowedContextFn =
    dyn Fn(&Parts, Request) -> BoxFuture<Result<Request, Response>> + Send + Sync;
pub(crate) type ResponseHook = dyn Fn(&artemis_server::Response, &mut Response) + Send + Sync;
pub(crate) type ResponseSerializeHook =
    dyn Fn(&artemis_server::Response, &ResponseSerializeMetrics, &mut Response) + Send + Sync;

#[derive(Clone)]
pub(crate) enum ContextHook {
    Sync(Arc<SyncContextFn>),
    Async(Arc<AsyncContextFn>),
}

#[derive(Clone)]
pub(crate) enum BorrowedContextHook {
    Sync(Arc<SyncBorrowedContextFn>),
    Async(Arc<AsyncBorrowedContextFn>),
}

/// Configured context hook chain for a [`super::GraphQL`] endpoint.
#[derive(Clone)]
pub(crate) enum ContextHooks {
    /// No context hooks registered: `Parts` is not captured into async state.
    None,
    /// Single owned-`Parts` hook registered via [`super::GraphQL::context`].
    Owned(ContextHook),
    /// One or more borrowed-`&Parts` hooks registered via [`super::GraphQL::and_context`].
    Borrowed(Arc<[BorrowedContextHook]>),
    /// One or more borrowed-`&Parts` hooks (run first, in registration order)
    /// followed by a trailing owned-`Parts` hook from an earlier [`super::GraphQL::context`].
    BorrowedThenOwned {
        borrowed: Arc<[BorrowedContextHook]>,
        owned: ContextHook,
    },
}

pub(crate) enum ContextHookRegistration {
    ReplaceOwned(ContextHook),
    AppendBorrowed(BorrowedContextHook),
}

impl ContextHooks {
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        matches!(self, Self::None)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn register(self, event: ContextHookRegistration) -> Self {
        match self {
            Self::None => match event {
                ContextHookRegistration::ReplaceOwned(owned) => Self::Owned(owned),
                ContextHookRegistration::AppendBorrowed(hook) => Self::Borrowed(Arc::from([hook])),
            },
            Self::Owned(existing_owned) => match event {
                ContextHookRegistration::ReplaceOwned(owned) => Self::Owned(owned),
                ContextHookRegistration::AppendBorrowed(hook) => Self::BorrowedThenOwned {
                    borrowed: Arc::from([hook]),
                    owned: existing_owned,
                },
            },
            Self::Borrowed(existing) => match event {
                ContextHookRegistration::ReplaceOwned(owned) => Self::Owned(owned),
                ContextHookRegistration::AppendBorrowed(hook) => {
                    Self::Borrowed(append_arc_slice(&existing, hook))
                }
            },
            Self::BorrowedThenOwned {
                borrowed,
                owned: existing_owned,
            } => match event {
                ContextHookRegistration::ReplaceOwned(owned) => Self::Owned(owned),
                ContextHookRegistration::AppendBorrowed(hook) => Self::BorrowedThenOwned {
                    borrowed: append_arc_slice(&borrowed, hook),
                    owned: existing_owned,
                },
            },
        }
    }
}

/// Configured list of outbound hooks (zero-overhead when empty, single `Arc`
/// without slice allocation for one hook, `Arc<[Arc<T>]>` for many).
pub(crate) enum HookList<T: ?Sized> {
    None,
    One(Arc<T>),
    Many(Arc<[Arc<T>]>),
}

impl<T: ?Sized> Clone for HookList<T> {
    fn clone(&self) -> Self {
        match self {
            Self::None => Self::None,
            Self::One(hook) => Self::One(Arc::clone(hook)),
            Self::Many(hooks) => Self::Many(Arc::clone(hooks)),
        }
    }
}

pub(crate) enum HookListRegistration<T: ?Sized> {
    Replace(Arc<T>),
    Append(Arc<T>),
}

impl<T: ?Sized> HookList<T> {
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        matches!(self, Self::None)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn register(self, event: HookListRegistration<T>) -> Self {
        match self {
            Self::None => match event {
                HookListRegistration::Replace(hook) | HookListRegistration::Append(hook) => {
                    Self::One(hook)
                }
            },
            Self::One(first) => match event {
                HookListRegistration::Replace(hook) => Self::One(hook),
                HookListRegistration::Append(second) => Self::Many(Arc::from([first, second])),
            },
            Self::Many(existing) => match event {
                HookListRegistration::Replace(hook) => Self::One(hook),
                HookListRegistration::Append(hook) => Self::Many(append_arc_slice(&existing, hook)),
            },
        }
    }

    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn for_each(&self, mut f: impl FnMut(&T)) {
        match self {
            Self::None => {}
            Self::One(hook) => f(hook),
            Self::Many(hooks) => {
                for hook in hooks.iter() {
                    f(hook);
                }
            }
        }
    }
}

pub(crate) type ResponseHooks = HookList<ResponseHook>;
pub(crate) type ResponseSerializeHooks = HookList<ResponseSerializeHook>;

fn append_arc_slice<T: Clone>(existing: &[T], item: T) -> Arc<[T]> {
    let mut next = Vec::with_capacity(existing.len() + 1);
    next.extend_from_slice(existing);
    next.push(item);
    Arc::from(next)
}
