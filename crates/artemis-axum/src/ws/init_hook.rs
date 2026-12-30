//! Asynchronous `on_connection_init` hook driver (`spec/WsInitHook.tla`) and
//! panic-isolated drop helper shared across the WebSocket connection driver.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use super::{AsyncInitFn, BoxFuture, ConnectionData, ConnectionInit, ConnectionRejection};

/// The outcome of the connection init hook.
pub(super) enum HookOutcome {
    Accepted(ConnectionData),
    Rejected(ConnectionRejection),
    Panicked,
}

pub(super) fn outcome_of(result: Result<ConnectionData, ConnectionRejection>) -> HookOutcome {
    match result {
        Ok(data) => HookOutcome::Accepted(data),
        Err(rejected) => HookOutcome::Rejected(rejected),
    }
}

/// Drop `value`, containing a panic out of its destructor.
pub(super) fn drop_isolated<T>(value: T) {
    let _ = std::panic::catch_unwind(AssertUnwindSafe(move || drop(value)));
}

/// Inner state of [`InitHookFuture`] (`spec/WsInitHook.tla`).
enum InitHookState {
    /// Closure not invoked yet.
    NotStarted {
        hook: Arc<AsyncInitFn>,
        init: ConnectionInit,
    },
    /// Closure returned its future; currently polling it.
    Polling(BoxFuture<Result<ConnectionData, ConnectionRejection>>),
    /// Terminal state: hook completed, panicked, or was dropped.
    Done,
}

/// Explicit state machine driving an asynchronous `on_connection_init` hook
/// (`spec/WsInitHook.tla`).
///
/// Invokes the hook closure lazily on the first poll (matching
/// `WsDriverPoll.tla`'s `HookStarts`), catches panics in both the closure and
/// the returned future's `poll`, isolates every user drop via [`drop_isolated`]
/// (including after a poll panic, preventing a double-panic abort and ensuring
/// a panicking `Drop` never unwinds out of `Connection::poll_signals`), and
/// advances via [`std::mem::replace`] into [`InitHookState::Done`] so polling
/// after completion or panic is structurally impossible.
pub(super) struct InitHookFuture(InitHookState);

impl InitHookFuture {
    pub(super) fn new(hook: Arc<AsyncInitFn>, init: ConnectionInit) -> Self {
        Self(InitHookState::NotStarted { hook, init })
    }

    #[inline]
    fn poll_inner(
        &mut self,
        mut fut: BoxFuture<Result<ConnectionData, ConnectionRejection>>,
        cx: &mut Context<'_>,
    ) -> Poll<HookOutcome> {
        // `fut` is kept outside the closure so an unwinding poll stops at
        // `catch_unwind` before `fut` is dropped; `drop_isolated(fut)` then
        // runs in normal execution, preventing a double-panic abort if `Drop`
        // also panics.
        match std::panic::catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(cx))) {
            Ok(Poll::Pending) => {
                self.0 = InitHookState::Polling(fut);
                Poll::Pending
            }
            Ok(Poll::Ready(result)) => {
                drop_isolated(fut);
                Poll::Ready(outcome_of(result))
            }
            Err(_) => {
                drop_isolated(fut);
                Poll::Ready(HookOutcome::Panicked)
            }
        }
    }
}

impl Future for InitHookFuture {
    type Output = HookOutcome;

    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match std::mem::replace(&mut this.0, InitHookState::Done) {
            InitHookState::NotStarted { hook, init } => {
                // Borrow `hook` inside the closure so if invoking it panics,
                // `hook` is dropped via `drop_isolated` after unwinding stops.
                let created = std::panic::catch_unwind(AssertUnwindSafe(|| hook(init)));
                drop_isolated(hook);
                match created {
                    Ok(fut) => this.poll_inner(fut, cx),
                    Err(_) => Poll::Ready(HookOutcome::Panicked),
                }
            }
            InitHookState::Polling(fut) => this.poll_inner(fut, cx),
            InitHookState::Done => unreachable!("InitHookFuture polled after completion"),
        }
    }
}

impl Drop for InitHookFuture {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn drop(&mut self) {
        match std::mem::replace(&mut self.0, InitHookState::Done) {
            InitHookState::NotStarted { hook, init } => {
                // Separately: two panicking destructors in one unwind abort.
                drop_isolated(hook);
                drop_isolated(init);
            }
            InitHookState::Polling(fut) => drop_isolated(fut),
            InitHookState::Done => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::Waker;

    use http::request::Parts;

    use super::*;

    /// Records its drop, then panics.
    #[derive(Clone)]
    struct DropBomb {
        _inner: Arc<DropBombInner>,
    }
    struct DropBombInner(Arc<AtomicBool>);
    impl Drop for DropBombInner {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
            panic!("drop bomb");
        }
    }
    impl DropBomb {
        fn new() -> (Self, Arc<AtomicBool>) {
            let dropped = Arc::new(AtomicBool::new(false));
            (
                Self {
                    _inner: Arc::new(DropBombInner(Arc::clone(&dropped))),
                },
                dropped,
            )
        }
    }

    fn dummy_init() -> ConnectionInit {
        let (parts, ()) = http::Request::get("/graphql/ws")
            .body(())
            .expect("valid request")
            .into_parts();
        ConnectionInit {
            parts: Arc::new(parts),
            payload: None,
        }
    }

    fn parts_with(bomb: DropBomb) -> Arc<Parts> {
        let (parts, ()) = http::Request::get("/graphql/ws")
            .extension(bomb)
            .body(())
            .expect("valid request")
            .into_parts();
        Arc::new(parts)
    }

    #[test]
    fn closure_panic_isolated_and_rejects_repoll() {
        let (guard, dropped) = DropBomb::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_cb = Arc::clone(&calls);
        let hook: Arc<AsyncInitFn> = Arc::new(move |_init| {
            let _keep = &guard;
            calls_cb.fetch_add(1, Ordering::SeqCst);
            panic!("boom before returning future");
        });

        let mut fut = InitHookFuture::new(hook, dummy_init());
        let mut cx = Context::from_waker(Waker::noop());

        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(HookOutcome::Panicked)
        ));
        assert!(matches!(fut.0, InitHookState::Done));
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(
            std::panic::catch_unwind(AssertUnwindSafe(|| {
                let _ = Pin::new(&mut fut).poll(&mut cx);
            }))
            .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn poll_outcomes_and_panicking_drop_isolated_and_reject_repoll() {
        #[derive(Clone, Copy)]
        enum Mode {
            PollPanic,
            PendingThenAccept,
            PendingThenReject,
        }

        struct TestHookFuture {
            polls: Arc<AtomicUsize>,
            dropped: Arc<AtomicBool>,
            mode: Mode,
        }
        impl Future for TestHookFuture {
            type Output = Result<ConnectionData, ConnectionRejection>;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                let n = self.polls.fetch_add(1, Ordering::SeqCst);
                match self.mode {
                    Mode::PollPanic => panic!("boom inside init hook poll"),
                    Mode::PendingThenAccept | Mode::PendingThenReject if n == 0 => Poll::Pending,
                    Mode::PendingThenAccept => Poll::Ready(Ok(ConnectionData::new())),
                    Mode::PendingThenReject => Poll::Ready(Err(ConnectionRejection::new("denied"))),
                }
            }
        }
        impl Drop for TestHookFuture {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
                panic!("boom inside init hook drop");
            }
        }

        let mut cx = Context::from_waker(Waker::noop());
        for mode in [
            Mode::PollPanic,
            Mode::PendingThenAccept,
            Mode::PendingThenReject,
        ] {
            let polls = Arc::new(AtomicUsize::new(0));
            let dropped = Arc::new(AtomicBool::new(false));
            let p = Arc::clone(&polls);
            let d = Arc::clone(&dropped);
            let hook: Arc<AsyncInitFn> = Arc::new(move |_init| {
                Box::pin(TestHookFuture {
                    polls: Arc::clone(&p),
                    dropped: Arc::clone(&d),
                    mode,
                })
            });

            let mut fut = InitHookFuture::new(hook, dummy_init());
            match mode {
                Mode::PollPanic => {
                    assert!(matches!(
                        Pin::new(&mut fut).poll(&mut cx),
                        Poll::Ready(HookOutcome::Panicked)
                    ));
                    assert_eq!(polls.load(Ordering::SeqCst), 1);
                }
                Mode::PendingThenAccept | Mode::PendingThenReject => {
                    assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
                    assert!(matches!(fut.0, InitHookState::Polling(_)));
                    assert!(!dropped.load(Ordering::SeqCst));
                    let out = Pin::new(&mut fut).poll(&mut cx);
                    if matches!(mode, Mode::PendingThenAccept) {
                        assert!(matches!(out, Poll::Ready(HookOutcome::Accepted(_))));
                    } else {
                        assert!(matches!(out, Poll::Ready(HookOutcome::Rejected(_))));
                    }
                    assert_eq!(polls.load(Ordering::SeqCst), 2);
                }
            }
            assert!(matches!(fut.0, InitHookState::Done));
            assert!(dropped.load(Ordering::SeqCst));
            assert!(
                std::panic::catch_unwind(AssertUnwindSafe(|| {
                    let _ = Pin::new(&mut fut).poll(&mut cx);
                }))
                .is_err()
            );
        }
    }

    #[test]
    fn drop_before_first_poll_and_mid_await_isolate_panicking_drops() {
        struct PendingPanicDrop(Arc<AtomicBool>);
        impl Future for PendingPanicDrop {
            type Output = Result<ConnectionData, ConnectionRejection>;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                Poll::Pending
            }
        }
        impl Drop for PendingPanicDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
                panic!("boom on cancel");
            }
        }

        let (closure_bomb, closure_dropped) = DropBomb::new();
        let (init_bomb, init_dropped) = DropBomb::new();
        let hook: Arc<AsyncInitFn> = Arc::new(move |_init| {
            let _keep = &closure_bomb;
            unreachable!("never polled");
        });
        let init = ConnectionInit {
            parts: parts_with(init_bomb),
            payload: None,
        };
        drop(InitHookFuture::new(hook, init));
        assert!(closure_dropped.load(Ordering::SeqCst));
        assert!(init_dropped.load(Ordering::SeqCst));

        // Cancel mid-await while polling.
        let dropped = Arc::new(AtomicBool::new(false));
        let d = Arc::clone(&dropped);
        let hook: Arc<AsyncInitFn> =
            Arc::new(move |_init| Box::pin(PendingPanicDrop(Arc::clone(&d))));
        let mut fut = InitHookFuture::new(hook, dummy_init());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
        assert!(matches!(fut.0, InitHookState::Polling(_)));
        drop(fut);
        assert!(dropped.load(Ordering::SeqCst));
    }
}
