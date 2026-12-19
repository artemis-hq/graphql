//! The graceful-shutdown signal of the streaming transports.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};

use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;

/// A graceful-shutdown signal for streams and connections that outlive a
/// request: when [triggered](Shutdown::trigger), every WebSocket connection
/// of the `ws::GraphQLWs` services it was given to (feature `ws`) cancels
/// its operations and closes with `1001 Going Away` (new connections close
/// at once), every `multipart/mixed` incremental response of the
/// [`crate::GraphQL`] services it was given to ends with its close
/// delimiter (one opened afterwards closes at once), and every event stream
/// (feature `sse`) ends with a `complete` event (a stream opened afterwards
/// ends at once). Cloning shares the signal.
///
/// `axum::serve`'s graceful shutdown waits for in-flight HTTP responses,
/// which a subscription's event stream never finishes by itself, and does
/// not track upgraded WebSocket connections at all; trigger this from the
/// same signal:
///
/// ```no_run
/// use artemis_axum::{GraphQL, Shutdown};
/// # async fn ctrl_c() {}
/// # async fn run(server: artemis_server::Server, listener: tokio::net::TcpListener) {
/// let shutdown = Shutdown::new();
/// let app = axum::Router::new()
///     .route_service("/graphql", GraphQL::new(server).shutdown(shutdown.clone()));
/// axum::serve(listener, app)
///     .with_graceful_shutdown(async move {
///         ctrl_c().await; // e.g. `tokio::signal::ctrl_c()`
///         shutdown.trigger();
///     })
///     .await
///     .unwrap();
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct Shutdown {
    inner: Arc<ShutdownInner>,
}

#[derive(Debug)]
struct ShutdownInner {
    triggered: AtomicBool,
    notify: Arc<Notify>,
}

impl Default for Shutdown {
    fn default() -> Self {
        Self::new()
    }
}

impl Shutdown {
    /// A signal not yet triggered.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(ShutdownInner {
                triggered: AtomicBool::new(false),
                notify: Arc::new(Notify::new()),
            }),
        }
    }

    /// Close every connection and end every event stream (see above).
    pub fn trigger(&self) {
        self.inner.triggered.store(true, Ordering::SeqCst);
        self.inner.notify.notify_waiters();
    }

    /// Whether [`trigger`](Self::trigger) was called.
    pub fn is_triggered(&self) -> bool {
        self.inner.triggered.load(Ordering::Acquire)
    }

    /// A future that resolves once triggered (at once if it already was).
    ///
    /// After the first poll registers with `Notify`, subsequent polls on the
    /// same task check only a read-mostly `AtomicBool` (no locks or shared
    /// atomic writes on the per-frame hot path).
    pub(crate) fn wait(&self) -> ShutdownWait {
        ShutdownWait {
            inner: Arc::clone(&self.inner),
            state: WaitState::Unregistered,
        }
    }
}

enum WaitState {
    Unregistered,
    Registered {
        notified: Pin<Box<OwnedNotified>>,
        last_waker: Waker,
    },
    Done,
}

/// Concrete `Unpin` future returned by [`Shutdown::wait`].
pub(crate) struct ShutdownWait {
    inner: Arc<ShutdownInner>,
    state: WaitState,
}

impl Future for ShutdownWait {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        if matches!(this.state, WaitState::Done) {
            return Poll::Ready(());
        }
        // Fast path: single atomic load on a read-mostly cache line.
        if this.inner.triggered.load(Ordering::Acquire) {
            this.state = WaitState::Done;
            return Poll::Ready(());
        }
        // Already registered on this task's waker: nothing to re-register.
        if let WaitState::Registered { last_waker, .. } = &this.state
            && last_waker.will_wake(cx.waker())
        {
            return Poll::Pending;
        }
        let mut notified = match std::mem::replace(&mut this.state, WaitState::Unregistered) {
            WaitState::Registered { notified, .. } => notified,
            WaitState::Unregistered => Box::pin(Arc::clone(&this.inner.notify).notified_owned()),
            WaitState::Done => unreachable!("checked above"),
        };
        // Poll until `notified` registers `cx.waker()` (`Poll::Pending`),
        // re-arming on any spurious readiness before `triggered` is set.
        while notified.as_mut().poll(cx).is_ready() {
            if this.inner.triggered.load(Ordering::SeqCst) {
                this.state = WaitState::Done;
                return Poll::Ready(());
            }
            notified = Box::pin(Arc::clone(&this.inner.notify).notified_owned());
        }
        // Double-check after registering so a concurrent `trigger()` cannot
        // be missed between the fast-path load and `notified.poll(cx)`.
        if this.inner.triggered.load(Ordering::SeqCst) {
            this.state = WaitState::Done;
            return Poll::Ready(());
        }
        this.state = WaitState::Registered {
            notified,
            last_waker: cx.waker().clone(),
        };
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::task::Wake;

    use super::*;

    struct CountWaker(AtomicUsize);

    impl Wake for CountWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn count_waker() -> (Arc<CountWaker>, Waker) {
        let counter = Arc::new(CountWaker(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));
        (counter, waker)
    }

    #[test]
    fn trigger_before_first_poll_completes_immediately() {
        let shutdown = Shutdown::new();
        shutdown.trigger();
        let mut wait = shutdown.wait();
        let (counter, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);

        assert_eq!(Pin::new(&mut wait).poll(&mut cx), Poll::Ready(()));
        assert!(matches!(wait.state, WaitState::Done));
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn trigger_after_register_wakes_and_transitions_to_done() {
        let shutdown = Shutdown::new();
        let mut wait = shutdown.wait();
        let (counter, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);

        assert_eq!(Pin::new(&mut wait).poll(&mut cx), Poll::Pending);
        assert!(matches!(wait.state, WaitState::Registered { .. }));

        // Polling again with the same waker stays pending on the fast path.
        assert_eq!(Pin::new(&mut wait).poll(&mut cx), Poll::Pending);
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);

        shutdown.trigger();
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);

        assert_eq!(Pin::new(&mut wait).poll(&mut cx), Poll::Ready(()));
        assert!(matches!(wait.state, WaitState::Done));

        // Re-polling after completion remains fused in `Done`.
        assert_eq!(Pin::new(&mut wait).poll(&mut cx), Poll::Ready(()));
        assert!(matches!(wait.state, WaitState::Done));
    }

    #[test]
    fn waker_change_reregisters_and_wakes_new_waker() {
        let shutdown = Shutdown::new();
        let mut wait = shutdown.wait();
        let (c1, w1) = count_waker();
        let (c2, w2) = count_waker();

        assert_eq!(
            Pin::new(&mut wait).poll(&mut Context::from_waker(&w1)),
            Poll::Pending
        );
        assert_eq!(
            Pin::new(&mut wait).poll(&mut Context::from_waker(&w2)),
            Poll::Pending
        );

        shutdown.trigger();
        assert_eq!(c1.0.load(Ordering::SeqCst), 0);
        assert_eq!(c2.0.load(Ordering::SeqCst), 1);

        assert_eq!(
            Pin::new(&mut wait).poll(&mut Context::from_waker(&w2)),
            Poll::Ready(())
        );
        assert!(matches!(wait.state, WaitState::Done));
    }

    #[test]
    fn spurious_notify_before_trigger_rearms_cleanly() {
        let shutdown = Shutdown::new();
        // Store a spurious permit in `Notify` without setting `triggered`.
        shutdown.inner.notify.notify_one();

        let mut wait = shutdown.wait();
        let (counter, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);

        assert_eq!(Pin::new(&mut wait).poll(&mut cx), Poll::Pending);
        assert!(matches!(wait.state, WaitState::Registered { .. }));

        // Triggering afterwards must still wake the re-armed waiter.
        shutdown.trigger();
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
        assert_eq!(Pin::new(&mut wait).poll(&mut cx), Poll::Ready(()));
        assert!(matches!(wait.state, WaitState::Done));
    }

    #[test]
    fn trigger_during_poll_waker_transition_returns_ready() {
        struct TriggerOnDropWaker {
            shutdown: Shutdown,
            wakes: AtomicUsize,
        }

        impl Wake for TriggerOnDropWaker {
            fn wake(self: Arc<Self>) {
                self.wakes.fetch_add(1, Ordering::SeqCst);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.wakes.fetch_add(1, Ordering::SeqCst);
            }
        }

        impl Drop for TriggerOnDropWaker {
            fn drop(&mut self) {
                self.shutdown.trigger();
            }
        }

        let shutdown = Shutdown::new();
        let mut wait = shutdown.wait();
        {
            // Dropping the sole `Waker` inside `ShutdownWait::poll` on a waker
            // change triggers `shutdown` AFTER the fast-path atomic load and
            // BEFORE `notified.poll(cx)`, exercising the in-poll race path.
            let w1 = Waker::from(Arc::new(TriggerOnDropWaker {
                shutdown: shutdown.clone(),
                wakes: AtomicUsize::new(0),
            }));
            assert_eq!(
                Pin::new(&mut wait).poll(&mut Context::from_waker(&w1)),
                Poll::Pending
            );
        }
        assert!(!shutdown.is_triggered());

        let (_, w2) = count_waker();
        assert_eq!(
            Pin::new(&mut wait).poll(&mut Context::from_waker(&w2)),
            Poll::Ready(())
        );
        assert!(shutdown.is_triggered());
        assert!(matches!(wait.state, WaitState::Done));
    }

    #[test]
    fn drop_while_registered_unregisters_cleanly() {
        let shutdown = Shutdown::new();
        let mut wait = shutdown.wait();
        let (counter, waker) = count_waker();
        let mut cx = Context::from_waker(&waker);

        assert_eq!(Pin::new(&mut wait).poll(&mut cx), Poll::Pending);
        assert!(matches!(wait.state, WaitState::Registered { .. }));

        drop(wait);
        shutdown.trigger();
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    }
}
