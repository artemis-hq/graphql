//! A dependency-free executor for synchronous tests.

use std::cell::RefCell;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering, fence};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::Duration;

/// The waker of one [`block_on`] call: records that it was woken, then
/// unparks the thread.
struct Signal {
    thread: Thread,
    woken: AtomicBool,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::SeqCst);
        self.thread.unpark();
    }
}

impl Signal {
    /// What a pending future's frame knows: whether its waker was woken
    /// since the last poll, and whether anyone besides `block_on` (which
    /// holds this `Arc` and the `Waker`) still holds a clone of it.
    ///
    /// The count is read first: a waker that fired and was dropped stored
    /// `woken` before its (release) decrement, which the acquire fence
    /// makes visible here (spec/BlockOn.tla, `Fire` is one step).
    fn check(self: &Arc<Self>) -> BlockEvent {
        let held = Arc::strong_count(self) > 2;
        fence(Ordering::Acquire);
        BlockEvent::Checked {
            woken: self.woken.load(Ordering::SeqCst),
            held,
        }
    }
}

/// One [`block_on`] call (spec/BlockOn.tla).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlockState {
    /// Poll the future (again).
    Polling,
    /// Wait for the waker (with a periodic check, see [`RECHECK`]).
    Parked,
    /// The future completed.
    Done,
    /// The future is pending, was not woken, and nobody holds its waker:
    /// it can never complete.
    Stalled,
}

/// What a [`block_on`] frame observes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlockEvent {
    /// The poll returned `Ready`.
    Ready,
    /// After a pending poll, or on waking from `park`: the frame's own
    /// `woken` flag and whether its waker is held elsewhere.
    Checked { woken: bool, held: bool },
}

/// The only place a frame's state changes. A woken frame is polled again
/// (its own flag, not the thread's unpark token, which a nested
/// `block_on` on the same thread may consume: B-1); an unwoken frame
/// parks only while someone holds its waker (else it would park for ever:
/// B-2).
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn transition(state: BlockState, event: BlockEvent) -> BlockState {
    match state {
        BlockState::Polling => match event {
            BlockEvent::Ready => BlockState::Done,
            BlockEvent::Checked { woken: true, .. } => BlockState::Polling,
            BlockEvent::Checked {
                woken: false,
                held: true,
            } => BlockState::Parked,
            BlockEvent::Checked {
                woken: false,
                held: false,
            } => BlockState::Stalled,
        },
        BlockState::Parked => match event {
            BlockEvent::Checked { woken: true, .. } => BlockState::Polling,
            // Only a poll completes the future; stay parked while a waker is held.
            BlockEvent::Ready
            | BlockEvent::Checked {
                woken: false,
                held: true,
            } => BlockState::Parked,
            BlockEvent::Checked {
                woken: false,
                held: false,
            } => BlockState::Stalled,
        },
        // Finished frames stay finished.
        BlockState::Done => match event {
            BlockEvent::Ready | BlockEvent::Checked { .. } => BlockState::Done,
        },
        BlockState::Stalled => match event {
            BlockEvent::Ready | BlockEvent::Checked { .. } => BlockState::Stalled,
        },
    }
}

/// How often a parked frame checks whether its waker is still held. A
/// waker dropped while the thread is parked does not unpark it; this is
/// how such a stall is noticed. It never polls the future and never ends
/// the wait for a future whose waker is held: it is not a timeout.
const RECHECK: Duration = Duration::from_millis(50);

/// Maximum number of `(Arc<Signal>, Waker)` pairs retained per thread for
/// reuse across `block_on` calls (including nested calls).
const MAX_POOLED_SIGNALS: usize = 64;

thread_local! {
    static SIGNAL_POOL: RefCell<Vec<(Arc<Signal>, Waker)>> = const { RefCell::new(Vec::new()) };
}

/// Owns one `block_on` frame's `(Arc<Signal>, Waker)` and returns it to the
/// thread-local pool on exit if (and only if) no external clone of the waker
/// remains alive (`strong_count == 2`).
struct PooledSignal {
    pair: Option<(Arc<Signal>, Waker)>,
}

impl PooledSignal {
    fn acquire() -> Self {
        let pair = SIGNAL_POOL
            .try_with(|pool| pool.borrow_mut().pop())
            .ok()
            .flatten()
            .unwrap_or_else(|| {
                let signal = Arc::new(Signal {
                    thread: thread::current(),
                    woken: AtomicBool::new(false),
                });
                let waker = Waker::from(Arc::clone(&signal));
                (signal, waker)
            });
        Self { pair: Some(pair) }
    }

    fn parts(&self) -> (&Arc<Signal>, &Waker) {
        let (signal, waker) = self.pair.as_ref().expect("held until drop");
        (signal, waker)
    }
}

impl Drop for PooledSignal {
    fn drop(&mut self) {
        if let Some((signal, waker)) = self.pair.take() {
            // Only recycle when no other thread or future holds a clone of
            // this waker, so no stale wake can ever reach a later frame.
            if Arc::strong_count(&signal) == 2 {
                let _ = SIGNAL_POOL.try_with(|pool| {
                    let mut pool = pool.borrow_mut();
                    if pool.len() < MAX_POOLED_SIGNALS {
                        pool.push((signal, waker));
                    }
                });
            }
        }
    }
}

/// Run `future` to completion on the current thread, parking the thread
/// while it is pending.
///
/// `artemis-core`, `artemis-dataloader` and `artemis-server` need no async
/// runtime, so a plain `#[test]` can execute requests with this: resolvers,
/// dataloader batches, subscription and incremental streams all make
/// progress by being polled. There are no timers and no I/O reactor: a
/// future that waits on `tokio::time` or a tokio socket never completes
/// here (use `#[tokio::test]` and `.await` for those, such as the
/// `artemis-axum` transports).
///
/// Calls may nest (a future polled by `block_on` may itself call
/// `block_on`): each call waits for its own waker.
///
/// Do not call it from inside an async runtime's worker thread (it blocks
/// that thread); `.await` the future there instead.
///
/// ```
/// use artemis_server::{Request, Server};
///
/// let server = Server::builder()
///     .sdl("type Query { answer: Int! }")
///     .query("answer", |_| Ok(42))
///     .build()
///     .unwrap();
/// let response = artemis_test::block_on(server.execute(Request::new("{ answer }")));
/// assert_eq!(response.to_json_string(), r#"{"data":{"answer":42}}"#);
/// ```
///
/// # Panics
///
/// If the future is pending, was not woken, and nothing holds its waker
/// any more (it registered it nowhere, or whatever held it dropped it
/// without waking it): such a future can never complete, so instead of
/// waiting for ever the call fails ("the future can never complete").
#[track_caller]
pub fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let guard = PooledSignal::acquire();
    let (signal, waker) = guard.parts();
    let mut cx = Context::from_waker(waker);
    let mut state = BlockState::Polling;
    loop {
        match state {
            BlockState::Polling => {
                signal.woken.store(false, Ordering::SeqCst);
                if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                    debug_assert_eq!(transition(state, BlockEvent::Ready), BlockState::Done);
                    return output;
                }
                state = transition(state, signal.check());
            }
            BlockState::Parked => {
                // Returns on an unpark (ours, a nested frame's, spurious)
                // or after `RECHECK`; either way the frame checks again.
                thread::park_timeout(RECHECK);
                state = transition(state, signal.check());
            }
            BlockState::Stalled => panic!(
                "block_on: the future is pending, was not woken, and nothing holds its waker \
                 any more: the future can never complete (a source that never produces, or a \
                 waker dropped without waking it)"
            ),
            BlockState::Done => unreachable!("block_on returns when the future is ready"),
        }
    }
}

/// Poll `future` once with a waker that does nothing: `Some` if it is
/// already complete. For asserting that something is ready *now* (or not
/// yet) without waiting.
///
/// ```
/// assert_eq!(artemis_test::poll_once(std::future::ready(1)), Some(1));
/// assert_eq!(artemis_test::poll_once(std::future::pending::<()>()), None);
/// ```
pub fn poll_once<F: Future>(future: F) -> Option<F::Output> {
    let future = pin!(future);
    match future.poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    }
}

#[cfg(test)]
mod tests {
    use artemis_server::Server;

    use crate::{Tester, block_on, test_panic};

    #[test]
    fn sync_track_caller_smoke() {
        let before = line!();
        let (msg, file, line) = test_panic::capture(|| {
            block_on(std::future::pending::<()>());
        });
        let after = line!();
        assert!(msg.contains("can never complete"), "{msg}");
        assert_eq!(file, file!());
        assert!(
            (before..=after).contains(&line),
            "line {line} not in {before}..={after}"
        );

        let server = Server::builder()
            .sdl("type Query { stall: String }")
            .query("stall", |_| async {
                std::future::pending::<()>().await;
                Ok::<_, artemis_server::Error>(Some("never"))
            })
            .build()
            .unwrap();
        let tester = Tester::new(server);
        let before = line!();
        let (msg, file, line) = test_panic::capture(|| {
            let _ = tester.execute_blocking("{ stall }");
        });
        let after = line!();
        assert!(msg.contains("can never complete"), "{msg}");
        assert_eq!(file, file!());
        assert!(
            (before..=after).contains(&line),
            "line {line} not in {before}..={after}"
        );

        let before = line!();
        let (msg, file, line) = test_panic::capture(|| {
            let _ = tester.query("{ stall }").execute_blocking();
        });
        let after = line!();
        assert!(msg.contains("can never complete"), "{msg}");
        assert_eq!(file, file!());
        assert!(
            (before..=after).contains(&line),
            "line {line} not in {before}..={after}"
        );
    }
}
