//! Single-threaded task polling and parking/stall-detecting `block_on`.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering, fence};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::Duration;

use crate::execute::Execution;

// ---------------------------------------------------------------------------
// Parking & stall-detecting `block_on`
// ---------------------------------------------------------------------------

/// How often a parked `block_on` frame checks whether its waker is still held.
/// A waker dropped while parked does not unpark the thread; this detects that
/// stall without busy-spinning.
const RECHECK: Duration = Duration::from_millis(50);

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
    /// Observe whether this frame's waker was woken since the last poll and
    /// whether any clone outside `block_on` (which holds this `Arc` and one
    /// `Waker`) still exists.
    fn check(self: &Arc<Self>) -> BlockEvent {
        let held = Arc::strong_count(self) > 2;
        fence(Ordering::Acquire);
        BlockEvent::Checked {
            woken: self.woken.load(Ordering::SeqCst),
            held,
        }
    }
}

/// Lifecycle state of one [`block_on`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockState {
    Polling,
    Parked,
    Done,
    Stalled,
}

/// Events observed by one [`block_on`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockEvent {
    Ready,
    Checked { woken: bool, held: bool },
}

#[deny(clippy::wildcard_enum_match_arm)]
const fn block_transition(state: BlockState, event: BlockEvent) -> BlockState {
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
        BlockState::Done => match event {
            BlockEvent::Ready | BlockEvent::Checked { .. } => BlockState::Done,
        },
        BlockState::Stalled => match event {
            BlockEvent::Ready | BlockEvent::Checked { .. } => BlockState::Stalled,
        },
    }
}

/// Run a future to completion on the current thread, parking while pending and
/// panicking immediately if the future stalls without anyone holding its waker.
pub(crate) fn block_on<T>(future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    let signal = Arc::new(Signal {
        thread: thread::current(),
        woken: AtomicBool::new(false),
    });
    let waker = Waker::from(Arc::clone(&signal));
    let mut cx = Context::from_waker(&waker);
    let mut state = BlockState::Polling;

    loop {
        match state {
            BlockState::Polling => {
                signal.woken.store(false, Ordering::SeqCst);
                if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                    debug_assert_eq!(block_transition(state, BlockEvent::Ready), BlockState::Done);
                    return output;
                }
                state = block_transition(state, signal.check());
            }
            BlockState::Parked => {
                thread::park_timeout(RECHECK);
                state = block_transition(state, signal.check());
            }
            BlockState::Stalled => panic!(
                "block_on: future is pending, was not woken, and no waker clone remains; \
                 it can never complete"
            ),
            BlockState::Done => unreachable!("block_on returns when the future is ready"),
        }
    }
}

// ---------------------------------------------------------------------------
// Single-threaded kit task executor
// ---------------------------------------------------------------------------

struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

enum TaskState {
    Active {
        future: Pin<Box<dyn Future<Output = ()>>>,
        woken: Arc<Flag>,
    },
    Completed,
}

pub(crate) struct Task {
    exec: Arc<Execution>,
    state: TaskState,
}

impl Task {
    pub(crate) fn new(exec: Arc<Execution>, future: Pin<Box<dyn Future<Output = ()>>>) -> Self {
        Self {
            exec,
            state: TaskState::Active {
                future,
                woken: Arc::new(Flag(AtomicBool::new(true))),
            },
        }
    }

    pub(crate) fn exec(&self) -> &Arc<Execution> {
        &self.exec
    }
}

pub(crate) type Tasks = BTreeMap<String, Task>;

/// Poll every woken task until none is: each unfinished execution is then
/// parked on a channel only the kit can complete.
pub(crate) fn run_until_stalled(tasks: &mut Tasks) {
    loop {
        let mut progressed = false;
        for task in tasks.values_mut() {
            let ready = match &mut task.state {
                TaskState::Active { future, woken } => {
                    if !woken.0.swap(false, Ordering::SeqCst) {
                        continue;
                    }
                    progressed = true;
                    let waker = Waker::from(Arc::clone(woken));
                    future
                        .as_mut()
                        .poll(&mut Context::from_waker(&waker))
                        .is_ready()
                }
                TaskState::Completed => continue,
            };
            if ready {
                task.state = TaskState::Completed;
            }
        }
        if !progressed {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_on_resolves_ready_self_waking_and_cross_thread_futures() {
        assert_eq!(block_on(std::future::ready(42)), 42);

        // Self-waking future (yields once, then completes).
        let mut yielded = false;
        let res = block_on(std::future::poll_fn(|cx| {
            if yielded {
                Poll::Ready("done")
            } else {
                yielded = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }));
        assert_eq!(res, "done");

        // Cross-thread wake through a oneshot channel.
        let (tx, rx) = futures_channel::oneshot::channel();
        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(5));
            let _ = tx.send(99);
        });
        assert_eq!(block_on(rx), Ok(99));
        handle.join().unwrap();
    }

    #[test]
    #[should_panic(expected = "can never complete")]
    fn block_on_detects_stalled_future() {
        block_on(std::future::pending::<()>());
    }

    #[test]
    #[should_panic(expected = "can never complete")]
    fn block_on_detects_dropped_waker_while_parked() {
        // Register waker on another thread, then drop it without waking.
        let (w_tx, w_rx) = std::sync::mpsc::channel::<Waker>();
        let dropper = thread::spawn(move || {
            if let Ok(waker) = w_rx.recv() {
                thread::sleep(Duration::from_millis(10));
                drop(waker);
            }
        });
        let mut sent = false;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            block_on(std::future::poll_fn::<(), _>(|cx| {
                if !sent {
                    sent = true;
                    let _ = w_tx.send(cx.waker().clone());
                }
                Poll::Pending
            }));
        }));
        dropper.join().unwrap();
        if let Err(payload) = result {
            std::panic::resume_unwind(payload);
        }
    }

    #[test]
    fn block_transition_covers_terminal_and_hostile_events() {
        assert_eq!(
            block_transition(BlockState::Parked, BlockEvent::Ready),
            BlockState::Parked
        );
        assert_eq!(
            block_transition(
                BlockState::Done,
                BlockEvent::Checked {
                    woken: true,
                    held: true
                }
            ),
            BlockState::Done
        );
        assert_eq!(
            block_transition(
                BlockState::Stalled,
                BlockEvent::Checked {
                    woken: true,
                    held: false
                }
            ),
            BlockState::Stalled
        );
    }
}
