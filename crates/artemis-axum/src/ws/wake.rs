//! Connection and per-operation wakeup state (`spec/ConnWake.tla`).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Wake, Waker};

/// Explicit lifecycle of the connection task's waker slot inside [`ConnWake`].
///
/// Transitions run under `ConnWake::task` via [`task_slot_transition`], which
/// returns a [`TaskSlotEffect`] that the caller executes only after releasing
/// the mutex so user `Waker` code (`clone`, `wake`, `drop`) never runs under
/// the lock (`spec/ConnWake.tla`).
pub(super) enum TaskSlot {
    /// Before the first `Connection::poll_conn`: no task waker is stored.
    Unregistered,
    /// Active task waker to wake on socket readability or ready operations.
    /// Shared so a wake takes its own handle without running the user's
    /// `Waker::clone` under the lock.
    Registered(Arc<Waker>),
    /// Terminal state entered when the connection closes or is dropped.
    Closed,
}

/// Inputs to [`task_slot_transition`].
pub(super) enum TaskSlotEvent {
    /// Register or replace the connection task's waker.
    Set(Arc<Waker>),
    /// Wake the connection task if registered.
    Wake,
    /// Release any stored waker and reject future registrations or wakes.
    Close,
}

/// Side effect returned by [`task_slot_transition`] to execute strictly after
/// releasing `ConnWake::task`.
#[must_use = "execute the effect (wake or drop waker) after releasing the task lock"]
pub(super) enum TaskSlotEffect {
    None,
    DropWaker(Arc<Waker>),
    Wake(Arc<Waker>),
}

impl TaskSlotEffect {
    fn execute(self) {
        match self {
            Self::None => {}
            Self::DropWaker(waker) => drop(waker),
            Self::Wake(waker) => waker.wake_by_ref(),
        }
    }
}

/// Pure transition function for [`ConnWake`]'s task waker slot
/// (`spec/ConnWake.tla`). Never clones, wakes, or drops a `Waker` while the
/// caller holds the mutex; any displaced, released, or shared waker handle is
/// returned in [`TaskSlotEffect`] to run after unlocking.
#[deny(clippy::wildcard_enum_match_arm)]
pub(super) fn task_slot_transition(slot: &mut TaskSlot, event: TaskSlotEvent) -> TaskSlotEffect {
    match slot {
        TaskSlot::Unregistered => match event {
            TaskSlotEvent::Set(waker) => {
                *slot = TaskSlot::Registered(waker);
                TaskSlotEffect::None
            }
            TaskSlotEvent::Wake => TaskSlotEffect::None,
            TaskSlotEvent::Close => {
                *slot = TaskSlot::Closed;
                TaskSlotEffect::None
            }
        },
        TaskSlot::Registered(current) => match event {
            TaskSlotEvent::Set(new_waker) => {
                let displaced = std::mem::replace(current, new_waker);
                TaskSlotEffect::DropWaker(displaced)
            }
            TaskSlotEvent::Wake => TaskSlotEffect::Wake(Arc::clone(current)),
            TaskSlotEvent::Close => {
                // `released` keeps the waker alive past this assignment, so its
                // `Drop` runs with the effect, not under the lock.
                let released = Arc::clone(current);
                *slot = TaskSlot::Closed;
                TaskSlotEffect::DropWaker(released)
            }
        },
        TaskSlot::Closed => match event {
            TaskSlotEvent::Set(waker) => TaskSlotEffect::DropWaker(waker),
            TaskSlotEvent::Wake | TaskSlotEvent::Close => TaskSlotEffect::None,
        },
    }
}

/// Shared wakeup state between the connection task, the socket's read waker,
/// and per-operation wakers (when more than one operation is active).
pub(super) struct ConnWake {
    /// Whether the socket's read side has been woken since its last
    /// `Poll::Pending`, so outbound-frame polls do not re-enter
    /// `socket.poll_next` (tungstenite zeroes its read buffer before calling
    /// `read()` on every `poll_next`).
    pub(super) readable: AtomicBool,
    /// Fast-path mirror of `!ready_ops.is_empty()`; written only while holding
    /// `ready_ops` so the two stay in sync whenever the lock is released.
    has_ready: AtomicBool,
    ready_ops: Mutex<Vec<usize>>,
    task: Mutex<TaskSlot>,
}

impl ConnWake {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            readable: AtomicBool::new(true),
            has_ready: AtomicBool::new(false),
            ready_ops: Mutex::new(Vec::new()),
            task: Mutex::new(TaskSlot::Unregistered),
        })
    }

    #[inline]
    pub(super) fn take_readable(&self) -> bool {
        self.readable.load(Ordering::Relaxed) && self.readable.swap(false, Ordering::AcqRel)
    }

    fn apply_task_event(&self, event: TaskSlotEvent) {
        let effect = {
            let mut guard = self
                .task
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            task_slot_transition(&mut guard, event)
        };
        effect.execute();
    }

    pub(super) fn set_task(&self, waker: Waker) {
        self.apply_task_event(TaskSlotEvent::Set(Arc::new(waker)));
    }

    pub(super) fn wake_task(&self) {
        self.apply_task_event(TaskSlotEvent::Wake);
    }

    pub(super) fn close_task(&self) {
        self.apply_task_event(TaskSlotEvent::Close);
    }

    pub(super) fn push_ready(&self, slot: usize) {
        let should_wake = {
            let mut guard = self
                .ready_ops
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let was_empty = guard.is_empty();
            guard.push(slot);
            if was_empty {
                self.has_ready.store(true, Ordering::Release);
            }
            was_empty
        };
        if should_wake {
            self.wake_task();
        }
    }

    #[inline]
    pub(super) fn drain_ready(&self, dst: &mut VecDeque<usize>) {
        if self.has_ready.load(Ordering::Acquire) {
            let mut guard = self
                .ready_ops
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            dst.extend(guard.drain(..));
            self.has_ready.store(false, Ordering::Release);
        }
    }

    pub(super) fn clear_ready(&self) {
        let mut guard = self
            .ready_ops
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.clear();
        self.has_ready.store(false, Ordering::Release);
    }
}

/// Waker passed to `socket.poll_next`: marks the socket readable and wakes the
/// connection task.
impl Wake for ConnWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.readable.store(true, Ordering::Release);
        self.wake_task();
    }
}

/// Per-operation waker used when a connection has more than one active
/// operation: marks its slot ready once and wakes the connection task.
pub(super) struct OpWaker {
    slot: usize,
    pub(super) queued: AtomicBool,
    conn: Arc<ConnWake>,
}

impl OpWaker {
    pub(super) fn new(slot: usize, conn: Arc<ConnWake>) -> Arc<Self> {
        Arc::new(Self {
            slot,
            queued: AtomicBool::new(false),
            conn,
        })
    }

    /// Push `self.slot` into `local` unless it is already queued.
    pub(super) fn enqueue_local(&self, local: &mut VecDeque<usize>) {
        if !self.queued.swap(true, Ordering::SeqCst) {
            local.push_back(self.slot);
        }
    }
}

impl Wake for OpWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::SeqCst) {
            self.conn.push_ready(self.slot);
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use super::*;

    pub(in crate::ws) struct CountingWake(pub(in crate::ws) AtomicUsize);

    impl Wake for CountingWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Run `f` on its own thread so a deadlock fails the test instead of
    /// hanging it. A panic in `f` is re-raised with its own message.
    pub(in crate::ws) fn run_bounded(name: &str, f: impl FnOnce() + Send + 'static) {
        use std::sync::mpsc::RecvTimeoutError;

        let (tx, rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            f();
            let _ = tx.send(());
        });
        match rx.recv_timeout(Duration::from_secs(10)) {
            Ok(()) => {}
            Err(RecvTimeoutError::Disconnected) => {
                if let Err(panic) = thread.join() {
                    std::panic::resume_unwind(panic);
                }
            }
            Err(RecvTimeoutError::Timeout) => panic!("{name} deadlocked (timed out after 10s)"),
        }
    }

    struct CallbackWaker {
        triggered: AtomicBool,
        on_wake: Option<Box<dyn Fn() + Send + Sync>>,
        on_drop: Option<Box<dyn FnOnce() + Send + Sync>>,
    }

    impl CallbackWaker {
        fn on_wake(f: impl Fn() + Send + Sync + 'static) -> Waker {
            Waker::from(Arc::new(Self {
                triggered: AtomicBool::new(false),
                on_wake: Some(Box::new(f)),
                on_drop: None,
            }))
        }

        fn on_drop(f: impl FnOnce() + Send + Sync + 'static) -> Waker {
            Waker::from(Arc::new(Self {
                triggered: AtomicBool::new(false),
                on_wake: None,
                on_drop: Some(Box::new(f)),
            }))
        }
    }

    impl Wake for CallbackWaker {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            if let Some(cb) = &self.on_wake
                && !self.triggered.swap(true, Ordering::SeqCst)
            {
                cb();
            }
        }
    }

    impl Drop for CallbackWaker {
        fn drop(&mut self) {
            if let Some(cb) = self.on_drop.take() {
                cb();
            }
        }
    }

    #[derive(Clone, Copy)]
    enum ReentrantAction {
        ReadWake,
        OpWake,
        SetTask,
    }

    #[test]
    fn reentrant_wake_and_drop_never_deadlock() {
        for action in [
            ReentrantAction::ReadWake,
            ReentrantAction::OpWake,
            ReentrantAction::SetTask,
        ] {
            // Re-entry from `wake_by_ref` inside `wake_task`.
            run_bounded("reentrant wake_task", move || {
                let wake = ConnWake::new();
                let replacement = Arc::new(CountingWake(AtomicUsize::new(0)));
                let replacement_waker = Waker::from(Arc::clone(&replacement));
                let op_waker = OpWaker::new(0, Arc::clone(&wake));
                let wake_cb = Arc::clone(&wake);
                let waker = CallbackWaker::on_wake(move || match action {
                    ReentrantAction::ReadWake => wake_cb.wake_by_ref(),
                    ReentrantAction::OpWake => op_waker.wake_by_ref(),
                    ReentrantAction::SetTask => wake_cb.set_task(replacement_waker.clone()),
                });
                wake.set_task(waker);
                wake.wake_by_ref();
                match action {
                    ReentrantAction::ReadWake => {}
                    ReentrantAction::OpWake => {
                        let mut drained = VecDeque::new();
                        wake.drain_ready(&mut drained);
                        assert_eq!(drained, VecDeque::from([0]));
                    }
                    ReentrantAction::SetTask => {
                        wake.wake_task();
                        assert_eq!(replacement.0.load(Ordering::SeqCst), 1);
                    }
                }
            });

            // Re-entry from `Drop` of a displaced waker inside `set_task`.
            run_bounded("reentrant displaced waker drop", move || {
                let wake = ConnWake::new();
                let final_counter = Arc::new(CountingWake(AtomicUsize::new(0)));
                let final_waker = Waker::from(Arc::clone(&final_counter));
                let op_waker = OpWaker::new(1, Arc::clone(&wake));
                let wake_cb = Arc::clone(&wake);
                let first = CallbackWaker::on_drop(move || match action {
                    ReentrantAction::ReadWake => wake_cb.wake_by_ref(),
                    ReentrantAction::OpWake => op_waker.wake_by_ref(),
                    ReentrantAction::SetTask => wake_cb.set_task(final_waker),
                });
                wake.set_task(first);
                let next_counter = Arc::new(CountingWake(AtomicUsize::new(0)));
                wake.set_task(Waker::from(Arc::clone(&next_counter)));
                match action {
                    ReentrantAction::ReadWake => {
                        assert_eq!(next_counter.0.load(Ordering::SeqCst), 1);
                    }
                    ReentrantAction::OpWake => {
                        assert_eq!(next_counter.0.load(Ordering::SeqCst), 1);
                        let mut drained = VecDeque::new();
                        wake.drain_ready(&mut drained);
                        assert_eq!(drained, VecDeque::from([1]));
                    }
                    ReentrantAction::SetTask => {
                        wake.wake_task();
                        assert_eq!(final_counter.0.load(Ordering::SeqCst), 1);
                    }
                }
            });
        }
    }

    #[test]
    fn close_task_releases_waker_outside_lock_and_ignores_late_wakes() {
        run_bounded("close_task drops waker outside lock", || {
            let wake = ConnWake::new();
            let wake_cb = Arc::clone(&wake);
            let dropped = Arc::new(AtomicBool::new(false));
            let dropped_cb = Arc::clone(&dropped);
            wake.set_task(CallbackWaker::on_drop(move || {
                dropped_cb.store(true, Ordering::SeqCst);
                wake_cb.wake_by_ref();
                wake_cb.close_task();
            }));
            wake.close_task();
            assert!(dropped.load(Ordering::SeqCst));

            let late_dropped = Arc::new(AtomicBool::new(false));
            let late_dropped_cb = Arc::clone(&late_dropped);
            let wake_cb2 = Arc::clone(&wake);
            wake.set_task(CallbackWaker::on_drop(move || {
                late_dropped_cb.store(true, Ordering::SeqCst);
                wake_cb2.wake_by_ref();
            }));
            assert!(late_dropped.load(Ordering::SeqCst));

            wake.wake_task();
            assert!(matches!(
                *wake
                    .task
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
                TaskSlot::Closed
            ));
        });
    }

    /// Exhaustive table-driven test pinning all 9 `(TaskSlot, TaskSlotEvent)`
    /// pairs of `task_slot_transition` to `spec/ConnWake.tla`.
    #[test]
    fn task_slot_transition_table_matches_model() {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum SlotTag {
            Unregistered,
            Registered(u8),
            Closed,
        }
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum EventTag {
            Set(u8),
            Wake,
            Close,
        }
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum EffectTag {
            None,
            DropWaker(u8),
            Wake(u8),
        }

        use EffectTag as Fx;
        use EventTag as Ev;
        use SlotTag as Sl;

        let mk = || Arc::new(Waker::from(Arc::new(CountingWake(AtomicUsize::new(0)))));
        let (w1, w2) = (mk(), mk());
        let waker_for = |id: u8| Arc::clone(if id == 1 { &w1 } else { &w2 });
        // Compared by handle: a transition runs under `ConnWake::task`, so it must
        // move or share the `Arc`, never run the user's `Waker::clone`.
        let id_of = |w: &Arc<Waker>| {
            if Arc::ptr_eq(w, &w1) {
                1
            } else {
                assert!(Arc::ptr_eq(w, &w2), "transition cloned the `Waker`");
                2
            }
        };

        let cases = [
            (Sl::Unregistered, Ev::Set(1), Sl::Registered(1), Fx::None),
            (Sl::Unregistered, Ev::Wake, Sl::Unregistered, Fx::None),
            (Sl::Unregistered, Ev::Close, Sl::Closed, Fx::None),
            (
                Sl::Registered(1),
                Ev::Set(2),
                Sl::Registered(2),
                Fx::DropWaker(1),
            ),
            (Sl::Registered(1), Ev::Wake, Sl::Registered(1), Fx::Wake(1)),
            (Sl::Registered(1), Ev::Close, Sl::Closed, Fx::DropWaker(1)),
            (Sl::Closed, Ev::Set(2), Sl::Closed, Fx::DropWaker(2)),
            (Sl::Closed, Ev::Wake, Sl::Closed, Fx::None),
            (Sl::Closed, Ev::Close, Sl::Closed, Fx::None),
        ];

        for (init, ev, expected_next, expected_fx) in cases {
            let mut slot = match init {
                Sl::Unregistered => TaskSlot::Unregistered,
                Sl::Registered(id) => TaskSlot::Registered(waker_for(id)),
                Sl::Closed => TaskSlot::Closed,
            };
            let event = match ev {
                Ev::Set(id) => TaskSlotEvent::Set(waker_for(id)),
                Ev::Wake => TaskSlotEvent::Wake,
                Ev::Close => TaskSlotEvent::Close,
            };
            let effect = task_slot_transition(&mut slot, event);
            let actual_next = match &slot {
                TaskSlot::Unregistered => Sl::Unregistered,
                TaskSlot::Registered(w) => Sl::Registered(id_of(w)),
                TaskSlot::Closed => Sl::Closed,
            };
            let actual_fx = match effect {
                TaskSlotEffect::None => Fx::None,
                TaskSlotEffect::DropWaker(w) => Fx::DropWaker(id_of(&w)),
                TaskSlotEffect::Wake(w) => Fx::Wake(id_of(&w)),
            };
            assert_eq!(actual_next, expected_next, "({init:?}, {ev:?})");
            assert_eq!(actual_fx, expected_fx, "({init:?}, {ev:?})");
        }
    }

    #[test]
    fn ready_queue_coalesces_pushes_and_tracks_has_ready() {
        let counter = Arc::new(CountingWake(AtomicUsize::new(0)));
        let wake = ConnWake::new();
        wake.set_task(Waker::from(Arc::clone(&counter)));
        assert!(!wake.has_ready.load(Ordering::Acquire));

        // Multiple pushes before drain coalesce into a single task wakeup.
        wake.push_ready(0);
        wake.push_ready(1);
        wake.push_ready(2);
        assert!(wake.has_ready.load(Ordering::Acquire));
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);

        let mut local = VecDeque::new();
        wake.drain_ready(&mut local);
        assert_eq!(local, VecDeque::from([0, 1, 2]));
        assert!(!wake.has_ready.load(Ordering::Acquire));

        // Pushing after drain triggers a new wakeup; clear resets `has_ready`.
        wake.push_ready(3);
        assert_eq!(counter.0.load(Ordering::SeqCst), 2);
        wake.clear_ready();
        assert!(!wake.has_ready.load(Ordering::Acquire));
        assert!(
            wake.ready_ops
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty()
        );
    }
}
