//! The connection driver: one task per connection runs the socket (reads,
//! writes, timers), the connection's state machine ([`lifecycle::transition`]),
//! and every active operation's [`ResponseStream`] ([`lifecycle::op_transition`]).
//!
//! Operations are polled directly in this task only after the socket reports
//! ready (`Sink::poll_ready`), so zero frames are buffered ahead per operation
//! when a client stops reading, and removing an operation on a client's
//! `complete` drops its stream at once with no in-flight frame race. Control
//! replies (`pong`, `connection_ack`, refusals, keep-alive `ping`) are written
//! before operation frames, and when several operations are active they are
//! polled round-robin from a ready queue driven by per-slot wakers so idle
//! operations are not scanned and no operation can starve another.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::marker::PhantomData;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use artemis_core::{GraphQLError, OrderedMap, RequestData, Value};
use artemis_server::{
    Request, Response as GraphQLResponseBody, ResponseStream,
    persisted_query_not_supported_response,
};
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes};
use futures_core::Stream;
use futures_sink::Sink;
use http::request::Parts;
use tokio::time::{Instant, Interval, MissedTickBehavior, Sleep};

use super::lifecycle::{Action, CloseKind, Event, OpEvent, OpStage, Phase};
use super::message::{self, ClientMessage, Invalid, OperationFrames};
use super::{
    AsyncInitFn, BoxFuture, Config, ConnectionData, ConnectionInit, ConnectionRejection, InitHook,
};
use crate::frame_buf::FrameBuf;
use crate::params::Params;

/// Control replies (`pong`, `connection_ack`, refusals) queued before the
/// connection stops reading until the socket takes them.
const CONTROL_LIMIT: usize = 16;

/// Socket reads and writes handled in one poll before flushing and yielding
/// to the runtime.
const BUDGET: usize = 64;

/// How long a close frame may take to be written before the connection
/// gives up on the peer.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Active operations above which an `id -> slot` hash map is allocated; up to
/// this count a linear scan over the slot vec avoids hashing and allocation.
const ID_INDEX_THRESHOLD: usize = 8;

/// The outcome of the connection init hook.
enum HookOutcome {
    Accepted(ConnectionData),
    Rejected(ConnectionRejection),
    Panicked,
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
/// a panicking `Drop` never unwinds out of [`Connection::poll_signals`]), and
/// advances via [`std::mem::replace`] into [`InitHookState::Done`] so polling
/// after completion or panic is structurally impossible.
struct InitHookFuture(InitHookState);

impl InitHookFuture {
    fn new(hook: Arc<AsyncInitFn>, init: ConnectionInit) -> Self {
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

type SubscribeFuture =
    Pin<Box<dyn Future<Output = Result<ResponseStream, GraphQLResponseBody>> + Send>>;

/// Explicit lifecycle of the connection task's waker slot inside [`ConnWake`].
///
/// Transitions run under `ConnWake::task` via [`task_slot_transition`], which
/// returns a [`TaskSlotEffect`] that the caller executes only after releasing
/// the mutex so user `Waker` code (`clone`, `wake`, `drop`) never runs under
/// the lock (`spec/ConnWake.tla`).
enum TaskSlot {
    /// Before the first [`Connection::poll_conn`]: no task waker is stored.
    Unregistered,
    /// Active task waker to wake on socket readability or ready operations.
    /// Shared so a wake takes its own handle without running the user's
    /// `Waker::clone` under the lock.
    Registered(Arc<Waker>),
    /// Terminal state entered when the connection closes or is dropped.
    Closed,
}

/// Inputs to [`task_slot_transition`].
enum TaskSlotEvent {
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
enum TaskSlotEffect {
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
fn task_slot_transition(slot: &mut TaskSlot, event: TaskSlotEvent) -> TaskSlotEffect {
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
struct ConnWake {
    /// Whether the socket's read side has been woken since its last
    /// `Poll::Pending`, so outbound-frame polls do not re-enter
    /// `socket.poll_next` (tungstenite zeroes its read buffer before calling
    /// `read()` on every `poll_next`).
    readable: AtomicBool,
    /// Fast-path mirror of `!ready_ops.is_empty()`; written only while holding
    /// `ready_ops` so the two stay in sync whenever the lock is released.
    has_ready: AtomicBool,
    ready_ops: Mutex<Vec<usize>>,
    task: Mutex<TaskSlot>,
}

impl ConnWake {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            readable: AtomicBool::new(true),
            has_ready: AtomicBool::new(false),
            ready_ops: Mutex::new(Vec::new()),
            task: Mutex::new(TaskSlot::Unregistered),
        })
    }

    #[inline]
    fn take_readable(&self) -> bool {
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

    fn set_task(&self, waker: Waker) {
        self.apply_task_event(TaskSlotEvent::Set(Arc::new(waker)));
    }

    fn wake_task(&self) {
        self.apply_task_event(TaskSlotEvent::Wake);
    }

    fn close_task(&self) {
        self.apply_task_event(TaskSlotEvent::Close);
    }

    fn push_ready(&self, slot: usize) {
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
    fn drain_ready(&self, dst: &mut VecDeque<usize>) {
        if self.has_ready.load(Ordering::Acquire) {
            let mut guard = self
                .ready_ops
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            dst.extend(guard.drain(..));
            self.has_ready.store(false, Ordering::Release);
        }
    }

    fn clear_ready(&self) {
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
struct OpWaker {
    slot: usize,
    queued: AtomicBool,
    conn: Arc<ConnWake>,
}

impl OpWaker {
    fn new(slot: usize, conn: Arc<ConnWake>) -> Arc<Self> {
        Arc::new(Self {
            slot,
            queued: AtomicBool::new(false),
            conn,
        })
    }

    /// Push `self.slot` into `local` unless it is already queued.
    fn enqueue_local(&self, local: &mut VecDeque<usize>) {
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

/// Where an operation's execution sits (`spec/WsInitHook.tla`).
enum OpState {
    /// Operation hook failed or panicked synchronously; send this error frame
    /// once the socket is ready.
    ImmediateError(Box<[GraphQLError]>),
    /// Running `Server::subscribe(request)`; boxed so the large setup future
    /// is freed as soon as streaming begins.
    Subscribing(SubscribeFuture),
    /// Streaming responses directly inline.
    Streaming(ResponseStream),
    /// Terminal state: finished (`error`, `complete`, panic, or dropped).
    Done,
}

/// One active operation owned by the connection.
struct OpSlot {
    frames: OperationFrames,
    stage: OpStage,
    state: OpState,
}

/// Multi-operation slot pairing an [`OpSlot`] with its per-slot [`OpWaker`]
/// and cached [`Waker`] (avoiding per-poll `Arc::clone`/drop).
struct MultiOpSlot {
    op: OpSlot,
    op_waker: Arc<OpWaker>,
    waker: Waker,
}

impl MultiOpSlot {
    fn new(
        op: OpSlot,
        slot: usize,
        wake: &Arc<ConnWake>,
        local_ready: &mut VecDeque<usize>,
    ) -> Self {
        let op_waker = OpWaker::new(slot, Arc::clone(wake));
        let waker = Waker::from(Arc::clone(&op_waker));
        op_waker.enqueue_local(local_ready);
        Self {
            op,
            op_waker,
            waker,
        }
    }
}

/// What polling one operation produced.
enum OpOutput {
    Next(Utf8Bytes),
    Complete(Utf8Bytes),
    Error(Utf8Bytes),
    Pending,
}

impl OpSlot {
    #[inline]
    fn id(&self) -> &str {
        self.frames.id()
    }

    fn poll(&mut self, cx: &mut Context<'_>, frame_buf: &mut FrameBuf) -> OpOutput {
        poll_op_parts(&mut self.state, &self.frames, cx, frame_buf)
    }
}

fn poll_op_parts(
    state: &mut OpState,
    frames: &OperationFrames,
    cx: &mut Context<'_>,
    frame_buf: &mut FrameBuf,
) -> OpOutput {
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
        poll_op_inner(state, frames, cx, frame_buf)
    }));
    if let Ok(output) = result {
        output
    } else {
        // Drop the panicked future/stream after unwinding stopped, preventing
        // a double-panic abort if its `Drop` also panics, and move to `Done`.
        drop_isolated(std::mem::replace(state, OpState::Done));
        OpOutput::Error(frames.error(&[GraphQLError::new("Internal server error")]))
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn poll_op_inner(
    state: &mut OpState,
    frames: &OperationFrames,
    cx: &mut Context<'_>,
    frame_buf: &mut FrameBuf,
) -> OpOutput {
    loop {
        match state {
            OpState::ImmediateError(errors) => {
                let errors = std::mem::take(errors);
                *state = OpState::Done;
                return OpOutput::Error(frames.error(&errors));
            }
            OpState::Subscribing(fut) => match fut.as_mut().poll(cx) {
                Poll::Pending => return OpOutput::Pending,
                Poll::Ready(Err(response)) => {
                    drop_isolated(std::mem::replace(state, OpState::Done));
                    let errors = if response.errors.is_empty() {
                        vec![GraphQLError::new("The operation could not be executed")]
                    } else {
                        response.errors
                    };
                    return OpOutput::Error(frames.error(&errors));
                }
                // Loop to poll the new stream in the same call.
                Poll::Ready(Ok(stream)) => {
                    drop_isolated(std::mem::replace(state, OpState::Streaming(stream)));
                }
            },
            OpState::Streaming(stream) => {
                return match Pin::new(stream).poll_next(cx) {
                    Poll::Ready(Some(response)) => {
                        OpOutput::Next(frames.next_into(&response, frame_buf))
                    }
                    Poll::Ready(None) => {
                        drop_isolated(std::mem::replace(state, OpState::Done));
                        OpOutput::Complete(frames.complete_into(frame_buf))
                    }
                    Poll::Pending => OpOutput::Pending,
                };
            }
            OpState::Done => unreachable!("OpState polled after completion"),
        }
    }
}

/// An operation's stream (or its subscribe future) is application code, and
/// so is its `Drop`. With a task per operation (PR #36) a panic there was
/// contained by tokio's task cancellation; polled inline it would unwind
/// through the connection task (no close frame, every other operation
/// lost), and two such drops in one `clear` would abort the process. Every
/// path that drops an operation (client `complete`, its last frame, a
/// panic, closing, the connection future dropped) goes through here.
impl Drop for OpSlot {
    fn drop(&mut self) {
        drop_isolated(std::mem::replace(&mut self.state, OpState::Done));
    }
}

/// Drop `value`, containing a panic out of its destructor.
fn drop_isolated<T>(value: T) {
    let _ = std::panic::catch_unwind(AssertUnwindSafe(move || drop(value)));
}

/// Multi-operation storage, boxed lazily only when a connection runs 2+
/// operations at once.
struct MultiOps {
    slots: Vec<Option<MultiOpSlot>>,
    free: Vec<usize>,
    active: usize,
    id_index: Option<HashMap<Box<str>, usize>>,
    local_ready: VecDeque<usize>,
}

impl MultiOps {
    fn from_pair(first: OpSlot, second: OpSlot, wake: &Arc<ConnWake>) -> Box<Self> {
        let mut local_ready = VecDeque::with_capacity(4);
        let s0 = MultiOpSlot::new(first, 0, wake, &mut local_ready);
        let s1 = MultiOpSlot::new(second, 1, wake, &mut local_ready);
        Box::new(Self {
            slots: vec![Some(s0), Some(s1)],
            free: Vec::new(),
            active: 2,
            id_index: None,
            local_ready,
        })
    }

    fn contains_id(&self, id: &str) -> bool {
        if let Some(index) = &self.id_index {
            index.contains_key(id)
        } else {
            self.slots
                .iter()
                .any(|s| s.as_ref().is_some_and(|entry| entry.op.id() == id))
        }
    }

    fn insert(&mut self, op: OpSlot, wake: &Arc<ConnWake>) {
        let slot = if let Some(free) = self.free.pop() {
            free
        } else {
            let idx = self.slots.len();
            self.slots.push(None);
            idx
        };
        if let Some(index) = &mut self.id_index {
            index.insert(Box::<str>::from(op.id()), slot);
        }
        let entry = MultiOpSlot::new(op, slot, wake, &mut self.local_ready);
        self.slots[slot] = Some(entry);
        self.active += 1;

        if self.id_index.is_none() && self.active > ID_INDEX_THRESHOLD {
            let mut map = HashMap::with_capacity(self.active * 2);
            for (idx, entry) in self.slots.iter().enumerate() {
                if let Some(entry) = entry {
                    map.insert(Box::<str>::from(entry.op.id()), idx);
                }
            }
            self.id_index = Some(map);
        }
    }

    fn remove_by_id(&mut self, id: &str) -> Option<OpSlot> {
        let slot = if let Some(index) = &self.id_index {
            *index.get(id)?
        } else {
            self.slots
                .iter()
                .position(|s| s.as_ref().is_some_and(|entry| entry.op.id() == id))?
        };
        self.remove_slot(slot)
    }

    fn remove_slot(&mut self, slot: usize) -> Option<OpSlot> {
        let entry = self.slots.get_mut(slot)?.take()?;
        self.active -= 1;
        self.free.push(slot);
        if let Some(index) = &mut self.id_index {
            index.remove(entry.op.id());
        }
        Some(entry.op)
    }
}

/// Active operations on a connection: 0 or 1 operations live inline with zero
/// table allocations; a second concurrent operation boxes [`MultiOps`], which
/// is kept until the last operation ends (no `Many <-> One` thrashing).
enum OpTable {
    Empty,
    One(OpSlot),
    Many(Box<MultiOps>),
}

impl OpTable {
    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(m) => m.active,
        }
    }

    const fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    fn contains_id(&self, id: &str) -> bool {
        match self {
            Self::Empty => false,
            Self::One(op) => op.id() == id,
            Self::Many(m) => m.contains_id(id),
        }
    }

    fn insert(&mut self, id: &str, state: OpState, wake: &Arc<ConnWake>) {
        let frames = OperationFrames::new(id);
        let op = OpSlot {
            frames,
            stage: OpStage::Registered,
            state,
        };
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => *self = Self::One(op),
            Self::One(first) => *self = Self::Many(MultiOps::from_pair(first, op, wake)),
            Self::Many(mut multi) => {
                multi.insert(op, wake);
                *self = Self::Many(multi);
            }
        }
    }

    fn remove_by_id(&mut self, id: &str, wake: &ConnWake) -> Option<OpSlot> {
        match self {
            Self::Empty => None,
            Self::One(op) => {
                if op.id() == id {
                    let Self::One(op) = std::mem::replace(self, Self::Empty) else {
                        unreachable!()
                    };
                    Some(op)
                } else {
                    None
                }
            }
            Self::Many(multi) => {
                let removed = multi.remove_by_id(id)?;
                self.collapse_if_empty(wake);
                Some(removed)
            }
        }
    }

    fn collapse_if_empty(&mut self, wake: &ConnWake) {
        if let Self::Many(multi) = self
            && multi.active == 0
        {
            *self = Self::Empty;
            wake.clear_ready();
        }
    }

    fn clear(&mut self, wake: &ConnWake) {
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => {}
            Self::One(op) => {
                let _ = op.stage.on(OpEvent::ConnectionClosed);
            }
            Self::Many(multi) => {
                for entry in multi.slots.into_iter().flatten() {
                    let _ = entry.op.stage.on(OpEvent::ConnectionClosed);
                }
            }
        }
        wake.clear_ready();
    }
}

/// Control reply queue with 1 inline slot (`connection_ack`, single `pong` or
/// keep-alive `ping` never allocates a `VecDeque` buffer on the heap).
enum ControlQueue {
    Empty,
    One(Utf8Bytes),
    Many(VecDeque<Utf8Bytes>),
}

impl ControlQueue {
    const fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(q) => q.len(),
        }
    }

    fn push_back(&mut self, item: Utf8Bytes) {
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => *self = Self::One(item),
            Self::One(first) => {
                let mut q = VecDeque::with_capacity(4);
                q.push_back(first);
                q.push_back(item);
                *self = Self::Many(q);
            }
            Self::Many(mut q) => {
                q.push_back(item);
                *self = Self::Many(q);
            }
        }
    }

    fn pop_front(&mut self) -> Option<Utf8Bytes> {
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => None,
            Self::One(item) => Some(item),
            Self::Many(mut q) => {
                let item = q.pop_front();
                if q.len() == 1 {
                    *self = Self::One(q.pop_front().expect("len == 1"));
                } else if !q.is_empty() {
                    *self = Self::Many(q);
                }
                item
            }
        }
    }

    fn clear(&mut self) {
        *self = Self::Empty;
    }
}

/// Keep-alive state held only in [`ConnState::Ready`] when configured.
struct KeepAliveState {
    interval: Interval,
    /// A keep-alive `ping` is in `control`, not written yet.
    ping_unsent: bool,
}

/// Active connection state held only while [`Phase::Ready`].
struct ReadyState {
    /// Upgrade request parts kept only when a per-operation hook is configured.
    parts: Option<Arc<Parts>>,
    /// The data the init hook attached to every operation.
    data: RequestData,
    ops: OpTable,
    keep_alive: Option<Box<KeepAliveState>>,
}

/// Where our server-initiated close frame sits while [`Phase::Closing`].
enum CloseFrameState {
    /// Close frame built, not yet handed to `Sink::start_send`.
    Queued(CloseFrame),
    /// Handed to `Sink::start_send`; waiting for `Sink::poll_flush`.
    Flushing,
}

/// Cold state held only while closing ([`Phase::Closing`]).
struct ClosingState {
    kind: CloseKind,
    frame: CloseFrameState,
    timer: Pin<Box<Sleep>>,
}

/// Unified, mutually exclusive connection phase and per-phase payload.
///
/// [`Phase`] is derived directly from this enum via [`ConnState::phase`], so
/// phase tags and per-phase resources (`init_timer`, `hook`, `ops`, `data`,
/// `parts`, `keep_alive`, `ping_unsent`, `CloseFrameState`, `close_timer`)
/// cannot disagree and illegal combinations are unrepresentable.
enum ConnState {
    AwaitingInit {
        timer: Pin<Box<Sleep>>,
        parts: Option<Arc<Parts>>,
    },
    Initialising {
        hook: Box<InitHookFuture>,
        parts: Option<Arc<Parts>>,
    },
    Ready(ReadyState),
    Closing(Box<ClosingState>),
    Answering(Pin<Box<Sleep>>),
    Closed,
}

impl ConnState {
    const fn phase(&self) -> Phase {
        match self {
            Self::AwaitingInit { .. } => Phase::AwaitingInit,
            Self::Initialising { .. } => Phase::Initialising,
            Self::Ready(_) => Phase::Ready,
            Self::Closing(state) => Phase::Closing(state.kind),
            Self::Answering(_) => Phase::Answering,
            Self::Closed => Phase::Closed,
        }
    }
}

/// Run one connection until the socket closes, registering with any configured
/// [`Shutdown`](crate::Shutdown) synchronously. `negotiated`: whether the
/// client offered `graphql-transport-ws` (if not, the connection is closed
/// with `4406` straight away).
pub(super) fn run<S, E>(
    config: Arc<Config>,
    parts: Option<Arc<Parts>>,
    socket: S,
    negotiated: bool,
) -> Connection<S, E>
where
    S: Stream<Item = Result<Message, E>> + Sink<Message> + Unpin + Send + 'static,
{
    let shutdown = crate::shutdown::StreamShutdown::from_shutdown(config.shutdown.as_ref());
    run_with_shutdown(config, parts, socket, negotiated, shutdown)
}

/// Run one connection using a [`StreamShutdown`](crate::shutdown::StreamShutdown)
/// already registered before HTTP `101 Switching Protocols` was returned.
pub(super) fn run_with_shutdown<S, E>(
    config: Arc<Config>,
    parts: Option<Arc<Parts>>,
    socket: S,
    negotiated: bool,
    shutdown: crate::shutdown::StreamShutdown,
) -> Connection<S, E>
where
    S: Stream<Item = Result<Message, E>> + Sink<Message> + Unpin + Send + 'static,
{
    let mut connection = Connection::new(config, parts, socket, shutdown);
    if !negotiated {
        connection.on(Event::SubprotocolNotAcceptable);
    } else if connection.shutdown.is_triggered() {
        connection.on(Event::Shutdown);
    }
    connection
}

pub(super) struct Connection<S, E> {
    socket: S,
    wake: Arc<ConnWake>,
    /// Cached `Waker` backed by `wake`, avoiding per-read `Arc::clone`/drop.
    read_waker: Waker,
    last_waker: Option<Waker>,
    config: Arc<Config>,
    state: ConnState,
    shutdown: crate::shutdown::StreamShutdown,
    /// Control replies, written before operation frames.
    control: ControlQueue,
    /// Reusable slab for encoding operation frames without per-frame heap
    /// allocation (`spec/WsFrameBuf.tla`); starts empty and is released on
    /// connection teardown.
    frame_buf: FrameBuf,
    needs_flush: bool,
    _error: PhantomData<fn() -> E>,
}

impl<S, E> Drop for Connection<S, E> {
    fn drop(&mut self) {
        self.last_waker = None;
        self.wake.close_task();
    }
}

impl<S, E> Future for Connection<S, E>
where
    S: Stream<Item = Result<Message, E>> + Sink<Message> + Unpin + Send + 'static,
{
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.get_mut().poll_conn(cx)
    }
}

impl<S, E> Connection<S, E>
where
    S: Stream<Item = Result<Message, E>> + Sink<Message> + Unpin + Send + 'static,
{
    fn new(
        config: Arc<Config>,
        parts: Option<Arc<Parts>>,
        socket: S,
        shutdown: crate::shutdown::StreamShutdown,
    ) -> Self {
        let init_timer = Box::pin(tokio::time::sleep(config.init_timeout));
        let wake = ConnWake::new();
        let read_waker = Waker::from(Arc::clone(&wake));
        Self {
            socket,
            wake,
            read_waker,
            last_waker: None,
            config,
            state: ConnState::AwaitingInit {
                timer: init_timer,
                parts,
            },
            shutdown,
            control: ControlQueue::Empty,
            frame_buf: FrameBuf::new(),
            needs_flush: false,
            _error: PhantomData,
        }
    }

    // -----------------------------------------------------------------------
    // The state machine.

    #[inline]
    const fn phase(&self) -> Phase {
        self.state.phase()
    }

    /// Apply `event` through [`lifecycle::transition`] and carry out the state
    /// transition; return the action for the caller to finish the rest.
    fn on(&mut self, event: Event) -> Action {
        self.on_with_reason(event, None)
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn on_with_reason(&mut self, event: Event, reason: Option<String>) -> Action {
        let (next_phase, action) = self.phase().on(event);
        match action {
            Action::Close(kind) => {
                debug_assert_eq!(next_phase, Phase::Closing(kind));
                self.enter_closing(kind, reason);
            }
            Action::Release => {
                debug_assert_eq!(next_phase, Phase::Closed);
                self.enter_closed();
            }
            Action::Answer => {
                debug_assert_eq!(next_phase, Phase::Answering);
                self.enter_answering();
            }
            Action::RunHook | Action::Ack => {
                unreachable!("hook transitions go through on_init / complete_hook");
            }
            Action::None
            | Action::Pong
            | Action::Ping
            | Action::Start
            | Action::Refuse
            | Action::Cancel => {
                debug_assert_eq!(next_phase, self.phase());
            }
        }
        action
    }

    fn enter_closing(&mut self, kind: CloseKind, reason: Option<String>) {
        let reason = reason
            .or_else(|| kind.reason().map(str::to_owned))
            .unwrap_or_default();
        let closing = ConnState::Closing(Box::new(ClosingState {
            kind,
            frame: CloseFrameState::Queued(CloseFrame {
                code: kind.code(),
                reason: Utf8Bytes::from(truncate_reason(reason)),
            }),
            timer: Box::pin(tokio::time::sleep(CLOSE_TIMEOUT)),
        }));
        let old = std::mem::replace(&mut self.state, closing);
        self.teardown_state(old);
    }

    fn enter_answering(&mut self) {
        // Nothing more is written (axum's WebSocket refuses writes once it
        // read a close frame); flushing sends the reply it queued.
        let answering = ConnState::Answering(Box::pin(tokio::time::sleep(CLOSE_TIMEOUT)));
        let old = std::mem::replace(&mut self.state, answering);
        self.teardown_state(old);
        self.control.clear();
        self.needs_flush = true;
    }

    fn enter_closed(&mut self) {
        let old = std::mem::replace(&mut self.state, ConnState::Closed);
        self.teardown_state(old);
        self.shutdown.release_all();
        self.last_waker = None;
        self.wake.close_task();
    }

    /// Release every active operation, timer, hook, framing slab, and shutdown
    /// wait owned by the state being left.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn teardown_state(&mut self, old: ConnState) {
        self.shutdown.release_wait();
        self.frame_buf.release();
        match old {
            // `data` and the upgrade parts' extensions hold application
            // values, whose `Drop` must not take the close frame down.
            ConnState::Ready(ReadyState {
                parts,
                data,
                mut ops,
                keep_alive: _,
            }) => {
                ops.clear(&self.wake);
                drop_isolated(data);
                drop_isolated(parts);
            }
            ConnState::Initialising { hook, parts } => {
                drop_isolated(hook);
                drop_isolated(parts);
            }
            ConnState::AwaitingInit { timer: _, parts } => drop_isolated(parts),
            ConnState::Closing(_) | ConnState::Answering(_) | ConnState::Closed => {}
        }
    }

    // -----------------------------------------------------------------------
    // Polling.

    fn poll_conn(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.phase() == Phase::Closed {
            return Poll::Ready(());
        }
        if !self
            .last_waker
            .as_ref()
            .is_some_and(|w| w.will_wake(cx.waker()))
        {
            let waker = cx.waker().clone();
            self.wake.set_task(waker.clone());
            self.last_waker = Some(waker);
        }
        let mut budget = BUDGET;
        let mut hit_budget = false;
        while budget > 0 {
            if self.phase() == Phase::Closed {
                return Poll::Ready(());
            }
            let mut progress = self.poll_signals(cx);
            if self.phase().is_open()
                && self.control.len() < CONTROL_LIMIT
                && self.wake.take_readable()
            {
                loop {
                    let poll_res = {
                        let mut read_cx = Context::from_waker(&self.read_waker);
                        Pin::new(&mut self.socket).poll_next(&mut read_cx)
                    };
                    match poll_res {
                        Poll::Ready(Some(Ok(message))) => {
                            self.on_message(&message);
                            budget -= 1;
                            progress = true;
                            if !self.phase().is_open() {
                                break;
                            }
                            if budget == 0 || self.control.len() >= CONTROL_LIMIT {
                                self.wake.readable.store(true, Ordering::Release);
                                break;
                            }
                        }
                        Poll::Ready(Some(Err(_)) | None) => {
                            self.on(Event::PeerClosed);
                            progress = true;
                            break;
                        }
                        Poll::Pending => break,
                    }
                }
            }
            if self.phase() != Phase::Closed {
                let (wrote, yielded) = self.poll_write(cx, &mut budget);
                progress |= wrote;
                if yielded {
                    hit_budget = true;
                    break;
                }
            }
            if !progress {
                if self.phase().is_open() && self.shutdown.poll_triggered(cx) {
                    self.shutdown.release_wait();
                    self.on(Event::Shutdown);
                    continue;
                }
                return Poll::Pending;
            }
        }
        if self.phase() == Phase::Closed {
            return Poll::Ready(());
        }
        if hit_budget || budget == 0 {
            // Poll signals once before parking/yielding so any future or timer
            // created during the final iteration (close timer, async init hook,
            // keep-alive interval) is polled and registered with `cx.waker()`
            // even if `poll_flush` is backpressured and we do not self-wake.
            self.poll_signals(cx);
            if self.phase() == Phase::Closed {
                return Poll::Ready(());
            }
            // Yield to other tasks; there is more work to do (unless the
            // socket's write side is backpressured and no reads are waiting).
            if should_self_wake(
                self.phase(),
                self.control.len(),
                self.wake.readable.load(Ordering::Acquire),
                self.needs_flush,
            ) {
                cx.waker().wake_by_ref();
            } else if self.phase().is_open() && self.shutdown.poll_triggered(cx) {
                self.shutdown.release_wait();
                self.on(Event::Shutdown);
                cx.waker().wake_by_ref();
            }
        }
        Poll::Pending
    }

    /// Shutdown, timers and the init hook, polled in strict phase-DAG order:
    /// `shutdown` -> `AwaitingInit` -> `Initialising` -> `Ready` -> `Closing` /
    /// `Answering`. Any phase transition caused by one signal immediately polls
    /// and registers the resulting phase's signal future in the same call.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll_signals(&mut self, cx: &mut Context<'_>) -> bool {
        let mut progress = false;

        // 1. Graceful shutdown (only while open -> may move to Closing).
        // Cheap lock-free load here; `Notify` registration happens only right
        // before `poll_conn` returns `Poll::Pending` without self-waking.
        if self.shutdown.is_triggered() {
            self.shutdown.release_wait();
            if self.phase().is_open() {
                self.on(Event::Shutdown);
            }
            progress = true;
        }

        // 2. Init timeout (AwaitingInit -> may move to Closing).
        if let ConnState::AwaitingInit { timer, .. } = &mut self.state
            && timer.as_mut().poll(cx).is_ready()
        {
            self.on(Event::InitTimeout);
            progress = true;
        }

        // 3. Async init hook (Initialising -> may move to Ready or Closing).
        if let ConnState::Initialising { hook, .. } = &mut self.state
            && let Poll::Ready(outcome) = Pin::new(hook.as_mut()).poll(cx)
        {
            let ConnState::Initialising { hook, parts } =
                std::mem::replace(&mut self.state, ConnState::Closed)
            else {
                unreachable!();
            };
            drop(hook);
            self.complete_hook(parts, outcome);
            progress = true;
        }

        // 4. Keep-alive interval (Ready -> stays Ready, may queue a ping).
        if let ConnState::Ready(ready) = &mut self.state
            && let Some(keep_alive) = &mut ready.keep_alive
            && keep_alive.interval.poll_tick(cx).is_ready()
        {
            let event = Event::KeepAlive {
                ping_unsent: keep_alive.ping_unsent,
            };
            if self.on(event) == Action::Ping {
                self.control.push_back(message::ping());
                if let ConnState::Ready(ready) = &mut self.state
                    && let Some(keep_alive) = &mut ready.keep_alive
                {
                    keep_alive.ping_unsent = true;
                }
            }
            progress = true;
        }

        // 5. Close timeout (Closing or Answering -> may move to Closed).
        let close_timed_out = match &mut self.state {
            ConnState::Closing(state) => state.timer.as_mut().poll(cx).is_ready(),
            ConnState::Answering(timer) => timer.as_mut().poll(cx).is_ready(),
            ConnState::AwaitingInit { .. }
            | ConnState::Initialising { .. }
            | ConnState::Ready(_)
            | ConnState::Closed => false,
        };
        if close_timed_out {
            // The peer does not take our close frame: give up on it.
            self.on(Event::CloseSent);
            progress = true;
        }

        progress
    }

    /// Send `message` on the socket once ready. Returns `Poll::Pending` when
    /// the socket is backpressured, `Poll::Ready(Ok(()))` once sent, or
    /// `Poll::Ready(Err(()))` after transitioning on socket failure.
    fn try_send(
        &mut self,
        cx: &mut Context<'_>,
        message: impl FnOnce(&mut Self) -> Message,
    ) -> Poll<Result<(), ()>> {
        match Pin::new(&mut self.socket).poll_ready(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(_)) => {
                self.socket_failed();
                return Poll::Ready(Err(()));
            }
            Poll::Ready(Ok(())) => {}
        }
        let message = message(self);
        if Pin::new(&mut self.socket).start_send(message).is_err() {
            self.socket_failed();
            return Poll::Ready(Err(()));
        }
        self.needs_flush = true;
        Poll::Ready(Ok(()))
    }

    /// Write what is queued: control replies, then ready operation frames
    /// (pulled only once the socket is ready), then (when closing) the close
    /// frame; flush when idle or when `budget` is exhausted. Returns
    /// `(made_progress, hit_budget)`.
    fn poll_write(&mut self, cx: &mut Context<'_>, budget: &mut usize) -> (bool, bool) {
        if matches!(self.state, ConnState::Answering(_)) {
            // Only the socket's reply to the peer's close frame goes out.
            return match Pin::new(&mut self.socket).poll_flush(cx) {
                Poll::Ready(_) => {
                    self.needs_flush = false;
                    self.on(Event::CloseSent);
                    (true, false)
                }
                Poll::Pending => (false, false),
            };
        }
        let mut progress = false;
        let mut hit_budget = false;

        // Rewind the reusable frame slab once per write batch if the client
        // has already dropped all frames from the previous batch, so the tail
        // of the slab does not get partially written and force a fresh slab.
        if let ConnState::Ready(ready) = &self.state
            && !ready.ops.is_empty()
        {
            self.frame_buf.rewind();
        }

        while *budget > 0 {
            if !self.control.is_empty() {
                match self.send_next_control(cx) {
                    Poll::Pending => break,
                    Poll::Ready(Err(())) => return (true, false),
                    Poll::Ready(Ok(())) => {
                        *budget -= 1;
                        progress = true;
                        continue;
                    }
                }
            }
            if matches!(self.state, ConnState::Closing(_)) {
                if let Poll::Ready(res) = self.send_queued_close(cx) {
                    if res.is_err() {
                        return (true, false);
                    }
                    *budget -= 1;
                    progress = true;
                }
                break;
            }
            let ConnState::Ready(ready) = &mut self.state else {
                break;
            };
            if ready.ops.is_empty() {
                break;
            }
            if let OpTable::Many(multi) = &mut ready.ops {
                self.wake.drain_ready(&mut multi.local_ready);
                if multi.local_ready.is_empty() {
                    break;
                }
            }
            match Pin::new(&mut self.socket).poll_ready(cx) {
                Poll::Pending => break,
                Poll::Ready(Err(_)) => return (self.socket_failed(), false),
                Poll::Ready(Ok(())) => {}
            }
            let ConnState::Ready(ready) = &mut self.state else {
                unreachable!("state is Ready");
            };
            let Some(text) = poll_next_op(&mut ready.ops, &self.wake, cx, &mut self.frame_buf)
            else {
                break;
            };
            if Pin::new(&mut self.socket)
                .start_send(Message::Text(text))
                .is_err()
            {
                return (self.socket_failed(), false);
            }
            self.needs_flush = true;
            *budget -= 1;
            progress = true;
            if *budget == 0 {
                hit_budget = true;
                break;
            }
            // Notice incoming client messages (`complete`, `ping`, `close`)
            // promptly even during a burst of outbound frames.
            if self.control.len() < CONTROL_LIMIT && self.wake.readable.load(Ordering::Acquire) {
                break;
            }
        }

        if self.needs_flush {
            progress |= self.flush_socket(cx);
        }
        (progress, hit_budget)
    }

    fn send_next_control(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ()>> {
        self.try_send(cx, |this| {
            let text = this.control.pop_front().expect("checked non-empty");
            if let ConnState::Ready(ready) = &mut this.state
                && let Some(keep_alive) = &mut ready.keep_alive
                && keep_alive.ping_unsent
                && text.as_str() == message::PING
            {
                keep_alive.ping_unsent = false;
            }
            Message::Text(text)
        })
    }

    fn send_queued_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ()>> {
        let has_close = matches!(
            &self.state,
            ConnState::Closing(s) if matches!(s.frame, CloseFrameState::Queued(_))
        );
        if !has_close {
            return Poll::Pending;
        }
        self.try_send(cx, |this| {
            let ConnState::Closing(state) = &mut this.state else {
                unreachable!();
            };
            let CloseFrameState::Queued(frame) =
                std::mem::replace(&mut state.frame, CloseFrameState::Flushing)
            else {
                unreachable!();
            };
            Message::Close(Some(frame))
        })
    }

    fn flush_socket(&mut self, cx: &mut Context<'_>) -> bool {
        match Pin::new(&mut self.socket).poll_flush(cx) {
            Poll::Ready(Ok(())) => {
                self.needs_flush = false;
                if matches!(
                    &self.state,
                    ConnState::Closing(s) if matches!(s.frame, CloseFrameState::Flushing)
                ) {
                    self.on(Event::CloseSent);
                }
                true
            }
            Poll::Ready(Err(_)) => self.socket_failed(),
            Poll::Pending => false,
        }
    }

    /// The socket failed while writing: the peer is gone (or, when
    /// closing, our close frame cannot go out).
    fn socket_failed(&mut self) -> bool {
        let phase = self.phase();
        let event = if phase.is_open() {
            Event::PeerClosed
        } else {
            Event::CloseSent
        };
        if phase != Phase::Closed {
            self.on(event);
        }
        true
    }

    // -----------------------------------------------------------------------
    // Incoming messages.

    fn on_message(&mut self, message: &Message) {
        let bytes = match message {
            Message::Text(text) => text.as_bytes(),
            Message::Binary(bytes) => bytes,
            // WebSocket-level pings are answered by the socket itself.
            Message::Ping(_) | Message::Pong(_) => return,
            Message::Close(_) => {
                self.on(Event::CloseReceived);
                return;
            }
        };
        if bytes.len() > self.config.max_message_size {
            self.on(Event::TooLarge);
            return;
        }
        match message::decode(bytes) {
            Err(Invalid(reason)) => {
                self.on_with_reason(Event::Invalid, Some(reason));
            }
            Ok(ClientMessage::ConnectionInit(payload)) => {
                self.on_init(payload);
            }
            Ok(ClientMessage::Ping(payload)) => {
                if self.on(Event::Ping) == Action::Pong {
                    self.control.push_back(message::pong(payload.as_ref()));
                }
            }
            Ok(ClientMessage::Pong) => {
                self.on(Event::Pong);
            }
            Ok(ClientMessage::Subscribe { id, params }) => self.on_subscribe(id.as_ref(), params),
            Ok(ClientMessage::Complete { id }) => {
                if self.on(Event::Complete) == Action::Cancel
                    && let ConnState::Ready(ready) = &mut self.state
                    && let Some(operation) = ready.ops.remove_by_id(id.as_ref(), &self.wake)
                {
                    let _ = operation.stage.on(OpEvent::ClientComplete);
                }
            }
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn on_init(&mut self, payload: Option<OrderedMap<String, Value>>) {
        let (next_phase, action) = self.phase().on(Event::Init);
        match action {
            Action::Close(kind) => {
                debug_assert_eq!(next_phase, Phase::Closing(kind));
                self.enter_closing(kind, None);
            }
            Action::RunHook => {
                debug_assert_eq!(next_phase, Phase::Initialising);
                // The init timeout is over (PROTOCOL.md "ConnectionInit").
                let ConnState::AwaitingInit { parts, .. } =
                    std::mem::replace(&mut self.state, ConnState::Closed)
                else {
                    unreachable!("RunHook only happens from AwaitingInit");
                };
                match &self.config.init {
                    None => {
                        self.complete_hook(parts, HookOutcome::Accepted(ConnectionData::default()));
                    }
                    Some(InitHook::Sync(hook)) => {
                        let init = ConnectionInit {
                            parts: Arc::clone(parts.as_ref().expect("parts kept for init hook")),
                            payload,
                        };
                        let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| hook(init)))
                            .map_or(HookOutcome::Panicked, outcome_of);
                        self.complete_hook(parts, outcome);
                    }
                    Some(InitHook::Async(hook)) => {
                        let init = ConnectionInit {
                            parts: Arc::clone(parts.as_ref().expect("parts kept for init hook")),
                            payload,
                        };
                        let fut = Box::new(InitHookFuture::new(Arc::clone(hook), init));
                        self.state = ConnState::Initialising { hook: fut, parts };
                    }
                }
            }
            Action::None => {
                debug_assert_eq!(next_phase, self.phase());
            }
            Action::Ack
            | Action::Pong
            | Action::Ping
            | Action::Start
            | Action::Refuse
            | Action::Cancel
            | Action::Release
            | Action::Answer => unreachable!("unexpected action {action:?} for Event::Init"),
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn on_subscribe(&mut self, id: &str, params: Params) {
        let event = match &self.state {
            ConnState::Ready(ready) => Event::Subscribe {
                duplicate: ready.ops.contains_id(id),
                at_limit: ready.ops.len() >= self.config.max_operations,
            },
            ConnState::AwaitingInit { .. }
            | ConnState::Initialising { .. }
            | ConnState::Closing(_)
            | ConnState::Answering(_)
            | ConnState::Closed => Event::Subscribe {
                duplicate: false,
                at_limit: false,
            },
        };
        let reason = matches!(
            event,
            Event::Subscribe {
                duplicate: true,
                ..
            }
        )
        .then(|| format!("Subscriber for {id} already exists"));
        match self.on_with_reason(event, reason) {
            Action::Start => self.start(id, params),
            Action::Refuse => {
                let error = GraphQLError::new(format!(
                    "Too many operations on this connection (the limit is {})",
                    self.config.max_operations
                ));
                self.control
                    .push_back(OperationFrames::new(id).error(&[error]));
            }
            Action::Close(_) | Action::None => {}
            Action::RunHook
            | Action::Ack
            | Action::Pong
            | Action::Ping
            | Action::Cancel
            | Action::Release
            | Action::Answer => unreachable!("unexpected action for Event::Subscribe"),
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn complete_hook(&mut self, parts: Option<Arc<Parts>>, outcome: HookOutcome) {
        match outcome {
            HookOutcome::Accepted(ConnectionData { data, ack }) => {
                let (next_phase, action) = Phase::Initialising.on(Event::HookAccepted);
                debug_assert_eq!((next_phase, action), (Phase::Ready, Action::Ack));
                // Release upgrade parts now if there is no per-operation hook.
                let parts = if self.config.on_operation.is_some() {
                    parts
                } else {
                    drop_isolated(parts);
                    None
                };
                let keep_alive = self.config.keep_alive.map(|period| {
                    let mut interval = tokio::time::interval_at(Instant::now() + period, period);
                    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
                    Box::new(KeepAliveState {
                        interval,
                        ping_unsent: false,
                    })
                });
                self.control
                    .push_back(message::connection_ack(ack.as_ref()));
                self.state = ConnState::Ready(ReadyState {
                    parts,
                    data,
                    ops: OpTable::Empty,
                    keep_alive,
                });
            }
            HookOutcome::Rejected(rejected) => {
                let (next_phase, action) = Phase::Initialising.on(Event::HookRejected);
                debug_assert_eq!(
                    (next_phase, action),
                    (
                        Phase::Closing(CloseKind::Forbidden),
                        Action::Close(CloseKind::Forbidden)
                    )
                );
                drop_isolated(parts);
                self.enter_closing(CloseKind::Forbidden, Some(rejected.reason));
            }
            HookOutcome::Panicked => {
                let (next_phase, action) = Phase::Initialising.on(Event::HookPanicked);
                debug_assert_eq!(
                    (next_phase, action),
                    (
                        Phase::Closing(CloseKind::InternalServerError),
                        Action::Close(CloseKind::InternalServerError)
                    )
                );
                drop_isolated(parts);
                self.enter_closing(CloseKind::InternalServerError, None);
            }
        }
    }

    /// Register the operation in this connection's slot table.
    fn start(&mut self, id: &str, params: Params) {
        let ConnState::Ready(ready) = &mut self.state else {
            unreachable!("Action::Start only happens in Ready");
        };
        let mut request = params.into_request();
        request.data = ready.data.clone();
        let state = if let Some(hook) = &self.config.on_operation {
            let parts = ready.parts.as_ref().expect("parts kept for operation hook");
            match std::panic::catch_unwind(AssertUnwindSafe(|| hook(parts, request))) {
                Ok(Ok(hooked)) => subscribe(&self.config, hooked),
                Ok(Err(mut errors)) => {
                    if errors.is_empty() {
                        errors.push(GraphQLError::new("The operation was refused"));
                    }
                    OpState::ImmediateError(errors.into_boxed_slice())
                }
                Err(_) => {
                    OpState::ImmediateError(Box::new([GraphQLError::new("Internal server error")]))
                }
            }
        } else {
            subscribe(&self.config, request)
        };
        ready.ops.insert(id, state, &self.wake);
    }
}

/// Subscribe `request` (after the operation hook): a persisted request the
/// server cannot resolve is answered with `PERSISTED_QUERY_NOT_SUPPORTED`, as
/// over HTTP (`params::unsupported_persisted`).
fn subscribe(config: &Config, mut request: Request) -> OpState {
    if crate::params::unsupported_persisted(&request, &config.server) {
        return OpState::ImmediateError(
            persisted_query_not_supported_response()
                .errors
                .into_boxed_slice(),
        );
    }
    if request.timer.is_none()
        && config.server.timer().is_none()
        && (request.timeout.is_some()
            || request.deadline.is_some()
            || config.server.timeout().is_some())
    {
        request.timer = Some(crate::timer::transport_timer());
    }
    let server = config.server.clone();
    OpState::Subscribing(Box::pin(async move { server.subscribe(request).await }))
}

/// Poll ready operations until one yields a frame or none are ready.
/// Applies `op_transition` at the moment the frame is produced.
#[deny(clippy::wildcard_enum_match_arm)]
fn poll_next_op(
    ops: &mut OpTable,
    wake: &ConnWake,
    cx: &mut Context<'_>,
    frame_buf: &mut FrameBuf,
) -> Option<Utf8Bytes> {
    match ops {
        OpTable::Empty => None,
        OpTable::One(op) => {
            debug_assert!(op.stage.may_send());
            match op.poll(cx, frame_buf) {
                OpOutput::Next(text) => {
                    op.stage = op.stage.on(OpEvent::Next);
                    Some(text)
                }
                OpOutput::Complete(text) => {
                    op.stage = op.stage.on(OpEvent::Complete);
                    *ops = OpTable::Empty;
                    Some(text)
                }
                OpOutput::Error(text) => {
                    op.stage = op.stage.on(OpEvent::Error);
                    *ops = OpTable::Empty;
                    Some(text)
                }
                OpOutput::Pending => None,
            }
        }
        OpTable::Many(multi) => {
            let mut finished = false;
            // Take every operation woken so far, then make one pass. One that
            // wakes itself while it is polled (`FuturesUnordered` yielding, a
            // `wake_by_ref(); Pending` stream) lands in `ready_ops` again and
            // has woken the connection task, so it runs on the task's next poll. Draining
            // again here would spin without ever yielding to the executor.
            wake.drain_ready(&mut multi.local_ready);
            let out = loop {
                let Some(slot) = multi.local_ready.pop_front() else {
                    break None;
                };
                let Some(entry) = multi.slots.get_mut(slot).and_then(Option::as_mut) else {
                    continue;
                };
                debug_assert!(entry.op.stage.may_send());
                // Clear `queued` BEFORE polling so any wakeup arriving
                // during `op.poll` re-enqueues this slot.
                entry.op_waker.queued.store(false, Ordering::SeqCst);
                let mut op_cx = Context::from_waker(&entry.waker);
                let output =
                    poll_op_parts(&mut entry.op.state, &entry.op.frames, &mut op_cx, frame_buf);
                match output {
                    OpOutput::Next(text) => {
                        entry.op.stage = entry.op.stage.on(OpEvent::Next);
                        // Round-robin: move this slot to the back of the
                        // ready queue so other ready operations get a turn.
                        entry.op_waker.enqueue_local(&mut multi.local_ready);
                        break Some(text);
                    }
                    OpOutput::Complete(text) => {
                        entry.op.stage = entry.op.stage.on(OpEvent::Complete);
                        multi.remove_slot(slot);
                        finished = true;
                        break Some(text);
                    }
                    OpOutput::Error(text) => {
                        entry.op.stage = entry.op.stage.on(OpEvent::Error);
                        multi.remove_slot(slot);
                        finished = true;
                        break Some(text);
                    }
                    OpOutput::Pending => {}
                }
            };
            if finished {
                ops.collapse_if_empty(wake);
            }
            out
        }
    }
}

/// Whether `poll_conn` should self-wake after exhausting `BUDGET` (after
/// `poll_signals` has already armed the active phase's signal futures).
///
/// Mirrors `spec/WsDriver.tla`'s budget-exhaustion yield rule: self-wake unless
/// `poll_flush` is backpressured (`needs_flush == true`) and no readable
/// client messages can be accepted.
const fn should_self_wake(
    phase: Phase,
    control_len: usize,
    readable: bool,
    needs_flush: bool,
) -> bool {
    let read_pending = phase.is_open() && control_len < CONTROL_LIMIT && readable;
    !needs_flush || read_pending
}

fn outcome_of(result: Result<ConnectionData, ConnectionRejection>) -> HookOutcome {
    match result {
        Ok(data) => HookOutcome::Accepted(data),
        Err(rejected) => HookOutcome::Rejected(rejected),
    }
}

/// A close reason fits in a control frame: at most 123 bytes (RFC 6455
/// §5.5), cut at a character boundary.
fn truncate_reason(mut reason: String) -> String {
    const MAX: usize = 123;
    if reason.len() > MAX {
        let mut end = MAX;
        while !reason.is_char_boundary(end) {
            end -= 1;
        }
        reason.truncate(end);
    }
    reason
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A socket that never becomes readable or writable.
    struct DummySocket;
    impl Stream for DummySocket {
        type Item = Result<Message, ()>;
        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }
    impl Sink<Message> for DummySocket {
        type Error = ();
        fn poll_ready(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
        fn start_send(self: Pin<&mut Self>, _item: Message) -> Result<(), Self::Error> {
            Ok(())
        }
        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
        fn poll_close(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
    }

    fn dummy_config() -> Arc<Config> {
        let server = artemis_server::Server::builder()
            .sdl("type Query { ok: Int }")
            .query("ok", |_| Ok(1))
            .build()
            .expect("valid server");
        Arc::new(Config {
            server,
            init: None,
            on_operation: None,
            init_timeout: Duration::from_secs(5),
            keep_alive: None,
            max_operations: 8,
            max_message_size: 64 * 1024,
            shutdown: None,
        })
    }

    /// A backpressured connection must not spin, and must not stall while it
    /// can still accept a readable message.
    #[test]
    fn self_wakes_unless_backpressured_with_nothing_to_read() {
        let full = CONTROL_LIMIT;
        for (phase, control_len, readable, needs_flush, expected) in [
            // Not backpressured: always yield and come back.
            (Phase::Ready, 0, false, false, true),
            (Phase::Closed, full, false, false, true),
            // Backpressured, but a message can be accepted.
            (Phase::AwaitingInit, 0, true, true, true),
            (Phase::Ready, full - 1, true, true, true),
            // Backpressured: nothing readable, the queue is full, or the
            // phase ignores messages.
            (Phase::Ready, 0, false, true, false),
            (Phase::Ready, full, true, true, false),
            (Phase::Answering, 0, true, true, false),
            (Phase::Closing(CloseKind::BadRequest), 0, true, true, false),
        ] {
            assert_eq!(
                should_self_wake(phase, control_len, readable, needs_flush),
                expected,
                "({phase:?}, {control_len}, readable={readable}, needs_flush={needs_flush})"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn teardown_state_releases_frame_buf() {
        use crate::frame_buf::Stage as BufStage;

        let mut conn = Connection::new(
            dummy_config(),
            None,
            DummySocket,
            crate::shutdown::StreamShutdown::None,
        );

        // Encode a frame so `frame_buf` holds an active bounded slab.
        let frames = OperationFrames::new("1");
        let resp = GraphQLResponseBody::new(Some(Value::object([("ok", Value::from(1))])), vec![]);
        let _ = frames.next_into(&resp, &mut conn.frame_buf);
        assert_eq!(conn.frame_buf.stage(), BufStage::Ready);
        assert!(conn.frame_buf.slab_cap() > 0);
        assert!(conn.frame_buf.hint() > 0);

        // Entering Closing invokes `teardown_state`, releasing `frame_buf`.
        conn.enter_closing(CloseKind::BadRequest, None);
        assert_eq!(conn.frame_buf.stage(), BufStage::Released);
        assert_eq!(conn.frame_buf.capacity(), 0);
        assert_eq!(conn.frame_buf.slab_cap(), 0);
        assert_eq!(conn.frame_buf.hint(), 0);

        // Entering Closed invokes `teardown_state` again; idempotent in Released.
        conn.enter_closed();
        assert_eq!(conn.frame_buf.stage(), BufStage::Released);
        assert_eq!(conn.frame_buf.capacity(), 0);
    }

    /// Run `f` on its own thread so a deadlock fails the test instead of
    /// hanging it. A panic in `f` is re-raised with its own message.
    fn run_bounded(name: &str, f: impl FnOnce() + Send + 'static) {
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

    struct CountingWake(std::sync::atomic::AtomicUsize);

    impl Wake for CountingWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Re-entrant waker whose `wake` / `wake_by_ref` executes a one-shot
    /// callback back into `ConnWake`.
    struct ReentrantOnWake {
        triggered: AtomicBool,
        on_wake: Box<dyn Fn() + Send + Sync>,
    }

    impl Wake for ReentrantOnWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            if !self.triggered.swap(true, Ordering::SeqCst) {
                (self.on_wake)();
            }
        }
    }

    /// Re-entrant waker whose `Drop` executes a callback back into `ConnWake`.
    struct ReentrantOnDrop {
        woken: AtomicBool,
        on_drop: Option<Box<dyn FnOnce() + Send + Sync>>,
    }

    impl ReentrantOnDrop {
        fn waker(on_drop: impl FnOnce() + Send + Sync + 'static) -> Waker {
            Waker::from(Arc::new(Self {
                woken: AtomicBool::new(false),
                on_drop: Some(Box::new(on_drop)),
            }))
        }
    }

    impl Wake for ReentrantOnDrop {
        fn wake(self: Arc<Self>) {
            self.woken.store(true, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.woken.store(true, Ordering::SeqCst);
        }
    }

    impl Drop for ReentrantOnDrop {
        fn drop(&mut self) {
            if let Some(cb) = self.on_drop.take() {
                cb();
            }
        }
    }

    #[test]
    fn wake_task_does_not_deadlock_on_reentrant_wake() {
        // Case 1: wake_by_ref re-enters ConnWake::wake_by_ref (read wake)
        run_bounded("wake_task -> read_wake", || {
            let wake = ConnWake::new();
            let wake_cb = Arc::clone(&wake);
            let waker = Waker::from(Arc::new(ReentrantOnWake {
                triggered: AtomicBool::new(false),
                on_wake: Box::new(move || {
                    wake_cb.wake_by_ref();
                }),
            }));
            wake.set_task(waker);
            wake.wake_by_ref();
        });

        // Case 2: wake_by_ref re-enters OpWaker::wake_by_ref -> push_ready -> wake_task
        run_bounded("wake_task -> op_wake", || {
            let wake = ConnWake::new();
            let op_waker = OpWaker::new(0, Arc::clone(&wake));
            let waker = Waker::from(Arc::new(ReentrantOnWake {
                triggered: AtomicBool::new(false),
                on_wake: Box::new(move || {
                    op_waker.wake_by_ref();
                }),
            }));
            wake.set_task(waker);
            wake.wake_by_ref();
            let mut drained = VecDeque::new();
            wake.drain_ready(&mut drained);
            assert_eq!(drained, VecDeque::from([0]));
        });

        // Case 3: wake_by_ref re-enters set_task
        run_bounded("wake_task -> set_task", || {
            let wake = ConnWake::new();
            let wake_cb = Arc::clone(&wake);
            let replacement = Arc::new(CountingWake(std::sync::atomic::AtomicUsize::new(0)));
            let replacement_waker = Waker::from(Arc::clone(&replacement));
            let waker = Waker::from(Arc::new(ReentrantOnWake {
                triggered: AtomicBool::new(false),
                on_wake: Box::new(move || {
                    wake_cb.set_task(replacement_waker.clone());
                }),
            }));
            wake.set_task(waker);
            wake.wake_by_ref();
            wake.wake_task();
            assert_eq!(replacement.0.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn set_task_does_not_deadlock_when_displaced_waker_drops() {
        // Case 1: displaced waker's Drop wakes ConnWake (read wake -> wake_task)
        run_bounded("set_task drop -> read_wake", || {
            let wake = ConnWake::new();
            let wake_cb = Arc::clone(&wake);
            let first = ReentrantOnDrop::waker(move || {
                wake_cb.wake_by_ref();
            });
            wake.set_task(first);
            let next_counter = Arc::new(CountingWake(std::sync::atomic::AtomicUsize::new(0)));
            wake.set_task(Waker::from(Arc::clone(&next_counter)));
            assert_eq!(next_counter.0.load(Ordering::SeqCst), 1);
        });

        // Case 2: displaced waker's Drop wakes an OpWaker -> push_ready -> wake_task
        run_bounded("set_task drop -> op_wake", || {
            let wake = ConnWake::new();
            let op_waker = OpWaker::new(1, Arc::clone(&wake));
            let first = ReentrantOnDrop::waker(move || {
                op_waker.wake_by_ref();
            });
            wake.set_task(first);
            let next_counter = Arc::new(CountingWake(std::sync::atomic::AtomicUsize::new(0)));
            wake.set_task(Waker::from(Arc::clone(&next_counter)));
            assert_eq!(next_counter.0.load(Ordering::SeqCst), 1);
            let mut drained = VecDeque::new();
            wake.drain_ready(&mut drained);
            assert_eq!(drained, VecDeque::from([1]));
        });

        // Case 3: displaced waker's Drop calls set_task
        run_bounded("set_task drop -> set_task", || {
            let wake = ConnWake::new();
            let wake_cb = Arc::clone(&wake);
            let final_counter = Arc::new(CountingWake(std::sync::atomic::AtomicUsize::new(0)));
            let final_waker = Waker::from(Arc::clone(&final_counter));
            let first = ReentrantOnDrop::waker(move || {
                wake_cb.set_task(final_waker);
            });
            wake.set_task(first);
            let middle = Waker::from(Arc::new(CountingWake(std::sync::atomic::AtomicUsize::new(
                0,
            ))));
            wake.set_task(middle);
            wake.wake_task();
            assert_eq!(final_counter.0.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn poll_conn_reentrant_wake_and_waker_replacement_do_not_deadlock() {
        struct ReentrantWakeAndDrop {
            triggered: AtomicBool,
            on_wake: Box<dyn Fn() + Send + Sync>,
            on_drop: Option<Box<dyn FnOnce() + Send + Sync>>,
        }
        impl Wake for ReentrantWakeAndDrop {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                if !self.triggered.swap(true, Ordering::SeqCst) {
                    (self.on_wake)();
                }
            }
        }
        impl Drop for ReentrantWakeAndDrop {
            fn drop(&mut self) {
                if let Some(cb) = self.on_drop.take() {
                    cb();
                }
            }
        }

        run_bounded("poll_conn reentrant wake and replacement", || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("rt");
            let _guard = rt.enter();

            let mut conn = Connection::new(
                dummy_config(),
                None,
                DummySocket,
                crate::shutdown::StreamShutdown::None,
            );
            let wake_on_wake = Arc::clone(&conn.wake);
            let wake_on_drop = Arc::clone(&conn.wake);
            let waker1 = Waker::from(Arc::new(ReentrantWakeAndDrop {
                triggered: AtomicBool::new(false),
                on_wake: Box::new(move || {
                    wake_on_wake.wake_by_ref();
                }),
                on_drop: Some(Box::new(move || {
                    wake_on_drop.wake_by_ref();
                })),
            }));
            {
                let mut cx1 = Context::from_waker(&waker1);
                assert!(Pin::new(&mut conn).poll(&mut cx1).is_pending());
            }
            drop(waker1);

            // Socket read wake fires waker1 while ConnWake holds it.
            conn.read_waker.wake_by_ref();

            // Migrating to waker2 replaces waker1 in both `ConnWake` and
            // `last_waker`; waker1's Drop re-enters `ConnWake` and wakes waker2.
            let counter2 = Arc::new(CountingWake(std::sync::atomic::AtomicUsize::new(0)));
            let waker2 = Waker::from(Arc::clone(&counter2));
            let mut cx2 = Context::from_waker(&waker2);
            assert!(Pin::new(&mut conn).poll(&mut cx2).is_pending());
            assert_eq!(counter2.0.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn close_task_releases_waker_outside_lock_and_ignores_late_wakes() {
        run_bounded("close_task drops waker outside lock", || {
            let wake = ConnWake::new();
            let wake_cb = Arc::clone(&wake);
            let dropped = Arc::new(AtomicBool::new(false));
            let dropped_cb = Arc::clone(&dropped);
            let first = ReentrantOnDrop::waker(move || {
                dropped_cb.store(true, Ordering::SeqCst);
                // Re-entering ConnWake from Drop must neither deadlock nor panic.
                wake_cb.wake_by_ref();
                wake_cb.close_task();
            });
            wake.set_task(first);
            wake.close_task();
            assert!(dropped.load(Ordering::SeqCst));

            // Late `set_task` after `Closed` drops the passed waker outside the
            // lock without storing or waking it.
            let late_dropped = Arc::new(AtomicBool::new(false));
            let late_dropped_cb = Arc::clone(&late_dropped);
            let wake_cb2 = Arc::clone(&wake);
            let late = ReentrantOnDrop::waker(move || {
                late_dropped_cb.store(true, Ordering::SeqCst);
                wake_cb2.wake_by_ref();
            });
            wake.set_task(late);
            assert!(late_dropped.load(Ordering::SeqCst));

            // Late wake is a no-op in Closed.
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

    /// Closing or dropping the connection releases the task waker even while
    /// a socket or operation still holds a waker backed by `ConnWake`.
    #[test]
    fn connection_teardown_releases_task_waker() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("rt");
        let _guard = rt.enter();

        let polled = || {
            let mut conn = Connection::new(
                dummy_config(),
                None,
                DummySocket,
                crate::shutdown::StreamShutdown::None,
            );
            let counter = Arc::new(CountingWake(std::sync::atomic::AtomicUsize::new(0)));
            let waker = Waker::from(Arc::clone(&counter));
            assert!(
                Pin::new(&mut conn)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            drop(waker);
            assert!(
                Arc::strong_count(&counter) > 1,
                "the connection keeps the waker"
            );
            (conn, counter)
        };

        let (mut conn, counter) = polled();
        let read_waker = conn.read_waker.clone();
        conn.enter_closed();
        assert_eq!(Arc::strong_count(&counter), 1, "released on close");
        read_waker.wake_by_ref();
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);

        // A poll after the close registers nothing.
        let late = Waker::from(Arc::clone(&counter));
        assert!(
            Pin::new(&mut conn)
                .poll(&mut Context::from_waker(&late))
                .is_ready()
        );
        drop(late);
        assert_eq!(Arc::strong_count(&counter), 1, "not registered once closed");

        let (conn, counter) = polled();
        let read_waker = conn.read_waker.clone();
        drop(conn);
        assert_eq!(Arc::strong_count(&counter), 1, "released on drop");
        read_waker.wake_by_ref();
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);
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

        let mk = || {
            Arc::new(Waker::from(Arc::new(CountingWake(
                std::sync::atomic::AtomicUsize::new(0),
            ))))
        };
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
            assert_eq!(
                actual_next, expected_next,
                "next state for ({init:?}, {ev:?})"
            );
            assert_eq!(actual_fx, expected_fx, "effect for ({init:?}, {ev:?})");
        }
    }

    #[test]
    fn ready_queue_flag_matches_vec_across_push_drain_and_clear() {
        let wake = ConnWake::new();
        assert!(!wake.has_ready.load(Ordering::Acquire));

        wake.push_ready(0);
        wake.push_ready(2);
        assert!(wake.has_ready.load(Ordering::Acquire));

        let mut dst = VecDeque::new();
        wake.drain_ready(&mut dst);
        assert_eq!(dst, VecDeque::from([0, 2]));
        assert!(!wake.has_ready.load(Ordering::Acquire));
        assert!(
            wake.ready_ops
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty()
        );

        wake.push_ready(1);
        assert!(wake.has_ready.load(Ordering::Acquire));
        wake.clear_ready();
        assert!(!wake.has_ready.load(Ordering::Acquire));
        assert!(
            wake.ready_ops
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty()
        );
    }

    #[test]
    fn conn_wake_coalesces_ready_pushes_until_drained() {
        use std::sync::atomic::AtomicUsize;

        struct CountWake(AtomicUsize);
        impl Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let counter = Arc::new(CountWake(AtomicUsize::new(0)));
        let wake = ConnWake::new();
        wake.set_task(Waker::from(Arc::clone(&counter)));

        // Multiple pushes before drain coalesce into a single task wakeup.
        wake.push_ready(0);
        wake.push_ready(1);
        wake.push_ready(2);
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);

        let mut local = VecDeque::new();
        wake.drain_ready(&mut local);
        assert_eq!(local.into_iter().collect::<Vec<_>>(), vec![0, 1, 2]);

        // Pushing after drain triggers a new wakeup.
        wake.push_ready(3);
        assert_eq!(counter.0.load(Ordering::SeqCst), 2);
        let mut local = VecDeque::new();
        wake.drain_ready(&mut local);
        assert_eq!(local.into_iter().collect::<Vec<_>>(), vec![3]);
    }

    #[test]
    fn op_table_only_collapses_many_when_empty() {
        let wake = ConnWake::new();
        let mut ops = OpTable::Empty;

        ops.insert("a", OpState::ImmediateError(Box::new([])), &wake);
        assert!(matches!(ops, OpTable::One(_)));

        ops.insert("b", OpState::ImmediateError(Box::new([])), &wake);
        assert!(matches!(ops, OpTable::Many(_)));
        assert_eq!(ops.len(), 2);

        // Removing one of two stays in `Many` (avoids `Many <-> One` thrashing).
        assert!(ops.remove_by_id("b", &wake).is_some());
        assert!(matches!(ops, OpTable::Many(_)));
        assert_eq!(ops.len(), 1);
        assert!(ops.contains_id("a"));

        // Removing the last operation collapses `Many -> Empty`.
        assert!(ops.remove_by_id("a", &wake).is_some());
        assert!(matches!(ops, OpTable::Empty));
        assert!(ops.is_empty());
    }

    /// An operation that wakes itself on every poll is polled once per `poll_next_op` call and
    /// reschedules the connection task, instead of spinning inside one poll.
    #[test]
    fn self_waking_operation_yields_to_the_executor() {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let op_polls = Arc::clone(&polls);
        let busy: SubscribeFuture = Box::pin(std::future::poll_fn(move |cx| {
            let n = op_polls.fetch_add(1, Ordering::SeqCst);
            assert!(n < 1_000, "operation spins inside a single poll");
            cx.waker().wake_by_ref();
            Poll::Pending
        }));
        let idle: SubscribeFuture = Box::pin(std::future::pending());

        let wake = ConnWake::new();
        let task = Arc::new(CountingWake(std::sync::atomic::AtomicUsize::new(0)));
        let task_waker = Waker::from(Arc::clone(&task));
        wake.set_task(task_waker.clone());
        let mut cx = Context::from_waker(&task_waker);
        let mut ops = OpTable::Empty;
        ops.insert("busy", OpState::Subscribing(busy), &wake);
        ops.insert("idle", OpState::Subscribing(idle), &wake);

        let mut frame_buf = FrameBuf::new();
        for round in 1..=4 {
            assert!(poll_next_op(&mut ops, &wake, &mut cx, &mut frame_buf).is_none());
            assert_eq!(polls.load(Ordering::SeqCst), round);
            assert_eq!(task.0.load(Ordering::SeqCst), round);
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

    #[test]
    fn init_hook_future_closure_panic_isolated_and_rejects_repoll() {
        use std::sync::atomic::AtomicUsize;

        struct PanicDropGuard(Arc<AtomicBool>);
        impl Drop for PanicDropGuard {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
                panic!("panicking closure capture drop");
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let calls_cb = Arc::clone(&calls);
        let guard = PanicDropGuard(Arc::clone(&dropped));
        let hook: Arc<AsyncInitFn> = Arc::new(move |_init| {
            let _keep = &guard;
            calls_cb.fetch_add(1, Ordering::SeqCst);
            panic!("boom before returning future");
        });

        let mut fut = InitHookFuture::new(hook, dummy_init());
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(HookOutcome::Panicked)
        ));
        assert!(matches!(fut.0, InitHookState::Done));
        assert!(
            dropped.load(Ordering::SeqCst),
            "closure capture must drop via drop_isolated immediately on panic"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let repoll = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut).poll(&mut cx);
        }));
        assert!(repoll.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn init_hook_future_poll_panic_and_drop_panic_isolated_and_rejects_repoll() {
        use std::sync::atomic::AtomicUsize;

        struct PollAndDropPanicFuture {
            polls: Arc<AtomicUsize>,
            dropped: Arc<AtomicBool>,
        }
        impl Future for PollAndDropPanicFuture {
            type Output = Result<ConnectionData, ConnectionRejection>;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                self.polls.fetch_add(1, Ordering::SeqCst);
                panic!("boom inside init hook poll");
            }
        }
        impl Drop for PollAndDropPanicFuture {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
                panic!("boom inside init hook drop after poll panic");
            }
        }

        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let p = Arc::clone(&polls);
        let d = Arc::clone(&dropped);
        let hook: Arc<AsyncInitFn> = Arc::new(move |_init| {
            Box::pin(PollAndDropPanicFuture {
                polls: Arc::clone(&p),
                dropped: Arc::clone(&d),
            })
        });

        let mut fut = InitHookFuture::new(hook, dummy_init());
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(HookOutcome::Panicked)
        ));
        assert!(matches!(fut.0, InitHookState::Done));
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(polls.load(Ordering::SeqCst), 1);

        let repoll = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut).poll(&mut cx);
        }));
        assert!(repoll.is_err());
        assert_eq!(polls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn init_hook_future_ready_with_panicking_drop_isolated_and_rejects_repoll() {
        use std::sync::atomic::AtomicUsize;

        struct PendingThenReadyPanicDrop {
            polls: Arc<AtomicUsize>,
            dropped: Arc<AtomicBool>,
            accept: bool,
        }
        impl Future for PendingThenReadyPanicDrop {
            type Output = Result<ConnectionData, ConnectionRejection>;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                let n = self.polls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    Poll::Pending
                } else if self.accept {
                    Poll::Ready(Ok(ConnectionData::new()))
                } else {
                    Poll::Ready(Err(ConnectionRejection::new("denied")))
                }
            }
        }
        impl Drop for PendingThenReadyPanicDrop {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
                panic!("boom inside init hook drop after Ready");
            }
        }

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        for accept in [true, false] {
            let polls = Arc::new(AtomicUsize::new(0));
            let dropped = Arc::new(AtomicBool::new(false));
            let p = Arc::clone(&polls);
            let d = Arc::clone(&dropped);
            let hook: Arc<AsyncInitFn> = Arc::new(move |_init| {
                Box::pin(PendingThenReadyPanicDrop {
                    polls: Arc::clone(&p),
                    dropped: Arc::clone(&d),
                    accept,
                })
            });

            let mut fut = InitHookFuture::new(hook, dummy_init());
            assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
            assert!(matches!(fut.0, InitHookState::Polling(_)));
            assert!(!dropped.load(Ordering::SeqCst));

            let out = Pin::new(&mut fut).poll(&mut cx);
            if accept {
                assert!(matches!(out, Poll::Ready(HookOutcome::Accepted(_))));
            } else {
                assert!(matches!(out, Poll::Ready(HookOutcome::Rejected(_))));
            }
            assert!(matches!(fut.0, InitHookState::Done));
            assert!(dropped.load(Ordering::SeqCst));
            assert_eq!(polls.load(Ordering::SeqCst), 2);

            let repoll = std::panic::catch_unwind(AssertUnwindSafe(|| {
                let _ = Pin::new(&mut fut).poll(&mut cx);
            }));
            assert!(repoll.is_err());
            assert_eq!(polls.load(Ordering::SeqCst), 2);
        }
    }

    #[test]
    fn init_hook_future_drop_mid_await_isolates_panicking_drop() {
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
                panic!("boom inside init hook drop on cancel");
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let d = Arc::clone(&dropped);
        let hook: Arc<AsyncInitFn> =
            Arc::new(move |_init| Box::pin(PendingPanicDrop(Arc::clone(&d))));
        let mut fut = InitHookFuture::new(hook, dummy_init());
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
        assert!(matches!(fut.0, InitHookState::Polling(_)));
        drop(fut);
        assert!(dropped.load(Ordering::SeqCst));
    }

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
            let inner = Arc::new(DropBombInner(Arc::clone(&dropped)));
            (Self { _inner: inner }, dropped)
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

    /// Dropped before its first poll: the hook is never invoked, and the
    /// closure and the init both panicking in `Drop` does not abort.
    #[test]
    fn init_hook_future_drop_before_first_poll_isolates_closure_and_init() {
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
    }

    /// The hook's connection data and the upgrade parts are application
    /// values: a panic in their `Drop` does not lose the close frame.
    #[tokio::test(start_paused = true)]
    async fn teardown_isolates_panicking_connection_data_and_parts() {
        // Ready -> Closing.
        let (data_bomb, data_dropped) = DropBomb::new();
        let (parts_bomb, parts_dropped) = DropBomb::new();
        let slot = Mutex::new(Some(data_bomb));
        let mut cfg = (*dummy_config()).clone();
        cfg.init = Some(InitHook::Sync(Arc::new(move |_| {
            let bomb = slot.lock().unwrap().take().expect("one init");
            Ok(ConnectionData::new().data(bomb))
        })));
        cfg.on_operation = Some(Arc::new(|_, request| Ok(request)));
        let mut conn = Connection::new(
            Arc::new(cfg),
            Some(parts_with(parts_bomb)),
            DummySocket,
            crate::shutdown::StreamShutdown::None,
        );
        conn.on_init(None);
        assert_eq!(conn.phase(), Phase::Ready);
        assert!(!data_dropped.load(Ordering::SeqCst));
        assert!(!parts_dropped.load(Ordering::SeqCst));
        conn.on(Event::Shutdown);
        assert_eq!(conn.phase(), Phase::Closing(CloseKind::GoingAway));
        assert!(data_dropped.load(Ordering::SeqCst));
        assert!(parts_dropped.load(Ordering::SeqCst));

        // AwaitingInit -> Closing, and AwaitingInit -> Ready without an
        // operation hook (the parts are released on acknowledgement).
        for init in [false, true] {
            let (bomb, dropped) = DropBomb::new();
            let mut conn = Connection::new(
                dummy_config(),
                Some(parts_with(bomb)),
                DummySocket,
                crate::shutdown::StreamShutdown::None,
            );
            if init {
                conn.on_init(None);
                assert_eq!(conn.phase(), Phase::Ready);
            } else {
                conn.on(Event::Shutdown);
                assert_eq!(conn.phase(), Phase::Closing(CloseKind::GoingAway));
            }
            assert!(dropped.load(Ordering::SeqCst));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn connection_poll_signals_survives_init_hook_poll_and_drop_panic() {
        struct PollAndDropPanic;
        impl Future for PollAndDropPanic {
            type Output = Result<ConnectionData, ConnectionRejection>;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                panic!("hook poll boom");
            }
        }
        impl Drop for PollAndDropPanic {
            fn drop(&mut self) {
                panic!("hook drop boom");
            }
        }

        struct ReadyAndDropPanic;
        impl Future for ReadyAndDropPanic {
            type Output = Result<ConnectionData, ConnectionRejection>;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                Poll::Ready(Ok(ConnectionData::new()))
            }
        }
        impl Drop for ReadyAndDropPanic {
            fn drop(&mut self) {
                panic!("ready hook drop boom");
            }
        }

        let make_parts = || {
            let (parts, ()) = http::Request::get("/graphql/ws")
                .body(())
                .expect("valid request")
                .into_parts();
            Some(Arc::new(parts))
        };

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        // Case 1: poll panic + drop panic closes cleanly with 4500.
        let mut cfg = (*dummy_config()).clone();
        cfg.init = Some(InitHook::Async(Arc::new(|_| Box::pin(PollAndDropPanic))));
        let mut conn = Connection::new(
            Arc::new(cfg),
            make_parts(),
            DummySocket,
            crate::shutdown::StreamShutdown::None,
        );
        conn.on_init(None);
        assert_eq!(conn.phase(), Phase::Initialising);
        assert!(conn.poll_signals(&mut cx));
        assert_eq!(conn.phase(), Phase::Closing(CloseKind::InternalServerError));

        // Case 2: Ready(Ok) + drop panic still transitions cleanly to Ready.
        let mut cfg2 = (*dummy_config()).clone();
        cfg2.init = Some(InitHook::Async(Arc::new(|_| Box::pin(ReadyAndDropPanic))));
        let mut conn2 = Connection::new(
            Arc::new(cfg2),
            make_parts(),
            DummySocket,
            crate::shutdown::StreamShutdown::None,
        );
        conn2.on_init(None);
        assert_eq!(conn2.phase(), Phase::Initialising);
        assert!(conn2.poll_signals(&mut cx));
        assert_eq!(conn2.phase(), Phase::Ready);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn op_state_transitions_to_done_and_isolates_panicking_drops() {
        use std::sync::atomic::AtomicUsize;

        enum SubMode {
            Err,
            OkEmptyStream { stream_dropped: Arc<AtomicBool> },
            PanicInPoll,
        }
        struct PanickingSub {
            polls: Arc<AtomicUsize>,
            dropped: Arc<AtomicBool>,
            mode: SubMode,
        }
        impl Future for PanickingSub {
            type Output = Result<ResponseStream, GraphQLResponseBody>;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                self.polls.fetch_add(1, Ordering::SeqCst);
                match &self.mode {
                    SubMode::Err => Poll::Ready(Err(GraphQLResponseBody::from_errors(vec![
                        GraphQLError::new("denied"),
                    ]))),
                    SubMode::OkEmptyStream { stream_dropped } => {
                        Poll::Ready(Ok(ResponseStream::new(PanickingEndStream {
                            polls: Arc::new(AtomicUsize::new(0)),
                            dropped: Arc::clone(stream_dropped),
                            panic_in_poll: false,
                            panic_in_drop: false,
                        })))
                    }
                    SubMode::PanicInPoll => panic!("subscribe poll boom"),
                }
            }
        }
        impl Drop for PanickingSub {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
                panic!("subscribe drop boom");
            }
        }

        struct PanickingEndStream {
            polls: Arc<AtomicUsize>,
            dropped: Arc<AtomicBool>,
            panic_in_poll: bool,
            panic_in_drop: bool,
        }
        impl Stream for PanickingEndStream {
            type Item = GraphQLResponseBody;
            fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                self.polls.fetch_add(1, Ordering::SeqCst);
                assert!(!self.panic_in_poll, "stream poll boom");
                Poll::Ready(None)
            }
        }
        impl Drop for PanickingEndStream {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
                assert!(!self.panic_in_drop, "stream drop boom");
            }
        }
        struct PanickingTyped;
        impl artemis_core::TypedObject for PanickingTyped {
            fn type_name(&self) -> &'static str {
                "PanickingTyped"
            }
            fn field(&self, _name: &str) -> Option<artemis_core::ObjectField<'_>> {
                None
            }
            fn to_value_object(&self) -> OrderedMap<String, Value> {
                panic!("serialize boom");
            }
            fn as_any(&self) -> &(dyn std::any::Any + Send + Sync) {
                self
            }
            fn into_any_arc(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
                self
            }
        }
        struct YieldPanickingTypedAndDropPanic(Arc<AtomicBool>);
        impl Stream for YieldPanickingTypedAndDropPanic {
            type Item = GraphQLResponseBody;
            fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                Poll::Ready(Some(GraphQLResponseBody::new(
                    Some(Value::object([(
                        "boom",
                        Value::Typed(Arc::new(PanickingTyped) as Arc<dyn artemis_core::TypedObject>),
                    )])),
                    Vec::new(),
                )))
            }
        }
        impl Drop for YieldPanickingTypedAndDropPanic {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
                panic!("stream drop boom after serialize panic");
            }
        }

        let frames = OperationFrames::new("op-1");
        let mut frame_buf = FrameBuf::new();
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        // 1. ImmediateError -> Done, repoll panics.
        let mut state = OpState::ImmediateError(Box::new([GraphQLError::new("nope")]));
        assert!(matches!(
            poll_op_parts(&mut state, &frames, &mut cx, &mut frame_buf),
            OpOutput::Error(_)
        ));
        assert!(matches!(state, OpState::Done));
        assert!(
            std::panic::catch_unwind(AssertUnwindSafe(|| {
                let _ = poll_op_inner(&mut state, &frames, &mut cx, &mut frame_buf);
            }))
            .is_err()
        );

        // 2. Subscribing -> Err with panicking drop -> Done.
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut state = OpState::Subscribing(Box::pin(PanickingSub {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
            mode: SubMode::Err,
        }));
        assert!(matches!(
            poll_op_parts(&mut state, &frames, &mut cx, &mut frame_buf),
            OpOutput::Error(_)
        ));
        assert!(matches!(state, OpState::Done));
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(polls.load(Ordering::SeqCst), 1);

        // 3. Subscribing (panicking drop) -> Ok(stream) -> Complete -> Done.
        let sub_dropped = Arc::new(AtomicBool::new(false));
        let stream_dropped = Arc::new(AtomicBool::new(false));
        let mut state = OpState::Subscribing(Box::pin(PanickingSub {
            polls: Arc::new(AtomicUsize::new(0)),
            dropped: Arc::clone(&sub_dropped),
            mode: SubMode::OkEmptyStream {
                stream_dropped: Arc::clone(&stream_dropped),
            },
        }));
        assert!(matches!(
            poll_op_parts(&mut state, &frames, &mut cx, &mut frame_buf),
            OpOutput::Complete(_)
        ));
        assert!(matches!(state, OpState::Done));
        assert!(sub_dropped.load(Ordering::SeqCst));
        assert!(stream_dropped.load(Ordering::SeqCst));

        // 4. Subscribing poll panic + drop panic -> Done (no double-panic abort).
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut state = OpState::Subscribing(Box::pin(PanickingSub {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
            mode: SubMode::PanicInPoll,
        }));
        let out = poll_op_parts(&mut state, &frames, &mut cx, &mut frame_buf);
        assert!(matches!(out, OpOutput::Error(ref msg) if msg.contains("Internal server error")));
        assert!(matches!(state, OpState::Done));
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(polls.load(Ordering::SeqCst), 1);

        // 5a. Streaming poll panic -> Done, Error("Internal server error").
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut state = OpState::Streaming(ResponseStream::new(PanickingEndStream {
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
            panic_in_poll: true,
            panic_in_drop: false,
        }));
        let out = poll_op_parts(&mut state, &frames, &mut cx, &mut frame_buf);
        assert!(matches!(out, OpOutput::Error(ref msg) if msg.contains("Internal server error")));
        assert!(matches!(state, OpState::Done));
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(polls.load(Ordering::SeqCst), 1);

        // 5b. Streaming serialization panic + panicking stream Drop -> Done
        // (no double-panic abort because `OpState::Streaming` holds the stream
        // across `catch_unwind` and drops it via `drop_isolated` afterwards).
        let dropped = Arc::new(AtomicBool::new(false));
        let mut state = OpState::Streaming(ResponseStream::new(YieldPanickingTypedAndDropPanic(
            Arc::clone(&dropped),
        )));
        let out = poll_op_parts(&mut state, &frames, &mut cx, &mut frame_buf);
        assert!(matches!(out, OpOutput::Error(ref msg) if msg.contains("Internal server error")));
        assert!(matches!(state, OpState::Done));
        assert!(dropped.load(Ordering::SeqCst));

        // 6. OpSlot::drop mid-stream isolates panicking stream Drop.
        let dropped = Arc::new(AtomicBool::new(false));
        let slot = OpSlot {
            frames: OperationFrames::new("op-2"),
            stage: OpStage::Streaming,
            state: OpState::Streaming(ResponseStream::new(PanickingEndStream {
                polls: Arc::new(AtomicUsize::new(0)),
                dropped: Arc::clone(&dropped),
                panic_in_poll: false,
                panic_in_drop: true,
            })),
        };
        drop(slot);
        assert!(dropped.load(Ordering::SeqCst));
    }
}
