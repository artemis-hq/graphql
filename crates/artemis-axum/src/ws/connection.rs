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

use std::collections::VecDeque;
use std::future::Future;
use std::marker::PhantomData;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use artemis_core::{GraphQLError, OrderedMap, RequestData, Value};
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes};
use futures_core::Stream;
use futures_sink::Sink;
use http::request::Parts;
use tokio::time::{Instant, Interval, MissedTickBehavior, Sleep};

use super::init_hook::{HookOutcome, InitHookFuture, drop_isolated, outcome_of};
use super::lifecycle::{Action, CloseKind, Event, OpEvent, Phase};
use super::message::{self, ClientMessage, Invalid, OperationFrames};
use super::ops::{OpState, OpTable, poll_next_op, subscribe};
use super::wake::ConnWake;
use super::{Config, ConnectionData, ConnectionInit, InitHook, OperationFn};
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

/// Typed control frame queued ahead of operation frames so keep-alive pings
/// clear `ping_unsent` by variant rather than string comparison.
enum ControlFrame {
    KeepAlivePing,
    Text(Utf8Bytes),
}

/// Control reply queue with 1 inline slot (`connection_ack`, single `pong` or
/// keep-alive `ping` never allocates a `VecDeque` buffer on the heap).
enum ControlQueue {
    Empty,
    One(ControlFrame),
    Many(VecDeque<ControlFrame>),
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

    fn push_back(&mut self, item: ControlFrame) {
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

    fn pop_front(&mut self) -> Option<ControlFrame> {
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => None,
            Self::One(item) => Some(item),
            Self::Many(mut q) => {
                let item = q.pop_front();
                if q.len() == 1 {
                    if let Some(last) = q.pop_front() {
                        *self = Self::One(last);
                    }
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
    /// Per-operation hook paired with the upgrade request parts when configured.
    on_operation: Option<(Arc<OperationFn>, Arc<Parts>)>,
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
                on_operation,
                data,
                mut ops,
                keep_alive: _,
            }) => {
                ops.clear(&self.wake);
                drop_isolated(data);
                drop_isolated(on_operation);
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
                self.control.push_back(ControlFrame::KeepAlivePing);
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
            let next_op = {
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
                    Poll::Ready(Err(_)) => Err(()),
                    Poll::Ready(Ok(())) => Ok(poll_next_op(
                        &mut ready.ops,
                        &self.wake,
                        cx,
                        &mut self.frame_buf,
                    )),
                }
            };
            let text = match next_op {
                Err(()) => return (self.socket_failed(), false),
                Ok(Some(text)) => text,
                Ok(None) => break,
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

    #[deny(clippy::wildcard_enum_match_arm)]
    fn send_next_control(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ()>> {
        self.try_send(cx, |this| {
            let Some(frame) = this.control.pop_front() else {
                unreachable!("send_next_control called only when control is non-empty");
            };
            match frame {
                ControlFrame::KeepAlivePing => {
                    if let ConnState::Ready(ready) = &mut this.state
                        && let Some(keep_alive) = &mut ready.keep_alive
                    {
                        keep_alive.ping_unsent = false;
                    }
                    Message::Text(message::ping())
                }
                ControlFrame::Text(text) => Message::Text(text),
            }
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
                    self.control
                        .push_back(ControlFrame::Text(message::pong(payload.as_ref())));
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
                        let Some(parts) = parts else {
                            unreachable!("upgrade parts are captured when an init hook is set");
                        };
                        let init = ConnectionInit {
                            parts: Arc::clone(&parts),
                            payload,
                        };
                        let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| hook(init)))
                            .map_or(HookOutcome::Panicked, outcome_of);
                        self.complete_hook(Some(parts), outcome);
                    }
                    Some(InitHook::Async(hook)) => {
                        let Some(parts) = parts else {
                            unreachable!("upgrade parts are captured when an init hook is set");
                        };
                        let init = ConnectionInit {
                            parts: Arc::clone(&parts),
                            payload,
                        };
                        let fut = Box::new(InitHookFuture::new(Arc::clone(hook), init));
                        self.state = ConnState::Initialising {
                            hook: fut,
                            parts: Some(parts),
                        };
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
                    .push_back(ControlFrame::Text(OperationFrames::new(id).error(&[error])));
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
                let on_operation = match (&self.config.on_operation, parts) {
                    (Some(hook), Some(parts)) => Some((Arc::clone(hook), parts)),
                    (None, parts) => {
                        drop_isolated(parts);
                        None
                    }
                    (Some(_), None) => {
                        unreachable!("upgrade parts are captured when an operation hook is set")
                    }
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
                    .push_back(ControlFrame::Text(message::connection_ack(ack.as_ref())));
                self.state = ConnState::Ready(ReadyState {
                    on_operation,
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
        let state = if let Some((hook, parts)) = &ready.on_operation {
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
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::task::Wake;

    use artemis_server::Response as GraphQLResponseBody;

    use super::super::ConnectionRejection;
    use super::super::wake::tests::{CountingWake, run_bounded};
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

    #[test]
    fn self_wakes_unless_backpressured_with_nothing_to_read() {
        let full = CONTROL_LIMIT;
        for (phase, control_len, readable, needs_flush, expected) in [
            (Phase::Ready, 0, false, false, true),
            (Phase::Closed, full, false, false, true),
            (Phase::AwaitingInit, 0, true, true, true),
            (Phase::Ready, full - 1, true, true, true),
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

        let frames = OperationFrames::new("1");
        let resp = GraphQLResponseBody::new(Some(Value::object([("ok", Value::from(1))])), vec![]);
        let _ = frames.next_into(&resp, &mut conn.frame_buf);
        assert_eq!(conn.frame_buf.stage(), BufStage::Ready);
        assert!(conn.frame_buf.slab_cap() > 0);
        assert!(conn.frame_buf.hint() > 0);

        conn.enter_closing(CloseKind::BadRequest, None);
        assert_eq!(conn.frame_buf.stage(), BufStage::Released);
        assert_eq!(conn.frame_buf.capacity(), 0);
        assert_eq!(conn.frame_buf.slab_cap(), 0);
        assert_eq!(conn.frame_buf.hint(), 0);

        conn.enter_closed();
        assert_eq!(conn.frame_buf.stage(), BufStage::Released);
        assert_eq!(conn.frame_buf.capacity(), 0);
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

            conn.read_waker.wake_by_ref();

            let counter2 = Arc::new(CountingWake(AtomicUsize::new(0)));
            let waker2 = Waker::from(Arc::clone(&counter2));
            let mut cx2 = Context::from_waker(&waker2);
            assert!(Pin::new(&mut conn).poll(&mut cx2).is_pending());
            assert_eq!(counter2.0.load(Ordering::SeqCst), 1);
        });
    }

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
            let counter = Arc::new(CountingWake(AtomicUsize::new(0)));
            let waker = Waker::from(Arc::clone(&counter));
            assert!(
                Pin::new(&mut conn)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            drop(waker);
            assert!(Arc::strong_count(&counter) > 1);
            (conn, counter)
        };

        let (mut conn, counter) = polled();
        let read_waker = conn.read_waker.clone();
        conn.enter_closed();
        assert_eq!(Arc::strong_count(&counter), 1);
        read_waker.wake_by_ref();
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);

        let late = Waker::from(Arc::clone(&counter));
        assert!(
            Pin::new(&mut conn)
                .poll(&mut Context::from_waker(&late))
                .is_ready()
        );
        drop(late);
        assert_eq!(Arc::strong_count(&counter), 1);

        let (conn, counter) = polled();
        let read_waker = conn.read_waker.clone();
        drop(conn);
        assert_eq!(Arc::strong_count(&counter), 1);
        read_waker.wake_by_ref();
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    }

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

    fn parts_with(bomb: DropBomb) -> Arc<Parts> {
        let (parts, ()) = http::Request::get("/graphql/ws")
            .extension(bomb)
            .body(())
            .expect("valid request")
            .into_parts();
        Arc::new(parts)
    }

    #[tokio::test(start_paused = true)]
    async fn teardown_isolates_panicking_connection_data_and_parts() {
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

        let mut cx = Context::from_waker(Waker::noop());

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
}
