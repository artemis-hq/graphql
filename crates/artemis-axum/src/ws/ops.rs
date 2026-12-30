//! Per-connection active operation storage and round-robin polling
//! (`spec/WsOpTable.tla`, `spec/WsInitHook.tla`).

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll, Waker};

use artemis_core::GraphQLError;
use artemis_server::{
    Request, Response as GraphQLResponseBody, ResponseStream,
    persisted_query_not_supported_response,
};
use axum::extract::ws::Utf8Bytes;
use futures_core::Stream;

use super::Config;
use super::init_hook::drop_isolated;
use super::lifecycle::{OpEvent, OpStage};
use super::message::OperationFrames;
use super::wake::{ConnWake, OpWaker};
use crate::frame_buf::FrameBuf;

/// Active operations above which an `id -> slot` hash map is allocated; up to
/// this count a linear scan over the slot vec avoids hashing and allocation.
const ID_INDEX_THRESHOLD: usize = 8;

pub(super) type SubscribeFuture =
    Pin<Box<dyn Future<Output = Result<ResponseStream, GraphQLResponseBody>> + Send>>;

/// Where an operation's execution sits (`spec/WsInitHook.tla`).
pub(super) enum OpState {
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
pub(super) struct OpSlot {
    pub(super) frames: OperationFrames,
    pub(super) stage: OpStage,
    pub(super) state: OpState,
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
/// so is its `Drop`. With a task per operation a panic there was contained by
/// tokio's task cancellation; polled inline it would unwind through the
/// connection task (no close frame, every other operation lost), and two such
/// drops in one `clear` would abort the process. Every path that drops an
/// operation (client `complete`, its last frame, a panic, closing, the
/// connection future dropped) goes through here.
impl Drop for OpSlot {
    fn drop(&mut self) {
        drop_isolated(std::mem::replace(&mut self.state, OpState::Done));
    }
}

/// Multi-operation storage, boxed lazily only when a connection runs 2+
/// operations at once.
pub(super) struct MultiOps {
    slots: Vec<Option<MultiOpSlot>>,
    free: Vec<usize>,
    active: usize,
    id_index: Option<HashMap<Box<str>, usize>>,
    pub(super) local_ready: VecDeque<usize>,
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
pub(super) enum OpTable {
    Empty,
    One(OpSlot),
    Many(Box<MultiOps>),
}

impl OpTable {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(m) => m.active,
        }
    }

    pub(super) const fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    pub(super) fn contains_id(&self, id: &str) -> bool {
        match self {
            Self::Empty => false,
            Self::One(op) => op.id() == id,
            Self::Many(m) => m.contains_id(id),
        }
    }

    pub(super) fn insert(&mut self, id: &str, state: OpState, wake: &Arc<ConnWake>) {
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

    pub(super) fn remove_by_id(&mut self, id: &str, wake: &ConnWake) -> Option<OpSlot> {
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

    pub(super) fn clear(&mut self, wake: &ConnWake) {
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

/// Subscribe `request` (after the operation hook): a persisted request the
/// server cannot resolve is answered with `PERSISTED_QUERY_NOT_SUPPORTED`, as
/// over HTTP (`params::unsupported_persisted`).
pub(super) fn subscribe(config: &Config, mut request: Request) -> OpState {
    if crate::params::unsupported_persisted(&request, &config.server) {
        return OpState::ImmediateError(
            persisted_query_not_supported_response()
                .errors
                .into_boxed_slice(),
        );
    }
    crate::timer::attach_if_needed(&mut request, &config.server);
    let server = config.server.clone();
    OpState::Subscribing(Box::pin(async move { server.subscribe(request).await }))
}

/// Poll ready operations until one yields a frame or none are ready.
/// Applies `op_transition` at the moment the frame is produced.
#[deny(clippy::wildcard_enum_match_arm)]
pub(super) fn poll_next_op(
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    use artemis_core::{OrderedMap, Value};

    use super::super::wake::tests::CountingWake;
    use super::*;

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

    /// An operation that wakes itself on every poll is polled once per
    /// `poll_next_op` call and reschedules the connection task, instead of
    /// spinning inside one poll.
    #[test]
    fn self_waking_operation_yields_to_the_executor() {
        let polls = Arc::new(AtomicUsize::new(0));
        let op_polls = Arc::clone(&polls);
        let busy: SubscribeFuture = Box::pin(std::future::poll_fn(move |cx| {
            let n = op_polls.fetch_add(1, Ordering::SeqCst);
            assert!(n < 1_000, "operation spins inside a single poll");
            cx.waker().wake_by_ref();
            Poll::Pending
        }));
        let idle: SubscribeFuture = Box::pin(std::future::pending());

        let wake = ConnWake::new();
        let task = Arc::new(CountingWake(AtomicUsize::new(0)));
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

    #[test]
    #[allow(clippy::too_many_lines)]
    fn op_state_transitions_to_done_and_isolates_panicking_drops() {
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
        let mut cx = Context::from_waker(Waker::noop());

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

        // 5b. Streaming serialization panic + panicking stream Drop -> Done.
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
