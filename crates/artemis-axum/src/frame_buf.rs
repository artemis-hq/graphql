//! Explicit framing slab buffer state machine shared by the streaming
//! transports (WebSocket, SSE, and `multipart/mixed`; `spec/WsFrameBuf.tla`).
//!
//! Each streaming connection or response body reuses a `BytesMut` slab so
//! frames split off as immutable [`Bytes`] without per-frame heap allocation.
//! [`FrameBuf`] makes the slab's lifecycle explicit ([`Stage`], [`Event`],
//! [`Action`], [`transition`]) and wraps every write in an RAII
//! [`FrameWriteGuard`] so:
//! - a mid-serialization panic inside `write_json_bytes` (e.g., a user
//!   `TypedObject::to_value_object()`) always clears leftover bytes before
//!   unwinding (`buf.len() == 0` between calls), preventing cross-operation or
//!   cross-frame JSON corruption;
//! - `frame_hint`, `slab_cap`, and the retained slab allocation are all
//!   bounded by [`FRAME_SLAB_MAX_RETAIN`] (64 KiB): oversized frames either
//!   encode into a one-shot buffer or release the oversized slab before
//!   returning;
//! - slab reservation checks spare capacity (`capacity() - len()`), never
//!   relying implicitly on `len() == 0`;
//! - teardown (`FrameBuf::release`) immediately drops the backing slab and
//!   resets metadata.

use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};

use artemis_core::GraphQLError;
use artemis_server::stream::Stream;
use artemis_server::{Response as GraphQLResponseBody, ResponseStream};
use bytes::{Bytes, BytesMut};

/// Maximum framing slab capacity and frame size hint retained on a connection
/// or streaming body (matches `response.rs`'s `RESPONSE_SLAB_MAX_RETAIN`).
pub(crate) const FRAME_SLAB_MAX_RETAIN: usize = 64 * 1024;

/// Minimum slab size reserved when growing a WebSocket connection's reusable
/// frame buffer, amortizing allocation across pipelined small frames.
#[cfg(feature = "ws")]
const WS_FRAME_SLAB_MIN: usize = 4096;

/// Minimum slab size reserved by HTTP streaming transports (`multipart/mixed`
/// and SSE) once a consumer retains previous frames in flight (past the first
/// two frames).
const STREAM_SLAB_MIN: usize = 4096;

/// `artemis-core`'s `JsonSink` flushes in 2 KiB chunks, so a first chunk
/// shorter than this is almost always the entire JSON payload.
const SINGLE_CHUNK_LIMIT: usize = 2048;

/// Explicit lifecycle stage of a [`FrameBuf`] (`spec/WsFrameBuf.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    /// No backing slab held (`buf.len() == 0`, `buf.capacity() == 0`,
    /// `slab_cap == 0`). Initial state and post-oversized-drop state.
    Empty,
    /// Holding a bounded reusable slab (`<= FRAME_SLAB_MAX_RETAIN`) with
    /// `buf.len() == 0`.
    Ready,
    /// Actively encoding one frame under a [`FrameWriteGuard`].
    Writing,
    /// Released on connection or body teardown (`buf` dropped, metadata reset).
    /// Terminal.
    Released,
}

/// Events driving [`transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// Enter a framing write (arm [`FrameWriteGuard`]).
    BeginWrite,
    /// Normal completion after splitting off the encoded frame; `retained` is
    /// true when a bounded slab (`<= FRAME_SLAB_MAX_RETAIN`) stays attached.
    Commit { retained: bool },
    /// Unwind/abort before commit; [`FrameWriteGuard::drop`] clears leftover
    /// bytes and drops any oversized slab (`retained == false`).
    Abort { retained: bool },
    /// Batch-level rewind attempt before writing frames.
    #[cfg(feature = "ws")]
    Rewind,
    /// Connection or body teardown: drop the buffer and reset metadata.
    Release,
}

/// Side effect prescribed by [`transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    /// Enter `Writing` and prepare capacity via spare-capacity check.
    Reserve,
    /// Keep the bounded reusable slab (`buf.len() == 0`).
    KeepSlab,
    /// Drop any oversized slab (`*buf = BytesMut::new()`, `slab_cap = 0`).
    DropSlab,
    /// Attempt to rewind the bounded slab to offset 0 via `try_reclaim`.
    #[cfg(feature = "ws")]
    Reclaim,
    /// Drop buffer and reset metadata on teardown.
    Release,
    /// Valid no-op.
    Noop,
}

/// Pure transition table for [`FrameBuf`] (`spec/WsFrameBuf.tla`); `None` for
/// pairs that cannot happen.
#[deny(clippy::wildcard_enum_match_arm)]
#[allow(clippy::match_same_arms)]
pub(crate) const fn transition(stage: Stage, event: Event) -> Option<(Stage, Action)> {
    use Action as A;
    use Event as E;
    use Stage as S;
    Some(match stage {
        S::Empty => match event {
            E::BeginWrite => (S::Writing, A::Reserve),
            #[cfg(feature = "ws")]
            E::Rewind => (S::Empty, A::Noop),
            E::Release => (S::Released, A::Release),
            E::Commit { .. } | E::Abort { .. } => return None,
        },
        S::Ready => match event {
            E::BeginWrite => (S::Writing, A::Reserve),
            #[cfg(feature = "ws")]
            E::Rewind => (S::Ready, A::Reclaim),
            E::Release => (S::Released, A::Release),
            E::Commit { .. } | E::Abort { .. } => return None,
        },
        S::Writing => match event {
            E::Commit { retained: true } => (S::Ready, A::KeepSlab),
            E::Commit { retained: false } => (S::Empty, A::DropSlab),
            E::Abort { retained: true } => (S::Ready, A::KeepSlab),
            E::Abort { retained: false } => (S::Empty, A::DropSlab),
            #[cfg(feature = "ws")]
            E::Rewind => return None,
            E::BeginWrite | E::Release => return None,
        },
        S::Released => match event {
            #[cfg(feature = "ws")]
            E::Rewind => (S::Released, A::Noop),
            E::Release => (S::Released, A::Noop),
            E::BeginWrite | E::Commit { .. } | E::Abort { .. } => return None,
        },
    })
}

impl Stage {
    #[inline]
    #[track_caller]
    fn on(self, event: Event) -> (Self, Action) {
        match transition(self, event) {
            Some(next) => next,
            None => unreachable!("no frame buffer transition from {self:?} on {event:?}"),
        }
    }
}

/// Per-transport slab reservation strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReservePolicy {
    /// WebSocket: amortizes allocations (`WS_FRAME_SLAB_MIN`..=`FRAME_SLAB_MAX_RETAIN`)
    /// and tracks `slab_cap` for batch rewinds.
    #[cfg(feature = "ws")]
    WsAmortized,
    /// HTTP streaming (`multipart/mixed` and SSE): exact size for the first
    /// two frames, then at least `STREAM_SLAB_MIN` when a consumer retains
    /// prior frames in flight.
    StreamAmortized { frames_emitted: u8 },
}

/// Reusable per-connection / per-body framing slab buffer governed by
/// [`transition`].
pub(crate) struct FrameBuf {
    buf: BytesMut,
    /// Most recent frame size written, capped at [`FRAME_SLAB_MAX_RETAIN`].
    hint: u32,
    /// Capacity of the current bounded WS slab, capped at
    /// [`FRAME_SLAB_MAX_RETAIN`].
    slab_cap: u32,
    stage: Stage,
}

impl FrameBuf {
    /// Create an empty framing buffer (allocates nothing until the first
    /// frame is written).
    pub(crate) fn new() -> Self {
        Self {
            buf: BytesMut::new(),
            hint: 0,
            slab_cap: 0,
            stage: Stage::Empty,
        }
    }

    /// Current explicit lifecycle stage.
    #[cfg(test)]
    pub(crate) const fn stage(&self) -> Stage {
        self.stage
    }

    /// Current remaining capacity of the underlying `BytesMut`.
    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    /// Current buffered (unsplit) length; always `0` outside [`Stage::Writing`].
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.buf.len()
    }

    /// Current frame size hint (always `<= FRAME_SLAB_MAX_RETAIN`).
    #[cfg(test)]
    pub(crate) const fn hint(&self) -> u32 {
        self.hint
    }

    /// Current tracked slab capacity (always `<= FRAME_SLAB_MAX_RETAIN`).
    #[cfg(test)]
    pub(crate) const fn slab_cap(&self) -> u32 {
        self.slab_cap
    }

    /// Rewind the reusable slab to offset 0 before a write batch if all prior
    /// frames split from it have been dropped.
    #[cfg(feature = "ws")]
    #[inline]
    pub(crate) fn rewind(&mut self) {
        let (next, action) = self.stage.on(Event::Rewind);
        self.stage = next;
        if action == Action::Reclaim {
            debug_assert!(self.buf.is_empty());
            let slab = self.slab_cap as usize;
            if slab > 0 && self.buf.capacity() < slab {
                let _ = self.buf.try_reclaim(slab);
            }
        }
    }

    /// Release the backing slab and reset metadata on connection/body teardown.
    /// Idempotent once [`Stage::Released`].
    pub(crate) fn release(&mut self) {
        let (next, action) = self.stage.on(Event::Release);
        self.stage = next;
        if action == Action::Release {
            self.buf = BytesMut::new();
            self.hint = 0;
            self.slab_cap = 0;
        }
    }

    /// Whether the underlying slab or tracked slab capacity exceeds
    /// [`FRAME_SLAB_MAX_RETAIN`].
    #[inline]
    fn is_oversized(&self) -> bool {
        self.buf.capacity() > FRAME_SLAB_MAX_RETAIN
            || (self.slab_cap as usize) > FRAME_SLAB_MAX_RETAIN
    }

    /// Encode one frame into this buffer under an RAII [`FrameWriteGuard`].
    ///
    /// - `estimate` computes the needed byte count given the current `hint`
    ///   (`0` on the first frame); it runs inside the guard so even a panic
    ///   inside `Response::json_size_hint()` leaves the buffer clean.
    /// - `write` appends the frame bytes into the provided `&mut BytesMut`.
    /// - If `record_hint` is true, `hint` is updated to
    ///   `frame.len().min(FRAME_SLAB_MAX_RETAIN)`.
    ///
    /// Oversized frames (`needed > FRAME_SLAB_MAX_RETAIN`) encode into a fresh
    /// one-shot buffer so an existing bounded slab is preserved and never
    /// grown past [`FRAME_SLAB_MAX_RETAIN`]. If a frame starts within the cap
    /// but grows past [`FRAME_SLAB_MAX_RETAIN`] while writing, the oversized
    /// backing slab is dropped on commit or unwind.
    #[cfg(any(feature = "ws", test))]
    pub(crate) fn write_frame(
        &mut self,
        policy: ReservePolicy,
        record_hint: bool,
        estimate: impl FnOnce(u32) -> usize,
        write: impl FnOnce(&mut BytesMut),
    ) -> Bytes {
        let prev_stage = self.stage;
        let (next, action) = self.stage.on(Event::BeginWrite);
        debug_assert_eq!(action, Action::Reserve);
        self.stage = next;
        let guard = FrameWriteGuard {
            frame_buf: self,
            prev_stage,
        };

        let needed = estimate(guard.frame_buf.hint);
        if needed > FRAME_SLAB_MAX_RETAIN {
            return write_frame_overflow(guard, prev_stage, record_hint, needed, write);
        }

        let spare = guard
            .frame_buf
            .buf
            .capacity()
            .saturating_sub(guard.frame_buf.buf.len());
        if spare < needed {
            guard.frame_buf.reserve_for(needed, policy);
        }
        write(&mut guard.frame_buf.buf);
        // Check capacity BEFORE `split()`, because `split()` reduces the
        // remaining capacity view even when the underlying `Shared` allocation
        // grew past `FRAME_SLAB_MAX_RETAIN`.
        let grew_oversized = guard.frame_buf.is_oversized();
        let frame = guard.frame_buf.buf.split().freeze();
        if record_hint {
            guard.frame_buf.record_hint(frame.len());
        }
        guard.commit(!grew_oversized);
        frame
    }

    /// Encode one `prefix + response JSON + suffix` frame under an RAII
    /// [`FrameWriteGuard`] using `response.write_json_bytes`:
    /// - Single-chunk JSON payloads (`< SINGLE_CHUNK_LIMIT`) know their exact
    ///   size before reserving without calling `json_size_hint()` and without
    ///   being inflated by an earlier large frame's `hint`.
    /// - Multi-chunk payloads (`>= SINGLE_CHUNK_LIMIT`) consult
    ///   `json_size_hint()` once and route oversized frames
    ///   (`> FRAME_SLAB_MAX_RETAIN`) to a one-shot `Vec<u8>` without touching
    ///   or destroying the reusable slab.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn write_json_frame(
        &mut self,
        policy: ReservePolicy,
        prefix: &[u8],
        response: &artemis_server::Response,
        suffix: &[u8],
    ) -> Bytes {
        let prev_stage = self.stage;
        let (next, action) = self.stage.on(Event::BeginWrite);
        debug_assert_eq!(action, Action::Reserve);
        self.stage = next;
        let guard = FrameWriteGuard {
            frame_buf: self,
            prev_stage,
        };

        let mut state = JsonEncodeState::Initial;
        response.write_json_bytes(|chunk| {
            push_json_frame_chunk(
                &mut state,
                guard.frame_buf,
                policy,
                prefix,
                suffix,
                response,
                chunk,
            );
        });

        match state {
            JsonEncodeState::Overflow(mut vec) => {
                vec.extend_from_slice(suffix);
                let frame = Bytes::from(vec);
                guard.frame_buf.record_hint(frame.len());
                let retained = !guard.frame_buf.is_oversized()
                    && (prev_stage == Stage::Ready || guard.frame_buf.buf.capacity() > 0);
                guard.commit(retained);
                frame
            }
            JsonEncodeState::Initial => {
                let exact = prefix.len() + suffix.len();
                if exact > FRAME_SLAB_MAX_RETAIN {
                    let mut vec = Vec::with_capacity(exact);
                    vec.extend_from_slice(prefix);
                    vec.extend_from_slice(suffix);
                    let frame = Bytes::from(vec);
                    guard.frame_buf.record_hint(frame.len());
                    guard.commit(prev_stage == Stage::Ready);
                    return frame;
                }
                guard.frame_buf.reserve_for(exact, policy);
                guard.frame_buf.buf.extend_from_slice(prefix);
                guard.frame_buf.buf.extend_from_slice(suffix);
                let grew_oversized = guard.frame_buf.is_oversized();
                let frame = guard.frame_buf.buf.split().freeze();
                guard.frame_buf.record_hint(frame.len());
                guard.commit(!grew_oversized);
                frame
            }
            JsonEncodeState::SmallFirstChunk | JsonEncodeState::SlabSized => {
                guard.frame_buf.buf.extend_from_slice(suffix);
                // Check capacity BEFORE `split()`, because `split()` reduces the
                // remaining capacity view even when the underlying `Shared`
                // allocation grew past `FRAME_SLAB_MAX_RETAIN`.
                let grew_oversized = guard.frame_buf.is_oversized();
                let frame = guard.frame_buf.buf.split().freeze();
                guard.frame_buf.record_hint(frame.len());
                guard.commit(!grew_oversized);
                frame
            }
        }
    }

    #[inline]
    fn record_hint(&mut self, len: usize) {
        let capped = len.min(FRAME_SLAB_MAX_RETAIN);
        #[allow(clippy::cast_possible_truncation)]
        {
            self.hint = capped as u32;
        }
    }

    /// Ensure `self.buf` has at least `needed` bytes of *spare* capacity
    /// (`capacity() - len()`), reclaiming the current slab when unique.
    fn reserve_for(&mut self, needed: usize, policy: ReservePolicy) {
        let spare = self.buf.capacity().saturating_sub(self.buf.len());
        if spare >= needed {
            return;
        }
        let empty = self.buf.is_empty();
        match policy {
            #[cfg(feature = "ws")]
            ReservePolicy::WsAmortized => {
                let current_slab = self.slab_cap as usize;
                if empty && current_slab >= needed && self.buf.try_reclaim(current_slab) {
                    return;
                }
                if empty && self.buf.try_reclaim(needed) {
                    return;
                }
                let target = if current_slab > 0 {
                    current_slab
                        .saturating_mul(2)
                        .min(FRAME_SLAB_MAX_RETAIN)
                        .max(needed)
                } else if needed > WS_FRAME_SLAB_MIN {
                    needed
                        .saturating_mul(4)
                        .min(FRAME_SLAB_MAX_RETAIN)
                        .max(needed)
                } else {
                    WS_FRAME_SLAB_MIN
                };
                self.buf.reserve(target);
                let cap = self.buf.capacity().min(FRAME_SLAB_MAX_RETAIN);
                #[allow(clippy::cast_possible_truncation)]
                {
                    self.slab_cap = cap as u32;
                }
            }
            ReservePolicy::StreamAmortized { frames_emitted } => {
                if !(empty && self.buf.try_reclaim(needed)) {
                    let reserve = if frames_emitted >= 2 {
                        needed.max(STREAM_SLAB_MIN)
                    } else {
                        needed
                    };
                    self.buf.reserve(reserve);
                }
            }
        }
    }
}

/// Explicit chunk-encoding state for [`FrameBuf::write_json_frame`].
enum JsonEncodeState {
    /// Before the first JSON chunk arrives.
    Initial,
    /// First JSON chunk was `< SINGLE_CHUNK_LIMIT`; `prefix` + chunk 0 are
    /// buffered in `frame_buf.buf` without calling `json_size_hint()`.
    SmallFirstChunk,
    /// `json_size_hint()` has been consulted and `frame_buf.buf` is sized for
    /// this frame.
    SlabSized,
    /// Frame exceeded [`FRAME_SLAB_MAX_RETAIN`]; streaming into a one-shot
    /// `Vec<u8>` without touching the reusable slab.
    Overflow(Vec<u8>),
}

#[deny(clippy::wildcard_enum_match_arm)]
fn push_json_frame_chunk(
    state: &mut JsonEncodeState,
    frame_buf: &mut FrameBuf,
    policy: ReservePolicy,
    prefix: &[u8],
    suffix: &[u8],
    response: &artemis_server::Response,
    chunk: &[u8],
) {
    let overhead = prefix.len() + suffix.len();
    match state {
        JsonEncodeState::Initial => {
            if chunk.len() < SINGLE_CHUNK_LIMIT {
                let exact = overhead + chunk.len();
                if exact > FRAME_SLAB_MAX_RETAIN {
                    let mut vec = Vec::with_capacity(exact);
                    vec.extend_from_slice(prefix);
                    vec.extend_from_slice(chunk);
                    *state = JsonEncodeState::Overflow(vec);
                    return;
                }
                frame_buf.reserve_for(exact, policy);
                frame_buf.buf.extend_from_slice(prefix);
                frame_buf.buf.extend_from_slice(chunk);
                *state = JsonEncodeState::SmallFirstChunk;
                return;
            }
            let est = overhead + response.json_size_hint().max(chunk.len());
            if est > FRAME_SLAB_MAX_RETAIN {
                let mut vec = Vec::with_capacity(est);
                vec.extend_from_slice(prefix);
                vec.extend_from_slice(chunk);
                *state = JsonEncodeState::Overflow(vec);
                return;
            }
            frame_buf.reserve_for(est, policy);
            frame_buf.buf.extend_from_slice(prefix);
            frame_buf.buf.extend_from_slice(chunk);
            *state = JsonEncodeState::SlabSized;
        }
        JsonEncodeState::SmallFirstChunk => {
            let est = overhead + response.json_size_hint();
            let needed = est.max(frame_buf.buf.len() + chunk.len() + suffix.len());
            if needed > FRAME_SLAB_MAX_RETAIN {
                let mut vec = Vec::with_capacity(needed);
                vec.extend_from_slice(&frame_buf.buf);
                frame_buf.buf.clear();
                vec.extend_from_slice(chunk);
                *state = JsonEncodeState::Overflow(vec);
                return;
            }
            if frame_buf.buf.capacity() < needed {
                frame_buf.buf.reserve(needed - frame_buf.buf.len());
                #[cfg(feature = "ws")]
                if matches!(policy, ReservePolicy::WsAmortized) {
                    let cap = frame_buf.buf.capacity().min(FRAME_SLAB_MAX_RETAIN);
                    #[allow(clippy::cast_possible_truncation)]
                    {
                        frame_buf.slab_cap = cap as u32;
                    }
                }
            }
            frame_buf.buf.extend_from_slice(chunk);
            *state = JsonEncodeState::SlabSized;
        }
        JsonEncodeState::SlabSized => {
            frame_buf.buf.extend_from_slice(chunk);
        }
        JsonEncodeState::Overflow(vec) => {
            vec.extend_from_slice(chunk);
        }
    }
}

/// Cold one-shot overflow path for frames whose upfront estimate exceeds
/// [`FRAME_SLAB_MAX_RETAIN`], keeping any existing bounded slab untouched.
#[cfg(any(feature = "ws", test))]
#[cold]
fn write_frame_overflow(
    guard: FrameWriteGuard<'_>,
    prev_stage: Stage,
    record_hint: bool,
    needed: usize,
    write: impl FnOnce(&mut BytesMut),
) -> Bytes {
    let mut overflow = BytesMut::with_capacity(needed);
    write(&mut overflow);
    let frame = overflow.split().freeze();
    if record_hint {
        guard.frame_buf.record_hint(frame.len());
    }
    let retained = prev_stage == Stage::Ready;
    guard.commit(retained);
    frame
}

/// RAII guard for an in-progress frame write on [`FrameBuf`].
///
/// On normal completion [`FrameWriteGuard::commit`] transitions the buffer and
/// forgets the guard so `Drop` never runs on the hot path. On panic unwind,
/// `Drop` always clears any partial bytes from `buf` (`buf.len() == 0`), drops
/// the slab if it grew past [`FRAME_SLAB_MAX_RETAIN`], and transitions the
/// buffer cleanly out of [`Stage::Writing`].
struct FrameWriteGuard<'a> {
    frame_buf: &'a mut FrameBuf,
    prev_stage: Stage,
}

impl FrameWriteGuard<'_> {
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn commit(self, retained: bool) {
        let (next, action) = self.frame_buf.stage.on(Event::Commit { retained });
        self.frame_buf.stage = next;
        match action {
            Action::KeepSlab => {
                debug_assert!(self.frame_buf.buf.is_empty());
            }
            Action::DropSlab => {
                self.frame_buf.buf = BytesMut::new();
                self.frame_buf.slab_cap = 0;
            }
            #[cfg(feature = "ws")]
            Action::Reclaim => unreachable!("unexpected action {action:?} on Commit"),
            Action::Reserve | Action::Release | Action::Noop => {
                unreachable!("unexpected action {action:?} on Commit")
            }
        }
        std::mem::forget(self);
    }
}

impl Drop for FrameWriteGuard<'_> {
    #[cold]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn drop(&mut self) {
        let oversized = self.frame_buf.is_oversized();
        self.frame_buf.buf.clear();
        let has_slab = self.prev_stage == Stage::Ready
            || self.frame_buf.buf.capacity() > 0
            || self.frame_buf.slab_cap > 0;
        let retained = has_slab && !oversized;
        let (next, action) = self.frame_buf.stage.on(Event::Abort { retained });
        self.frame_buf.stage = next;
        match action {
            Action::KeepSlab => {
                debug_assert!(self.frame_buf.buf.is_empty());
            }
            Action::DropSlab => {
                self.frame_buf.buf = BytesMut::new();
                self.frame_buf.slab_cap = 0;
            }
            #[cfg(feature = "ws")]
            Action::Reclaim => unreachable!("unexpected action {action:?} on Abort"),
            Action::Reserve | Action::Release | Action::Noop => {
                unreachable!("unexpected action {action:?} on Abort")
            }
        }
    }
}

/// Poll an HTTP streaming transport's [`ResponseStream`], catching any panic
/// and turning it into a terminal `Internal server error` payload after
/// dropping the panicked stream in isolation.
pub(crate) fn poll_response_isolated(
    stream: &mut ResponseStream,
    cx: &mut Context<'_>,
) -> Poll<Option<GraphQLResponseBody>> {
    if stream.is_finished() {
        return Poll::Ready(None);
    }
    if let Ok(poll) =
        std::panic::catch_unwind(AssertUnwindSafe(|| Pin::new(&mut *stream).poll_next(cx)))
    {
        return poll;
    }
    let old = std::mem::replace(stream, ResponseStream::finished());
    let _ = std::panic::catch_unwind(AssertUnwindSafe(move || drop(old)));
    Poll::Ready(Some(GraphQLResponseBody::from_errors(vec![
        GraphQLError::new("Internal server error"),
    ])))
}

/// Encode one HTTP streaming frame (`prefix + response JSON + suffix`) into
/// `frame_buf`, catching any mid-serialization panic (e.g. a user
/// `TypedObject::to_value_object()`) symmetrically with
/// [`poll_response_isolated`]: finishes `stream` and emits a clean terminal
/// `Internal server error` frame into the already-cleaned framing buffer.
pub(crate) fn encode_frame_isolated(
    stream: &mut ResponseStream,
    frame_buf: &mut FrameBuf,
    emitted: &mut u8,
    prefix: &[u8],
    response: &GraphQLResponseBody,
    suffix: &[u8],
) -> Bytes {
    if let Ok(frame) = std::panic::catch_unwind(AssertUnwindSafe(|| {
        encode_frame(frame_buf, emitted, prefix, response, suffix)
    })) {
        return frame;
    }
    let old = std::mem::replace(stream, ResponseStream::finished());
    let _ = std::panic::catch_unwind(AssertUnwindSafe(move || drop(old)));
    let err = GraphQLResponseBody::from_errors(vec![GraphQLError::new("Internal server error")]);
    encode_frame(frame_buf, emitted, prefix, &err, suffix)
}

/// Write one HTTP streaming frame (`prefix + response JSON + suffix`) into
/// `frame_buf` and count it in `emitted`, which drives the slab reservation.
/// Consecutive frames share one slab allocation until it is full.
pub(crate) fn encode_frame(
    frame_buf: &mut FrameBuf,
    emitted: &mut u8,
    prefix: &[u8],
    response: &GraphQLResponseBody,
    suffix: &[u8],
) -> Bytes {
    let policy = ReservePolicy::StreamAmortized {
        frames_emitted: *emitted,
    };
    let frame = frame_buf.write_json_frame(policy, prefix, response, suffix);
    *emitted = emitted.saturating_add(1);
    frame
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;

    #[test]
    fn guard_clears_dirty_bytes_and_drops_oversized_slab_on_panic() {
        let mut fb = FrameBuf::new();
        assert_eq!(fb.stage(), Stage::Empty);

        // Panic during small write leaves buffer empty and bounded.
        let res = catch_unwind(AssertUnwindSafe(|| {
            fb.write_frame(
                ReservePolicy::StreamAmortized { frames_emitted: 0 },
                true,
                |_| 64,
                |buf| {
                    buf.extend_from_slice(b"partial-frame-prefix");
                    panic!("mid-write panic");
                },
            );
        }));
        assert!(res.is_err());
        assert_eq!(fb.stage(), Stage::Ready);
        assert_eq!(fb.len(), 0);
        assert!(fb.capacity() <= FRAME_SLAB_MAX_RETAIN);

        // Subsequent write gets clean bytes with no leftover prefix.
        let clean = fb.write_frame(
            ReservePolicy::StreamAmortized { frames_emitted: 0 },
            true,
            |_| 16,
            |buf| buf.extend_from_slice(b"clean"),
        );
        assert_eq!(&clean[..], b"clean");
        assert_eq!(fb.len(), 0);

        // Panic after growing past FRAME_SLAB_MAX_RETAIN drops the oversized slab.
        let res = catch_unwind(AssertUnwindSafe(|| {
            fb.write_frame(
                ReservePolicy::StreamAmortized { frames_emitted: 0 },
                true,
                |_| 128,
                |buf| {
                    buf.reserve(FRAME_SLAB_MAX_RETAIN + 8192);
                    buf.extend_from_slice(b"oversized-partial");
                    panic!("oversized panic");
                },
            );
        }));
        assert!(res.is_err());
        assert_eq!(fb.stage(), Stage::Empty);
        assert_eq!(fb.len(), 0);
        assert_eq!(fb.capacity(), 0);
        assert_eq!(fb.slab_cap(), 0);
    }

    #[test]
    fn oversized_commit_drops_slab_and_clamps_hint() {
        let mut fb = FrameBuf::new();
        // Underestimated estimate forces `buf` to grow past FRAME_SLAB_MAX_RETAIN.
        let frame = fb.write_frame(
            ReservePolicy::StreamAmortized { frames_emitted: 0 },
            true,
            |_| 64,
            |buf| {
                buf.extend_from_slice(&vec![b'x'; FRAME_SLAB_MAX_RETAIN + 4096]);
            },
        );
        assert_eq!(frame.len(), FRAME_SLAB_MAX_RETAIN + 4096);
        assert_eq!(fb.stage(), Stage::Empty);
        assert_eq!(fb.len(), 0);
        assert_eq!(fb.capacity(), 0);
        assert_eq!(fb.slab_cap(), 0);
        assert_eq!(fb.hint() as usize, FRAME_SLAB_MAX_RETAIN);

        // Release transitions to Released and is idempotent.
        fb.release();
        assert_eq!(fb.stage(), Stage::Released);
        assert_eq!(fb.capacity(), 0);
        assert_eq!(fb.hint(), 0);
        assert_eq!(fb.slab_cap(), 0);
        fb.release();
        assert_eq!(fb.stage(), Stage::Released);
    }

    #[test]
    fn reserve_for_checks_spare_capacity_not_total_capacity() {
        let mut fb = FrameBuf::new();
        fb.buf = BytesMut::with_capacity(64);
        // 40 bytes already present: total capacity is 64 (>= 40) but spare
        // capacity is only 24 (< 40). `reserve_for(40, ...)` must still grow
        // the buffer to provide >= 40 bytes of spare capacity while keeping
        // the existing bytes intact.
        fb.buf.extend_from_slice(&[b'a'; 40]);
        assert!(fb.buf.capacity() >= 40);
        assert!(fb.buf.capacity() - fb.buf.len() < 40);
        fb.reserve_for(40, ReservePolicy::StreamAmortized { frames_emitted: 0 });
        assert!(fb.buf.capacity() - fb.buf.len() >= 40);
        assert_eq!(&fb.buf[..], &[b'a'; 40]);
    }

    #[test]
    fn large_frame_followed_by_tiny_frames_does_not_pin_64k_slab_per_frame() {
        use artemis_core::Value;
        use artemis_server::Response;

        let mut fb = FrameBuf::new();
        let big = Response::new(
            Some(Value::object([(
                "blob",
                Value::from("x".repeat(FRAME_SLAB_MAX_RETAIN - 32)),
            )])),
            Vec::new(),
        );
        let small = Response::new(Some(Value::object([("n", Value::from(1))])), Vec::new());

        let kept_big = fb.write_json_frame(
            ReservePolicy::StreamAmortized { frames_emitted: 2 },
            b"P:",
            &big,
            b"\n",
        );
        assert!(kept_big.len() > 60_000);

        // Keep every subsequent tiny frame in flight: after one 4 KiB slab is
        // allocated, all tiny frames must pack contiguously into it instead of
        // allocating a fresh 64 KiB slab per frame.
        let first_tiny = fb.write_json_frame(
            ReservePolicy::StreamAmortized { frames_emitted: 3 },
            b"P:",
            &small,
            b"\n",
        );
        assert_eq!(&first_tiny[..], b"P:{\"data\":{\"n\":1}}\n");
        assert_eq!(fb.hint() as usize, first_tiny.len());
        assert!(first_tiny.len() + fb.capacity() <= STREAM_SLAB_MIN + 256);

        let mut prev_end = first_tiny.as_ptr().wrapping_add(first_tiny.len());
        let mut kept = vec![kept_big, first_tiny];
        for _ in 0..32 {
            let f = fb.write_json_frame(
                ReservePolicy::StreamAmortized { frames_emitted: 4 },
                b"P:",
                &small,
                b"\n",
            );
            assert_eq!(f.as_ptr(), prev_end, "tiny frames must pack in one slab");
            prev_end = f.as_ptr().wrapping_add(f.len());
            kept.push(f);
        }
        assert_eq!(kept.len(), 34);
    }

    #[test]
    fn tiny_initial_frame_followed_by_oversized_frame_preserves_slab() {
        use artemis_core::Value;
        use artemis_server::Response;

        let mut fb = FrameBuf::new();
        let small = Response::new(Some(Value::object([("n", Value::from(1))])), Vec::new());
        let huge = Response::new(
            Some(Value::object([(
                "blob",
                Value::from("z".repeat(FRAME_SLAB_MAX_RETAIN + 16_384)),
            )])),
            Vec::new(),
        );

        let f0 = fb.write_json_frame(
            ReservePolicy::StreamAmortized { frames_emitted: 2 },
            b"P:",
            &small,
            b"\n",
        );
        let cap_before = fb.capacity();
        assert_eq!(fb.stage(), Stage::Ready);
        assert!(cap_before >= STREAM_SLAB_MIN - f0.len());

        // Oversized payload must route to one-shot overflow without touching
        // or destroying the existing bounded slab.
        let f_huge = fb.write_json_frame(
            ReservePolicy::StreamAmortized { frames_emitted: 3 },
            b"P:",
            &huge,
            b"\n",
        );
        assert!(f_huge.len() > FRAME_SLAB_MAX_RETAIN);
        assert!(f_huge.starts_with(b"P:{\"data\":{\"blob\":\"zzz"));
        assert!(f_huge.ends_with(b"zzz\"}}\n"));
        assert_eq!(fb.stage(), Stage::Ready);
        assert_eq!(fb.capacity(), cap_before);

        // Next small frame packs right after `f0` in the untouched slab.
        let f2 = fb.write_json_frame(
            ReservePolicy::StreamAmortized { frames_emitted: 4 },
            b"P:",
            &small,
            b"\n",
        );
        assert_eq!(f2.as_ptr(), f0.as_ptr().wrapping_add(f0.len()));
        drop((f0, f_huge, f2));
    }
}
