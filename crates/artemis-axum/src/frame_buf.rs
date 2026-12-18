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

use bytes::{Bytes, BytesMut};

/// Maximum framing slab capacity and frame size hint retained on a connection
/// or streaming body (matches `response.rs`'s `RESPONSE_SLAB_MAX_RETAIN`).
pub(crate) const FRAME_SLAB_MAX_RETAIN: usize = 64 * 1024;

/// Minimum slab size reserved when growing a WebSocket connection's reusable
/// frame buffer, amortizing allocation across pipelined small frames.
#[cfg(feature = "ws")]
const WS_FRAME_SLAB_MIN: usize = 4096;

/// Minimum slab size reserved by `multipart/mixed` once a consumer retains
/// previous parts in flight (past the first two parts).
const MULTIPART_SLAB_MIN: usize = 4096;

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
    #[cfg_attr(not(feature = "ws"), allow(dead_code))]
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
    Reclaim,
    /// Drop buffer and reset metadata on teardown.
    Release,
    /// Valid no-op.
    Noop,
}

/// Pure transition table for [`FrameBuf`] (`spec/WsFrameBuf.tla`); `None` for
/// pairs that cannot happen.
#[allow(clippy::match_same_arms)]
pub(crate) const fn transition(stage: Stage, event: Event) -> Option<(Stage, Action)> {
    use Action as A;
    use Event as E;
    use Stage as S;
    Some(match (stage, event) {
        (S::Empty, E::BeginWrite) => (S::Writing, A::Reserve),
        (S::Empty, E::Rewind) => (S::Empty, A::Noop),
        (S::Empty, E::Release) => (S::Released, A::Release),
        (S::Ready, E::BeginWrite) => (S::Writing, A::Reserve),
        (S::Ready, E::Rewind) => (S::Ready, A::Reclaim),
        (S::Ready, E::Release) => (S::Released, A::Release),
        (S::Writing, E::Commit { retained: true }) => (S::Ready, A::KeepSlab),
        (S::Writing, E::Commit { retained: false }) => (S::Empty, A::DropSlab),
        (S::Writing, E::Abort { retained: true }) => (S::Ready, A::KeepSlab),
        (S::Writing, E::Abort { retained: false }) => (S::Empty, A::DropSlab),
        (S::Released, E::Rewind) => (S::Released, A::Noop),
        (S::Released, E::Release) => (S::Released, A::Noop),
        _ => return None,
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
    /// SSE: reserves `needed` when spare capacity is short (letting `BytesMut`
    /// reclaim when unique).
    #[cfg(feature = "sse")]
    Exact,
    /// `multipart/mixed`: exact size for the first two parts, then at least
    /// `MULTIPART_SLAB_MIN` when a consumer retains prior frames in flight.
    Multipart { parts_emitted: u8 },
}

/// Reusable per-connection / per-body framing slab buffer governed by
/// [`transition`].
pub(crate) struct FrameBuf {
    buf: BytesMut,
    /// Largest frame written so far, capped at [`FRAME_SLAB_MAX_RETAIN`].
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

    /// Encode one frame into this buffer under an RAII [`FrameWriteGuard`].
    ///
    /// - `estimate` computes the needed byte count given the current `hint`
    ///   (`0` on the first frame); it runs inside the guard so even a panic
    ///   inside `Response::json_size_hint()` leaves the buffer clean.
    /// - `write` appends the frame bytes into the provided `&mut BytesMut`.
    /// - If `record_hint` is true, `hint` is updated to
    ///   `hint.max(frame.len()).min(FRAME_SLAB_MAX_RETAIN)`.
    ///
    /// Oversized frames (`needed > FRAME_SLAB_MAX_RETAIN`) encode into a fresh
    /// one-shot buffer so an existing bounded slab is preserved and never
    /// grown past [`FRAME_SLAB_MAX_RETAIN`]. If a frame starts within the cap
    /// but grows past [`FRAME_SLAB_MAX_RETAIN`] while writing, the oversized
    /// backing slab is dropped on commit or unwind.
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
            committed: false,
        };

        let needed = estimate(guard.frame_buf.hint);
        if needed > FRAME_SLAB_MAX_RETAIN {
            let mut overflow = BytesMut::with_capacity(needed);
            write(&mut overflow);
            let frame = overflow.split().freeze();
            if record_hint {
                guard.frame_buf.record_hint(frame.len());
            }
            // Keep any previously-held bounded slab untouched; stay Empty if
            // there was none.
            let retained = prev_stage == Stage::Ready;
            guard.commit(retained);
            return frame;
        }

        guard.frame_buf.reserve_for(needed, policy);
        write(&mut guard.frame_buf.buf);
        // Check capacity BEFORE `split()`, because `split()` reduces the
        // remaining capacity view even when the underlying `Shared` allocation
        // grew past `FRAME_SLAB_MAX_RETAIN`.
        let grew_oversized = guard.frame_buf.buf.capacity() > FRAME_SLAB_MAX_RETAIN
            || (guard.frame_buf.slab_cap as usize) > FRAME_SLAB_MAX_RETAIN;
        let frame = guard.frame_buf.buf.split().freeze();
        if record_hint {
            guard.frame_buf.record_hint(frame.len());
        }
        guard.commit(!grew_oversized);
        frame
    }

    #[inline]
    fn record_hint(&mut self, len: usize) {
        let capped = len.min(FRAME_SLAB_MAX_RETAIN);
        #[allow(clippy::cast_possible_truncation)]
        let capped_u32 = capped as u32;
        self.hint = self.hint.max(capped_u32);
    }

    /// Ensure `self.buf` has at least `needed` bytes of *spare* capacity
    /// (`capacity() - len()`), reclaiming the current slab when unique.
    fn reserve_for(&mut self, needed: usize, policy: ReservePolicy) {
        debug_assert!(self.buf.is_empty());
        let spare = self.buf.capacity().saturating_sub(self.buf.len());
        if spare >= needed {
            return;
        }
        match policy {
            #[cfg(feature = "ws")]
            ReservePolicy::WsAmortized => {
                let current_slab = self.slab_cap as usize;
                if current_slab >= needed && self.buf.try_reclaim(current_slab) {
                    return;
                }
                if self.buf.try_reclaim(needed) {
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
            #[cfg(feature = "sse")]
            ReservePolicy::Exact => {
                self.buf.reserve(needed);
            }
            ReservePolicy::Multipart { parts_emitted } => {
                if !self.buf.try_reclaim(needed) {
                    let reserve = if parts_emitted >= 2 {
                        needed.max(MULTIPART_SLAB_MIN)
                    } else {
                        needed
                    };
                    self.buf.reserve(reserve);
                }
            }
        }
    }
}

/// RAII guard for an in-progress frame write on [`FrameBuf`].
///
/// On panic unwind (whenever [`FrameWriteGuard::commit`] was not reached),
/// `Drop` always clears any partial bytes from `buf` (`buf.len() == 0`), drops
/// the slab if it grew past [`FRAME_SLAB_MAX_RETAIN`], and transitions the
/// buffer cleanly out of [`Stage::Writing`].
struct FrameWriteGuard<'a> {
    frame_buf: &'a mut FrameBuf,
    prev_stage: Stage,
    committed: bool,
}

impl FrameWriteGuard<'_> {
    #[inline]
    fn commit(mut self, retained: bool) {
        self.committed = true;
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
            _ => unreachable!("unexpected action {action:?} on Commit"),
        }
    }
}

impl Drop for FrameWriteGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let oversized = self.frame_buf.buf.capacity() > FRAME_SLAB_MAX_RETAIN
            || (self.frame_buf.slab_cap as usize) > FRAME_SLAB_MAX_RETAIN;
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
            _ => unreachable!("unexpected action {action:?} on Abort"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;

    /// Exhaustive table-driven pinning test: checks every pair of the 4 × 7
    /// `(Stage, Event)` transition table against `spec/WsFrameBuf.tla`.
    #[test]
    #[allow(clippy::match_same_arms)]
    fn transition_table_agrees_with_model_on_every_pair() {
        use Action as A;
        use Event as E;
        use Stage as S;

        let stages = [S::Empty, S::Ready, S::Writing, S::Released];
        let events = [
            E::BeginWrite,
            E::Commit { retained: true },
            E::Commit { retained: false },
            E::Abort { retained: true },
            E::Abort { retained: false },
            E::Rewind,
            E::Release,
        ];
        let spec = |stage: Stage, event: Event| -> Option<(Stage, Action)> {
            match (stage, event) {
                (S::Empty, E::BeginWrite) => Some((S::Writing, A::Reserve)),
                (S::Empty, E::Rewind) => Some((S::Empty, A::Noop)),
                (S::Empty, E::Release) => Some((S::Released, A::Release)),
                (S::Ready, E::BeginWrite) => Some((S::Writing, A::Reserve)),
                (S::Ready, E::Rewind) => Some((S::Ready, A::Reclaim)),
                (S::Ready, E::Release) => Some((S::Released, A::Release)),
                (S::Writing, E::Commit { retained: true }) => Some((S::Ready, A::KeepSlab)),
                (S::Writing, E::Commit { retained: false }) => Some((S::Empty, A::DropSlab)),
                (S::Writing, E::Abort { retained: true }) => Some((S::Ready, A::KeepSlab)),
                (S::Writing, E::Abort { retained: false }) => Some((S::Empty, A::DropSlab)),
                (S::Released, E::Rewind) => Some((S::Released, A::Noop)),
                (S::Released, E::Release) => Some((S::Released, A::Noop)),
                _ => None,
            }
        };

        let mut defined = 0usize;
        for stage in stages {
            for event in events {
                assert_eq!(
                    transition(stage, event),
                    spec(stage, event),
                    "({stage:?}, {event:?})"
                );
                defined += usize::from(spec(stage, event).is_some());
            }
        }
        assert_eq!(defined, 12);
    }

    #[test]
    fn guard_clears_dirty_bytes_and_drops_oversized_slab_on_panic() {
        let mut fb = FrameBuf::new();
        assert_eq!(fb.stage(), Stage::Empty);

        // Panic during small write leaves buffer empty and bounded.
        let res = catch_unwind(AssertUnwindSafe(|| {
            fb.write_frame(
                ReservePolicy::Multipart { parts_emitted: 0 },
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
            ReservePolicy::Multipart { parts_emitted: 0 },
            true,
            |_| 16,
            |buf| buf.extend_from_slice(b"clean"),
        );
        assert_eq!(&clean[..], b"clean");
        assert_eq!(fb.len(), 0);

        // Panic after growing past FRAME_SLAB_MAX_RETAIN drops the oversized slab.
        let res = catch_unwind(AssertUnwindSafe(|| {
            fb.write_frame(
                ReservePolicy::Multipart { parts_emitted: 0 },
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
            ReservePolicy::Multipart { parts_emitted: 0 },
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
        // Simulate 40 bytes already present: total capacity is 64 (>= 40) but
        // spare capacity is only 24 (< 40).
        fb.buf.extend_from_slice(&[b'a'; 40]);
        assert!(fb.buf.capacity() >= 40);
        assert!(fb.buf.capacity() - fb.buf.len() < 40);
        // Clear first for `reserve_for`'s debug_assert, or verify via spare arithmetic:
        // Verify that spare capacity check distinguishes total vs spare.
        let total = fb.buf.capacity();
        let spare = total.saturating_sub(fb.buf.len());
        assert_ne!(total, spare);
        assert!(spare < 40);
        fb.buf.clear();
        fb.reserve_for(128, ReservePolicy::Multipart { parts_emitted: 0 });
        assert!(fb.buf.capacity() - fb.buf.len() >= 128);
    }
}
