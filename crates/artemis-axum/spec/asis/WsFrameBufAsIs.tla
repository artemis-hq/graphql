---------------------------- MODULE WsFrameBufAsIs ---------------------------
\* As-is model of the per-connection / per-body framing slab buffers across
\* `crates/artemis-axum`:
\*   - WebSocket (`transport = "ws"`):
\*       `Connection::{frame_buf, frame_hint, frame_slab_cap}`
\*         (`src/ws/connection.rs:683-689`),
\*       `poll_op_parts` `catch_unwind` (`src/ws/connection.rs:243-264`),
\*       `poll_op_inner` (`src/ws/connection.rs:266-304`),
\*       `OperationFrames::{next_into, complete_into}` & `reserve_slab`
\*         (`src/ws/message.rs:476-559`),
\*       `poll_write` batch rewind (`src/ws/connection.rs:1023-1031`),
\*       `teardown_state` (`src/ws/connection.rs:811-821`).
\*   - SSE (`transport = "sse"`):
\*       `EventStreamBody::{buf, frame_hint, stage, stream}` (`src/sse.rs:168-178`),
\*       `next_event_into` (`src/sse.rs:139-157`),
\*       `on` / `poll_response` / `poll_frame` (`src/sse.rs:180-261`).
\*   - Multipart (`transport = "multipart"`):
\*       `MultipartBody::{buf, frame_hint, parts_emitted, stage, stream}`
\*         (`src/multipart.rs:163-170`),
\*       `part_into` (`src/multipart.rs:136-161`),
\*       `on` / `poll_payload` / `poll_frame` (`src/multipart.rs:172-241`).
\*
\* Models the code EXACTLY as it is today (no fixes):
\*   1. WS: `poll_op_inner` calls `frames.next_into` inside `poll_op_parts`'s
\*      `catch_unwind`. A panic in `write_json_bytes` (e.g. a user
\*      `TypedObject::to_value_object()`) unwinds after writing `next_head`
\*      (and any flushed chunks) into `frame_buf`, drops the panicked op, and
\*      keeps the connection open with `bufLen > 0`. The next surviving op's
\*      `next_into` / `complete_into` appends onto those leftover bytes and
\*      emits a corrupted cross-operation JSON frame (`NoCorruptedFrame`,
\*      `IdleBufIsEmpty`).
\*   2. WS / SSE / Multipart: `frame_hint` (and WS `frame_slab_cap`) grow
\*      monotonically without bound (`HintBounded`, `SlabCapBounded`), oversized
\*      slabs are retained (`IdleSlabBounded`), WS `teardown_state` never
\*      releases `frame_buf` (`TeardownReleasesBuf`), and `reserve_slab` /
\*      `part_into` check total `buf.capacity() >= needed` rather than spare
\*      capacity (`ReserveChecksSpareCap`).
\*   3. SSE / Multipart: `poll_response` / `poll_payload` catch panics in
\*      `stream.poll_next`, but `next_event_into` / `part_into` run
\*      `write_json_bytes` outside `catch_unwind` and with no unwind guard,
\*      so a serialization panic escapes uncaught (`SerPanicContained`), leaves
\*      `buf` dirty (`IdleBufIsEmpty`), and fails to terminate the stream.
EXTENDS Naturals

CONSTANTS MaxFrames

VARIABLES
    transport,        \* "ws" | "sse" | "multipart"
    connPhase,        \* "open" | "closing" | "closed"
    streamAlive,      \* active ops (ws) or response stream not finished (sse/multipart)
    opPhase,          \* "idle" | "writing"
    activeOp,         \* "none" | "op1" | "op2"
    bufLen,           \* 0..2: unsplit byte count in frame_buf / buf
    bufCap,           \* "zero" | "small" | "oversized"
    bufSpareOk,       \* whether spare capacity >= needed held after reserve
    frameOversized,   \* whether the frame currently being written is > 64 KiB
    frameHint,        \* "zero" | "small" | "oversized"
    slabCap,          \* "zero" | "small" | "oversized" (WS frame_slab_cap)
    dirtyPrefix,      \* current write started with leftover bytes (bufLen > 0)
    corruptedFrame,   \* any emitted frame contained leftover bytes from prior panic
    uncaughtSerPanic, \* serialization panic escaped poll_frame (sse/multipart)
    framesEmitted,    \* 0..MaxFrames (model-only bound)
    panicsSeen        \* 0..1 (model-only bound)

vars == <<transport, connPhase, streamAlive, opPhase, activeOp, bufLen, bufCap,
          bufSpareOk, frameOversized, frameHint, slabCap, dirtyPrefix,
          corruptedFrame, uncaughtSerPanic, framesEmitted, panicsSeen>>

TypeOK ==
    /\ transport \in {"ws", "sse", "multipart"}
    /\ connPhase \in {"open", "closing", "closed"}
    /\ streamAlive \in BOOLEAN
    /\ opPhase \in {"idle", "writing"}
    /\ activeOp \in {"none", "op1", "op2"}
    /\ bufLen \in 0..2
    /\ bufCap \in {"zero", "small", "oversized"}
    /\ bufSpareOk \in BOOLEAN
    /\ frameOversized \in BOOLEAN
    /\ frameHint \in {"zero", "small", "oversized"}
    /\ slabCap \in {"zero", "small", "oversized"}
    /\ dirtyPrefix \in BOOLEAN
    /\ corruptedFrame \in BOOLEAN
    /\ uncaughtSerPanic \in BOOLEAN
    /\ framesEmitted \in 0..MaxFrames
    /\ panicsSeen \in 0..1

Init ==
    /\ transport \in {"ws", "sse", "multipart"}
    /\ connPhase = "open"
    /\ streamAlive = TRUE
    /\ opPhase = "idle"
    /\ activeOp = "none"
    /\ bufLen = 0
    /\ bufCap = "zero"
    /\ bufSpareOk = TRUE
    /\ frameOversized = FALSE
    /\ frameHint = "zero"
    /\ slabCap = "zero"
    /\ dirtyPrefix = FALSE
    /\ corruptedFrame = FALSE
    /\ uncaughtSerPanic = FALSE
    /\ framesEmitted = 0
    /\ panicsSeen = 0

\* Begin framing a response/complete frame:
\* - WS `next_into` (`src/ws/message.rs:476-490`) / `complete_into` (`src/ws/message.rs:517-522`)
\* - SSE `next_event_into` (`src/sse.rs:139-150`)
\* - Multipart `part_into` (`src/multipart.rs:136-155`)
StartWrite ==
    /\ connPhase = "open"
    /\ streamAlive
    /\ opPhase = "idle"
    /\ framesEmitted < MaxFrames
    /\ \E op \in {"op1", "op2"} :
       /\ IF transport = "ws"
          THEN (panicsSeen = 0 /\ op = "op1") \/ (panicsSeen = 1 /\ op = "op2")
          ELSE op = "op1"
       /\ \E oversized \in {FALSE, TRUE} :
          /\ activeOp' = op
          /\ opPhase' = "writing"
          /\ frameOversized' = oversized
          /\ dirtyPrefix' = (bufLen > 0)
          /\ bufLen' = IF bufLen < 2 THEN bufLen + 1 ELSE 2
          /\ bufCap' = IF (frameHint = "zero" /\ oversized) \/ frameHint = "oversized"
                       THEN "oversized"
                       ELSE IF bufCap = "zero" THEN "small"
                       ELSE bufCap
          \* `reserve_slab` (`ws/message.rs:531`) and `part_into` (`multipart.rs:147`)
          \* check `buf.capacity() >= needed` (total capacity, assuming `len == 0`).
          /\ bufSpareOk' = IF (frameHint = "zero" /\ oversized) \/ frameHint = "oversized"
                           THEN TRUE
                           ELSE ~(transport \in {"ws", "multipart"} /\ bufCap = "small" /\ bufLen > 0)
          /\ slabCap' = IF transport = "ws" /\ ((frameHint = "zero" /\ oversized) \/ frameHint = "oversized")
                        THEN "oversized"
                        ELSE IF transport = "ws" /\ bufCap = "zero"
                        THEN "small"
                        ELSE slabCap
    /\ UNCHANGED <<transport, connPhase, streamAlive, frameHint,
                   corruptedFrame, uncaughtSerPanic, framesEmitted, panicsSeen>>

\* `response.write_json_bytes(|chunk| buf.extend_from_slice(chunk))`
\* (`src/ws/message.rs:491`, `src/sse.rs:151`, `src/multipart.rs:156`).
\* If the payload exceeds the initial estimate / hint, `extend_from_slice`
\* grows `buf` (possibly past `LARGE_FRAME_SLAB_MAX`).
WriteJsonChunk ==
    /\ opPhase = "writing"
    /\ bufLen = 1
    /\ bufLen' = 2
    /\ bufCap' = IF frameOversized THEN "oversized" ELSE bufCap
    /\ UNCHANGED <<transport, connPhase, streamAlive, opPhase, activeOp,
                   bufSpareOk, frameOversized, frameHint, slabCap, dirtyPrefix,
                   corruptedFrame, uncaughtSerPanic, framesEmitted, panicsSeen>>

\* Mid-serialization panic inside `write_json_bytes` (e.g., user `TypedObject`):
\* - WS (`src/ws/connection.rs:251-263`): caught by `poll_op_parts`; drops panicked op,
\*   connection stays open with dirty `frame_buf` (`bufLen > 0`).
\* - SSE (`src/sse.rs:188,246`) & Multipart (`src/multipart.rs:179,236`): NOT inside
\*   `catch_unwind`; unwinds out of `poll_frame`, leaving `buf` dirty and `stream` alive.
SerializePanic ==
    /\ opPhase = "writing"
    /\ panicsSeen < 1
    /\ panicsSeen' = panicsSeen + 1
    /\ opPhase' = "idle"
    /\ activeOp' = "none"
    /\ dirtyPrefix' = FALSE
    /\ frameOversized' = FALSE
    /\ bufSpareOk' = TRUE
    /\ uncaughtSerPanic' = IF transport \in {"sse", "multipart"} THEN TRUE ELSE uncaughtSerPanic
    \* As-is: no unwind guard on `buf`, so `bufLen`, `bufCap`, `frameHint`, `slabCap`
    \* remain untouched, and in SSE/Multipart `streamAlive` remains TRUE.
    /\ UNCHANGED <<transport, connPhase, streamAlive, bufLen, bufCap,
                   frameHint, slabCap, corruptedFrame, framesEmitted>>

\* Normal end of framing: `buf.split().freeze()` and `*frame_hint = (*frame_hint).max(len)`
\* (`src/ws/message.rs:493-496`, `src/sse.rs:153-156`, `src/multipart.rs:157-160`).
FinishWrite ==
    /\ opPhase = "writing"
    /\ corruptedFrame' = (corruptedFrame \/ dirtyPrefix)
    /\ bufLen' = 0
    /\ bufSpareOk' = TRUE
    \* `frame_hint` grows monotonically without cap.
    /\ frameHint' = IF frameOversized \/ frameHint = "oversized" THEN "oversized"
                    ELSE "small"
    \* If `frameOversized`, `buf` grew to an oversized slab and `split()` leaves
    \* remaining capacity of that oversized slab attached to `buf`.
    /\ bufCap' = IF frameOversized THEN "oversized" ELSE bufCap
    /\ opPhase' = "idle"
    /\ activeOp' = "none"
    /\ dirtyPrefix' = FALSE
    /\ frameOversized' = FALSE
    /\ framesEmitted' = framesEmitted + 1
    /\ UNCHANGED <<transport, connPhase, streamAlive, slabCap,
                   uncaughtSerPanic, panicsSeen>>

\* WS `poll_write` batch rewind (`src/ws/connection.rs:1023-1031`):
\* reclaims `frame_slab_cap`, retaining oversized slabs if `frame_slab_cap` grew.
WsBatchRewind ==
    /\ transport = "ws"
    /\ connPhase = "open"
    /\ opPhase = "idle"
    /\ slabCap /= "zero"
    /\ bufCap /= slabCap
    /\ bufCap' = slabCap
    /\ UNCHANGED <<transport, connPhase, streamAlive, opPhase, activeOp, bufLen,
                   bufSpareOk, frameOversized, frameHint, slabCap, dirtyPrefix,
                   corruptedFrame, uncaughtSerPanic, framesEmitted, panicsSeen>>

\* Connection / body teardown:
\* - WS `teardown_state` (`src/ws/connection.rs:811-821`): clears ops/shutdown,
\*   but NEVER releases `frame_buf`, `frame_hint`, or `frame_slab_cap`.
\* - SSE `Write::Complete` (`src/sse.rs:190-196`) & Multipart `Write::Close`
\*   (`src/multipart.rs:186-191`): drops `buf` (`self.buf = BytesMut::new()`).
Teardown ==
    /\ connPhase = "open"
    /\ opPhase = "idle"
    /\ IF transport = "ws" THEN
           /\ connPhase' = "closing"
           /\ streamAlive' = FALSE
           /\ UNCHANGED <<bufLen, bufCap, slabCap>>
       ELSE
           /\ connPhase' = "closed"
           /\ streamAlive' = FALSE
           /\ bufLen' = 0
           /\ bufCap' = "zero"
           /\ UNCHANGED slabCap
    /\ UNCHANGED <<transport, opPhase, activeOp, bufSpareOk, frameOversized,
                   frameHint, dirtyPrefix, corruptedFrame, uncaughtSerPanic,
                   framesEmitted, panicsSeen>>

\* WS `Closing` -> `Closed` (`src/ws/connection.rs:804-807`).
WsCloseDone ==
    /\ transport = "ws"
    /\ connPhase = "closing"
    /\ connPhase' = "closed"
    /\ UNCHANGED <<transport, streamAlive, opPhase, activeOp, bufLen, bufCap,
                   bufSpareOk, frameOversized, frameHint, slabCap, dirtyPrefix,
                   corruptedFrame, uncaughtSerPanic, framesEmitted, panicsSeen>>

Steps == StartWrite \/ WriteJsonChunk \/ SerializePanic \/ FinishWrite
         \/ WsBatchRewind \/ Teardown \/ WsCloseDone

Terminated == (connPhase = "closed" /\ opPhase = "idle") /\ UNCHANGED vars

Next == Steps \/ Terminated
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Intended safety invariants (all violated by the as-is code)

\* No emitted frame ever contains leftover bytes from a previous aborted write.
NoCorruptedFrame == ~corruptedFrame

\* Between framing calls, the buffer is always empty (`len() == 0`).
IdleBufIsEmpty == (opPhase = "idle") => bufLen = 0

\* Between framing calls, the buffer never retains an oversized slab (> 64 KiB).
IdleSlabBounded == (opPhase = "idle") => bufCap /= "oversized"

\* `frame_hint` never grows past the retention cap.
HintBounded == frameHint /= "oversized"

\* WS `frame_slab_cap` never grows past the retention cap.
SlabCapBounded == slabCap /= "oversized"

\* Teardown releases the framing buffer and resets slab capacity.
TeardownReleasesBuf ==
    (connPhase \in {"closing", "closed"}) => (bufCap = "zero" /\ bufLen = 0 /\ slabCap = "zero")

\* Mid-serialization panics are caught symmetrically with stream poll panics.
SerPanicContained == ~uncaughtSerPanic

\* Slab reservation verifies spare capacity (`capacity - len`), not total capacity.
ReserveChecksSpareCap == (opPhase = "writing") => bufSpareOk
=============================================================================
