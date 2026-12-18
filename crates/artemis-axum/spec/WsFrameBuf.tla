------------------------------ MODULE WsFrameBuf -----------------------------
\* Fixed model of the explicit `FrameBuf` state machine
\* (`crates/artemis-axum/src/frame_buf.rs`), shared by:
\*   - WebSocket (`transport = "ws"`): `Connection::frame_buf`,
\*     `OperationFrames::{next_into, complete_into}`, `poll_op_parts`,
\*     `poll_write` (`frame_buf.rewind()`), `teardown_state` (`frame_buf.release()`).
\*   - SSE (`transport = "sse"`): `EventStreamBody::{frame_buf, encode_next}`,
\*     `next_event_into`, `on` (`Write::Complete` -> `frame_buf.release()`).
\*   - Multipart (`transport = "multipart"`):
\*     `MultipartBody::{frame_buf, encode_part}`, `part_into`,
\*     `on` (`Write::Close` -> `frame_buf.release()`).
\*
\* Explicit transition table (`frame_buf::transition(Stage, Event)`), pinned
\* exhaustively on all 4 x 7 pairs by
\* `frame_buf::tests::transition_table_agrees_with_model_on_every_pair`:
\*   Empty    --BeginWrite-->             Writing   (Reserve)
\*   Empty    --Rewind-->                 Empty     (Noop)
\*   Empty    --Release-->                Released  (Release)
\*   Ready    --BeginWrite-->             Writing   (Reserve)
\*   Ready    --Rewind-->                 Ready     (Reclaim)
\*   Ready    --Release-->                Released  (Release)
\*   Writing  --Commit(retained=TRUE)-->  Ready     (KeepSlab)
\*   Writing  --Commit(retained=FALSE)--> Empty     (DropSlab)
\*   Writing  --Abort(retained=TRUE)-->   Ready     (KeepSlab)
\*   Writing  --Abort(retained=FALSE)-->  Empty     (DropSlab)
\*   Released --Rewind-->                 Released  (Noop)
\*   Released --Release-->                Released  (Noop)
\*
\* Compare against `asis/WsFrameBufAsIs.tla` (which violates all 8 safety
\* invariants).
EXTENDS Naturals

CONSTANTS MaxFrames

VARIABLES
    transport,        \* "ws" | "sse" | "multipart"
    connPhase,        \* "open" | "closing" | "closed"
    streamAlive,      \* live ops (ws) or unfinished response stream (sse/multipart)
    stage,            \* "empty" | "ready" | "writing" | "released" (explicit FrameBuf::Stage)
    prevStage,        \* "empty" | "ready" saved on BeginWrite for FrameWriteGuard
    activeOp,         \* "none" | "op1" | "op2"
    usingOverflow,    \* TRUE when upfront needed > FRAME_SLAB_MAX_RETAIN uses one-shot BytesMut
    bufLen,           \* 0..2: unsplit byte count sitting in `frame_buf.buf`
    bufCap,           \* "zero" | "small" | "oversized"
    bufSpareOk,       \* spare capacity (`capacity - len`) >= needed held on reserve
    frameOversized,   \* current frame > FRAME_SLAB_MAX_RETAIN
    frameHint,        \* "zero" | "small" | "oversized" (clamped <= FRAME_SLAB_MAX_RETAIN)
    slabCap,          \* "zero" | "small" | "oversized" (WS slab_cap, clamped <= FRAME_SLAB_MAX_RETAIN)
    dirtyPrefix,      \* current write started with leftover bytes (`bufLen > 0`)
    corruptedFrame,   \* any emitted frame contained leftover bytes from a prior panic
    uncaughtSerPanic, \* serialization panic escaped poll_frame (always FALSE when fixed)
    errorEmitted,     \* SSE/Multipart emitted clean terminal error frame after caught ser panic
    rewoundInReady,   \* WS batch Rewind fired in Ready (for probe)
    overflowKeptReady,\* upfront overflow preserved an existing Ready slab (for probe)
    underestDropped,  \* underestimated oversized frame dropped slab on Commit(FALSE) (for probe)
    oversizedPanicked,\* panic after oversized slab growth cleaned to Empty (for probe)
    framesEmitted,    \* 0..MaxFrames (model-only bound)
    panicsSeen        \* 0..1 (model-only bound)

vars == <<transport, connPhase, streamAlive, stage, prevStage, activeOp,
          usingOverflow, bufLen, bufCap, bufSpareOk, frameOversized,
          frameHint, slabCap, dirtyPrefix, corruptedFrame, uncaughtSerPanic,
          errorEmitted, rewoundInReady, overflowKeptReady, underestDropped,
          oversizedPanicked, framesEmitted, panicsSeen>>

TypeOK ==
    /\ transport \in {"ws", "sse", "multipart"}
    /\ connPhase \in {"open", "closing", "closed"}
    /\ streamAlive \in BOOLEAN
    /\ stage \in {"empty", "ready", "writing", "released"}
    /\ prevStage \in {"empty", "ready"}
    /\ activeOp \in {"none", "op1", "op2"}
    /\ usingOverflow \in BOOLEAN
    /\ bufLen \in 0..2
    /\ bufCap \in {"zero", "small", "oversized"}
    /\ bufSpareOk \in BOOLEAN
    /\ frameOversized \in BOOLEAN
    /\ frameHint \in {"zero", "small", "oversized"}
    /\ slabCap \in {"zero", "small", "oversized"}
    /\ dirtyPrefix \in BOOLEAN
    /\ corruptedFrame \in BOOLEAN
    /\ uncaughtSerPanic \in BOOLEAN
    /\ errorEmitted \in BOOLEAN
    /\ rewoundInReady \in BOOLEAN
    /\ overflowKeptReady \in BOOLEAN
    /\ underestDropped \in BOOLEAN
    /\ oversizedPanicked \in BOOLEAN
    /\ framesEmitted \in 0..MaxFrames
    /\ panicsSeen \in 0..1

Init ==
    /\ transport \in {"ws", "sse", "multipart"}
    /\ connPhase = "open"
    /\ streamAlive = TRUE
    /\ stage = "empty"
    /\ prevStage = "empty"
    /\ activeOp = "none"
    /\ usingOverflow = FALSE
    /\ bufLen = 0
    /\ bufCap = "zero"
    /\ bufSpareOk = TRUE
    /\ frameOversized = FALSE
    /\ frameHint = "zero"
    /\ slabCap = "zero"
    /\ dirtyPrefix = FALSE
    /\ corruptedFrame = FALSE
    /\ uncaughtSerPanic = FALSE
    /\ errorEmitted = FALSE
    /\ rewoundInReady = FALSE
    /\ overflowKeptReady = FALSE
    /\ underestDropped = FALSE
    /\ oversizedPanicked = FALSE
    /\ framesEmitted = 0
    /\ panicsSeen = 0

\* `FrameBuf::write_frame` entry (`frame_buf.rs`):
\* `Empty | Ready --BeginWrite--> Writing (Reserve)`.
\* - If `needed > FRAME_SLAB_MAX_RETAIN` upfront (when `frameHint = "zero"` and
\*   `json_size_hint()` reports oversized), encodes into a one-shot `BytesMut`,
\*   leaving `self.buf` untouched (`usingOverflow = TRUE`).
\* - Otherwise reserves spare capacity (`capacity - len >= needed`) up to
\*   `FRAME_SLAB_MAX_RETAIN` and writes the frame header.
BeginWrite ==
    /\ connPhase = "open"
    /\ streamAlive
    /\ stage \in {"empty", "ready"}
    /\ framesEmitted < MaxFrames
    /\ \E op \in {"op1", "op2"} :
       /\ IF transport = "ws"
          THEN (panicsSeen = 0 /\ op = "op1") \/ (panicsSeen = 1 /\ op = "op2")
          ELSE op = "op1"
       /\ \E oversized \in {FALSE, TRUE} :
          \E upfrontOverflow \in (IF oversized THEN {FALSE, TRUE} ELSE {FALSE}) :
          /\ prevStage' = stage
          /\ stage' = "writing"
          /\ activeOp' = op
          /\ frameOversized' = oversized
          /\ usingOverflow' = upfrontOverflow
          /\ dirtyPrefix' = IF upfrontOverflow THEN FALSE ELSE (bufLen > 0)
          \* `reserve_for` checks spare capacity (`capacity - len >= needed`).
          /\ bufSpareOk' = TRUE
          /\ IF upfrontOverflow THEN
                 \* One-shot overflow buffer: `self.buf` and `self.slab_cap` untouched.
                 /\ UNCHANGED <<bufLen, bufCap, slabCap>>
             ELSE
                 /\ bufLen' = 1
                 /\ bufCap' = IF bufCap = "zero" THEN "small" ELSE bufCap
                 /\ slabCap' = IF transport = "ws" /\ bufCap = "zero" THEN "small" ELSE slabCap
    /\ UNCHANGED <<transport, connPhase, streamAlive, frameHint, corruptedFrame,
                   uncaughtSerPanic, errorEmitted, rewoundInReady,
                   overflowKeptReady, underestDropped, oversizedPanicked,
                   framesEmitted, panicsSeen>>

\* `response.write_json_bytes(|chunk| buf.extend_from_slice(chunk))`:
\* if an underestimated frame grows past `FRAME_SLAB_MAX_RETAIN`, `bufCap`
\* transiently becomes `"oversized"` while in `Writing`.
WriteJsonChunk ==
    /\ stage = "writing"
    /\ ~usingOverflow
    /\ bufLen = 1
    /\ bufLen' = 2
    /\ bufCap' = IF frameOversized THEN "oversized" ELSE bufCap
    /\ UNCHANGED <<transport, connPhase, streamAlive, stage, prevStage,
                   activeOp, usingOverflow, bufSpareOk, frameOversized,
                   frameHint, slabCap, dirtyPrefix, corruptedFrame,
                   uncaughtSerPanic, errorEmitted, rewoundInReady,
                   overflowKeptReady, underestDropped, oversizedPanicked,
                   framesEmitted, panicsSeen>>

\* Mid-serialization panic inside `write_json_bytes` (or `json_size_hint`):
\* 1. `FrameWriteGuard::drop` clears `buf` (`bufLen' = 0`), checks if oversized
\*    (`bufCap = "oversized"` or `slabCap = "oversized"`), and executes
\*    `Writing --Abort(retained)--> Ready (KeepSlab) | Empty (DropSlab)`.
\* 2. Transport catch_unwind handles it cleanly:
\*    - WS (`poll_op_parts`): drops `op1`, emits `frames.error`, keeps `connPhase = "open"`.
\*    - SSE (`encode_next`) & Multipart (`encode_part`): catches panic, finishes
\*      `stream` (`streamAlive' = FALSE`), and emits a clean terminal
\*      `Internal server error` frame into the already-cleaned `FrameBuf`.
SerializePanic ==
    /\ stage = "writing"
    /\ panicsSeen < 1
    /\ panicsSeen' = panicsSeen + 1
    /\ activeOp' = "none"
    /\ dirtyPrefix' = FALSE
    /\ frameOversized' = FALSE
    /\ usingOverflow' = FALSE
    /\ bufLen' = 0
    /\ IF bufCap = "oversized" THEN
           \* `Abort(retained=FALSE)` -> `Empty` (`DropSlab`).
           /\ stage' = "empty"
           /\ bufCap' = "zero"
           /\ slabCap' = "zero"
           /\ oversizedPanicked' = TRUE
       ELSE IF prevStage = "ready" \/ bufCap = "small" \/ slabCap = "small" THEN
           \* `Abort(retained=TRUE)` -> `Ready` (`KeepSlab`).
           /\ stage' = "ready"
           /\ bufCap' = "small"
           /\ UNCHANGED <<slabCap, oversizedPanicked>>
       ELSE
           /\ stage' = "empty"
           /\ bufCap' = "zero"
           /\ slabCap' = "zero"
           /\ UNCHANGED oversizedPanicked
    /\ IF transport \in {"sse", "multipart"} THEN
           \* Caught symmetrically with `poll_response`/`poll_payload`:
           \* finishes stream and writes clean terminal error frame.
           /\ streamAlive' = FALSE
           /\ errorEmitted' = TRUE
           /\ UNCHANGED <<framesEmitted, frameHint>>
       ELSE
           /\ UNCHANGED <<streamAlive, errorEmitted, framesEmitted, frameHint>>
    /\ UNCHANGED <<transport, connPhase, prevStage, bufSpareOk,
                   corruptedFrame, uncaughtSerPanic, rewoundInReady,
                   overflowKeptReady, underestDropped>>

\* Normal completion (`FrameWriteGuard::commit`):
\* - `buf.split().freeze()` empties `buf` (`bufLen' = 0`).
\* - `record_hint` clamps `frameHint` to `FRAME_SLAB_MAX_RETAIN` ("small").
\* - If `usingOverflow`: retains prior slab iff `prevStage = "ready"`.
\* - Else if `grew_oversized` (`bufCap = "oversized"`): `Commit(FALSE)` -> `Empty` (`DropSlab`).
\* - Else: `Commit(TRUE)` -> `Ready` (`KeepSlab`).
CommitWrite ==
    /\ stage = "writing"
    /\ corruptedFrame' = (corruptedFrame \/ dirtyPrefix)
    /\ bufLen' = 0
    /\ frameHint' = "small"
    /\ activeOp' = "none"
    /\ dirtyPrefix' = FALSE
    /\ frameOversized' = FALSE
    /\ usingOverflow' = FALSE
    /\ framesEmitted' = framesEmitted + 1
    /\ IF usingOverflow THEN
           /\ IF prevStage = "ready" THEN
                  /\ stage' = "ready"
                  /\ overflowKeptReady' = TRUE
                  /\ UNCHANGED <<bufCap, slabCap, underestDropped>>
              ELSE
                  /\ stage' = "empty"
                  /\ bufCap' = "zero"
                  /\ slabCap' = "zero"
                  /\ UNCHANGED <<overflowKeptReady, underestDropped>>
       ELSE IF bufCap = "oversized" \/ frameOversized THEN
           \* Underestimated oversized frame: `Commit(retained=FALSE)` -> `Empty` (`DropSlab`).
           /\ stage' = "empty"
           /\ bufCap' = "zero"
           /\ slabCap' = "zero"
           /\ underestDropped' = TRUE
           /\ UNCHANGED overflowKeptReady
       ELSE
           \* Bounded frame: `Commit(retained=TRUE)` -> `Ready` (`KeepSlab`).
           /\ stage' = "ready"
           /\ bufCap' = "small"
           /\ UNCHANGED <<slabCap, overflowKeptReady, underestDropped>>
    /\ UNCHANGED <<transport, connPhase, streamAlive, prevStage, bufSpareOk,
                   uncaughtSerPanic, errorEmitted, rewoundInReady,
                   oversizedPanicked, panicsSeen>>

\* WS `poll_write` batch rewind (`frame_buf.rewind()`):
\* `Empty --Rewind--> Empty (Noop)`, `Ready --Rewind--> Ready (Reclaim)`.
WsBatchRewind ==
    /\ transport = "ws"
    /\ connPhase = "open"
    /\ stage \in {"empty", "ready"}
    /\ ~rewoundInReady
    /\ stage = "ready"
    /\ rewoundInReady' = TRUE
    /\ UNCHANGED <<transport, connPhase, streamAlive, stage, prevStage,
                   activeOp, usingOverflow, bufLen, bufCap, bufSpareOk,
                   frameOversized, frameHint, slabCap, dirtyPrefix,
                   corruptedFrame, uncaughtSerPanic, errorEmitted,
                   overflowKeptReady, underestDropped, oversizedPanicked,
                   framesEmitted, panicsSeen>>

\* Connection / body teardown (`frame_buf.release()`):
\* `Empty | Ready --Release--> Released (Release)`.
Teardown ==
    /\ connPhase = "open"
    /\ stage \in {"empty", "ready"}
    /\ stage' = "released"
    /\ streamAlive' = FALSE
    /\ bufLen' = 0
    /\ bufCap' = "zero"
    /\ slabCap' = "zero"
    /\ frameHint' = "zero"
    /\ connPhase' = IF transport = "ws" THEN "closing" ELSE "closed"
    /\ UNCHANGED <<transport, prevStage, activeOp, usingOverflow, bufSpareOk,
                   frameOversized, dirtyPrefix, corruptedFrame,
                   uncaughtSerPanic, errorEmitted, rewoundInReady,
                   overflowKeptReady, underestDropped, oversizedPanicked,
                   framesEmitted, panicsSeen>>

\* WS `Closing` -> `Closed` calls `teardown_state` (`Released --Release--> Released (Noop)`).
WsCloseDone ==
    /\ transport = "ws"
    /\ connPhase = "closing"
    /\ stage = "released"
    /\ connPhase' = "closed"
    /\ UNCHANGED <<transport, streamAlive, stage, prevStage, activeOp,
                   usingOverflow, bufLen, bufCap, bufSpareOk, frameOversized,
                   frameHint, slabCap, dirtyPrefix, corruptedFrame,
                   uncaughtSerPanic, errorEmitted, rewoundInReady,
                   overflowKeptReady, underestDropped, oversizedPanicked,
                   framesEmitted, panicsSeen>>

Steps == BeginWrite \/ WriteJsonChunk \/ SerializePanic \/ CommitWrite
         \/ WsBatchRewind \/ Teardown \/ WsCloseDone

Terminated == (connPhase = "closed" /\ stage = "released") /\ UNCHANGED vars

Next == Steps \/ Terminated
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Safety invariants (all 8 from WsFrameBufAsIs plus explicit stage consistency)

NoCorruptedFrame == ~corruptedFrame
IdleBufIsEmpty == (stage /= "writing") => bufLen = 0
IdleSlabBounded == (stage /= "writing") => bufCap /= "oversized"
HintBounded == frameHint /= "oversized"
SlabCapBounded == slabCap /= "oversized"
TeardownReleasesBuf ==
    (connPhase \in {"closing", "closed"}) =>
        (stage = "released" /\ bufCap = "zero" /\ bufLen = 0 /\ slabCap = "zero" /\ frameHint = "zero")
SerPanicContained == ~uncaughtSerPanic
ReserveChecksSpareCap == (stage = "writing") => bufSpareOk

StageMatchesBuffer ==
    /\ (stage = "empty")    => (bufLen = 0 /\ bufCap = "zero" /\ slabCap = "zero")
    /\ (stage = "ready")    => (bufLen = 0 /\ bufCap = "small")
    /\ (stage = "released") => (bufLen = 0 /\ bufCap = "zero" /\ slabCap = "zero" /\ frameHint = "zero")

-----------------------------------------------------------------------------
\* Reachability probes (most specific to least specific; each must be REACHABLE)

ProbeWsPanicThenCleanOp2 ==
    ~(transport = "ws" /\ panicsSeen = 1 /\ framesEmitted = 1 /\ ~corruptedFrame /\ stage = "ready")
ProbeWsOversizedPanicDropped ==
    ~(transport = "ws" /\ oversizedPanicked /\ stage = "empty" /\ bufCap = "zero" /\ slabCap = "zero")
ProbeWsTeardownReleased ==
    ~(transport = "ws" /\ connPhase = "closed" /\ stage = "released")
ProbeSseSerPanicCleanEnd ==
    ~(transport = "sse" /\ errorEmitted /\ connPhase = "closed" /\ stage = "released" /\ ~corruptedFrame)
ProbeMultipartSerPanicCleanEnd ==
    ~(transport = "multipart" /\ errorEmitted /\ connPhase = "closed" /\ stage = "released" /\ ~corruptedFrame)
ProbeUpfrontOverflowKeepsReady == ~overflowKeptReady
ProbeUnderestimatedOversizedDropped == ~underestDropped
ProbeRewindInReady == ~rewoundInReady
ProbeStageWriting == stage /= "writing"
ProbeStageReady == stage /= "ready"
ProbeStageReleased == stage /= "released"
ProbeStageEmptyAfterUse == ~(stage = "empty" /\ (underestDropped \/ oversizedPanicked))
=============================================================================
