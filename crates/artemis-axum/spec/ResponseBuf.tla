---------------------------- MODULE ResponseBuf ------------------------------
\* Model of the thread-local `RESPONSE_BUF: RefCell<Option<BytesMut>>` slab
\* inside `encode_response_bytes` (`crates/artemis-axum/src/response.rs:104-184`).
\*
\* Models sequential responses encoded on one worker thread (plus re-entrant
\* fallback), including:
\* - Single-chunk slab encoding (`chunk.len() < SINGLE_CHUNK_LIMIT`)
\* - Multi-chunk slab encoding, including growth past `RESPONSE_SLAB_MAX_RETAIN`
\*   when `json_size_hint()` underestimates
\* - Chunk-0 overflow (`est > RESPONSE_SLAB_MAX_RETAIN`) and chunk-1 overflow
\*   (`needed > RESPONSE_SLAB_MAX_RETAIN`, copying `buf` into `Vec`)
\* - Mid-serialization panic (e.g. a user `TypedObject::to_value_object()`
\*   panicking after `JsonSink` already flushed >= 1 chunk into `RESPONSE_BUF`),
\*   caught by `catch_unwind` or `tower_http::catch_panic::CatchPanicLayer`
\*
\* As-is (`Fixed = FALSE`, `asis/ResponseBufAsIs.cfg`):
\* `encode_response_bytes` relies solely on `buf.split()` at the end of the
\* function and never clears `RESPONSE_BUF` on unwind or before writing.
\* If `write_json_bytes` panics after chunk 0:
\* - `RefMut` drops without poisoning and leaves partial JSON bytes in `buf`
\*   (`IdleSlabIsEmpty` violated) and any > 64 KiB capacity retained in TLS
\*   (`IdleSlabBounded` violated).
\* - Every subsequent response on that thread prepends the leftover partial
\*   bytes (`NoCorruptedOutput` violated), both on the slab path and on the
\*   chunk-1 overflow path!
\*
\* Fixed (`Fixed = TRUE`, `ResponseBuf.cfg`):
\* An explicit `SlabGuard` RAII guard wraps `&mut BytesMut` and in `Drop`
\* (running on both normal return and panic unwind) calls `buf.clear()` and
\* resets `*buf = BytesMut::new()` whenever `buf.capacity() > RESPONSE_SLAB_MAX_RETAIN`.
EXTENDS Naturals

CONSTANTS Fixed, MaxCalls

VARIABLES
    slabState,        \* "uninit" | "ready"
    slabLen,          \* 0..2: abstract unsplit byte count sitting in RESPONSE_BUF
    slabCap,          \* "zero" | "small" | "oversized"
    borrowed,         \* RefCell borrow active
    callPhase,        \* "idle" | "writing"
    usingOverflow,    \* overflow: Option<Vec<u8>> is Some
    currentChunks,    \* 0..2: chunks emitted in current call
    dirtyPrefix,      \* current call's output has leftover bytes from a prior panic
    corruptedOutput,  \* any completed encode returned corrupted bytes
    reentrantUsed,    \* re-entrant fallback was exercised (for probe)
    panicsSeen,       \* 0..1 (model-only bound: at most 1 panic)
    callsDone         \* 0..MaxCalls (model-only bound)

vars == <<slabState, slabLen, slabCap, borrowed, callPhase, usingOverflow,
          currentChunks, dirtyPrefix, corruptedOutput, reentrantUsed,
          panicsSeen, callsDone>>

TypeOK ==
    /\ slabState \in {"uninit", "ready"}
    /\ slabLen \in 0..2
    /\ slabCap \in {"zero", "small", "oversized"}
    /\ borrowed \in BOOLEAN
    /\ callPhase \in {"idle", "writing"}
    /\ usingOverflow \in BOOLEAN
    /\ currentChunks \in 0..2
    /\ dirtyPrefix \in BOOLEAN
    /\ corruptedOutput \in BOOLEAN
    /\ reentrantUsed \in BOOLEAN
    /\ panicsSeen \in 0..1
    /\ callsDone \in 0..MaxCalls

Init ==
    /\ slabState = "uninit"
    /\ slabLen = 0
    /\ slabCap = "zero"
    /\ borrowed = FALSE
    /\ callPhase = "idle"
    /\ usingOverflow = FALSE
    /\ currentChunks = 0
    /\ dirtyPrefix = FALSE
    /\ corruptedOutput = FALSE
    /\ reentrantUsed = FALSE
    /\ panicsSeen = 0
    /\ callsDone = 0

\* Begin `encode_response_bytes` (`response.rs:119-129`).
StartEncode ==
    /\ callPhase = "idle"
    /\ callsDone < MaxCalls
    /\ borrowed' = TRUE
    /\ slabState' = "ready"
    /\ callPhase' = "writing"
    /\ usingOverflow' = FALSE
    /\ currentChunks' = 0
    \* If leftover bytes remain in `RESPONSE_BUF`, any write that reads/splits `buf`
    \* will prepend them!
    /\ dirtyPrefix' = (slabLen > 0)
    /\ UNCHANGED <<slabLen, slabCap, corruptedOutput, reentrantUsed, panicsSeen, callsDone>>

\* Re-entrant call while `RESPONSE_BUF` is borrowed (`response.rs:121-123`):
\* falls back to `encode_response_owned`, leaving the thread-local slab untouched.
ReentrantFallback ==
    /\ callPhase = "writing"
    /\ borrowed
    /\ ~reentrantUsed
    /\ reentrantUsed' = TRUE
    /\ UNCHANGED <<slabState, slabLen, slabCap, borrowed, callPhase, usingOverflow,
                   currentChunks, dirtyPrefix, corruptedOutput, panicsSeen, callsDone>>

\* Chunk 0 takes the chunk-0 overflow fast path (`est > RESPONSE_SLAB_MAX_RETAIN`,
\* `response.rs:145-150`): writes only to `overflow` Vec, never touches `buf`.
WriteChunk0Overflow ==
    /\ callPhase = "writing"
    /\ currentChunks = 0
    /\ ~usingOverflow
    /\ usingOverflow' = TRUE
    /\ currentChunks' = 1
    /\ dirtyPrefix' = FALSE
    /\ UNCHANGED <<slabState, slabLen, slabCap, borrowed, callPhase,
                   corruptedOutput, reentrantUsed, panicsSeen, callsDone>>

\* Chunk 0 or subsequent chunk writes into the `BytesMut` slab
\* (`response.rs:135-143, 151-155, 168-173`).
\* On chunk >= 1, `buf` may grow past `RESPONSE_SLAB_MAX_RETAIN` if
\* `json_size_hint()` underestimated (`newCap = "oversized"`).
WriteChunkSlab ==
    /\ callPhase = "writing"
    /\ ~usingOverflow
    /\ currentChunks < 2
    /\ \E growOversized \in (IF currentChunks >= 1 THEN {FALSE, TRUE} ELSE {FALSE}) :
         /\ slabLen' = IF slabLen < 2 THEN slabLen + 1 ELSE 2
         /\ slabCap' = IF growOversized THEN "oversized"
                       ELSE IF slabCap = "zero" THEN "small"
                       ELSE slabCap
    /\ currentChunks' = currentChunks + 1
    /\ UNCHANGED <<slabState, borrowed, callPhase, usingOverflow, dirtyPrefix,
                   corruptedOutput, reentrantUsed, panicsSeen, callsDone>>

\* Chunk 1 triggers overflow (`needed > RESPONSE_SLAB_MAX_RETAIN`,
\* `response.rs:157-167`): copies `buf` into `overflow` Vec and clears `buf`.
\* Note: if `dirtyPrefix` was TRUE, `vec.extend_from_slice(buf)` copies the
\* leftover garbage bytes into `overflow`!
WriteChunk1Overflow ==
    /\ callPhase = "writing"
    /\ ~usingOverflow
    /\ currentChunks = 1
    /\ usingOverflow' = TRUE
    /\ slabLen' = 0
    /\ currentChunks' = 2
    /\ UNCHANGED <<slabState, slabCap, borrowed, callPhase, dirtyPrefix,
                   corruptedOutput, reentrantUsed, panicsSeen, callsDone>>

\* Subsequent chunk appended to `overflow` (`response.rs:131-134`).
WriteMoreOverflow ==
    /\ callPhase = "writing"
    /\ usingOverflow
    /\ currentChunks < 2
    /\ currentChunks' = currentChunks + 1
    /\ UNCHANGED <<slabState, slabLen, slabCap, borrowed, callPhase, usingOverflow,
                   dirtyPrefix, corruptedOutput, reentrantUsed, panicsSeen, callsDone>>

\* Mid-serialization panic inside `write_json_bytes` (e.g., `TypedObject`
\* panics after chunk 0 was flushed), caught by `catch_unwind` on this thread.
PanicMidWrite ==
    /\ callPhase = "writing"
    /\ currentChunks >= 1
    /\ panicsSeen < 1
    /\ panicsSeen' = panicsSeen + 1
    /\ borrowed' = FALSE
    /\ callPhase' = "idle"
    /\ usingOverflow' = FALSE
    /\ currentChunks' = 0
    /\ dirtyPrefix' = FALSE
    /\ IF Fixed THEN
           \* `SlabGuard::drop` clears `buf` and releases any > 64 KiB slab.
           /\ slabLen' = 0
           /\ slabCap' = IF slabCap = "oversized" THEN "zero" ELSE slabCap
       ELSE
           \* As-is: `RefMut` drops without clearing `buf` or shrinking capacity!
           UNCHANGED <<slabLen, slabCap>>
    /\ UNCHANGED <<slabState, corruptedOutput, reentrantUsed, callsDone>>

\* Normal completion of `encode_response_bytes` (`response.rs:175-183`).
FinishEncode ==
    /\ callPhase = "writing"
    /\ currentChunks >= 1
    /\ corruptedOutput' = (corruptedOutput \/ dirtyPrefix)
    /\ IF usingOverflow THEN
           /\ IF Fixed THEN
                  /\ slabLen' = 0
                  /\ slabCap' = IF slabCap = "oversized" THEN "zero" ELSE slabCap
              ELSE
                  UNCHANGED <<slabLen, slabCap>>
       ELSE
           /\ slabLen' = 0
           /\ slabCap' = IF slabCap = "oversized" THEN "zero" ELSE slabCap
    /\ borrowed' = FALSE
    /\ callPhase' = "idle"
    /\ usingOverflow' = FALSE
    /\ currentChunks' = 0
    /\ dirtyPrefix' = FALSE
    /\ callsDone' = callsDone + 1
    /\ UNCHANGED <<slabState, reentrantUsed, panicsSeen>>

Steps == StartEncode \/ ReentrantFallback \/ WriteChunk0Overflow \/ WriteChunkSlab
         \/ WriteChunk1Overflow \/ WriteMoreOverflow \/ PanicMidWrite \/ FinishEncode
Terminated == (callPhase = "idle" /\ callsDone = MaxCalls) /\ UNCHANGED vars

Next == Steps \/ Terminated
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Invariants

\* No response ever contains leftover bytes from a previous aborted/panicked encode.
NoCorruptedOutput == ~corruptedOutput

\* Between calls, `RESPONSE_BUF` always has `len() == 0`.
IdleSlabIsEmpty == (callPhase = "idle") => slabLen = 0

\* Between calls, `RESPONSE_BUF` never retains an allocation > `RESPONSE_SLAB_MAX_RETAIN`.
IdleSlabBounded == (callPhase = "idle") => slabCap /= "oversized"

\* `RefCell` borrow flag matches the active writing phase.
BorrowedIffWriting == borrowed <=> (callPhase = "writing")

-----------------------------------------------------------------------------
\* Probes (each must be REACHABLE)

ProbeNormalEncode == ~(callPhase = "idle" /\ callsDone = 1 /\ panicsSeen = 0 /\ slabCap = "small")
ProbePanicThenCleanEncode == ~(callPhase = "idle" /\ panicsSeen = 1 /\ callsDone = 1 /\ ~corruptedOutput)
ProbeOversizedPanicCleaned == ~(callPhase = "idle" /\ panicsSeen = 1 /\ slabCap = "zero")
ProbeChunk0Overflow == ~(callPhase = "writing" /\ usingOverflow /\ currentChunks = 1)
ProbeChunk1Overflow == ~(callPhase = "writing" /\ usingOverflow /\ currentChunks = 2)
ProbeReentrantFallback == ~reentrantUsed
=============================================================================
