-------------------------- MODULE ChunkedDispatch --------------------------
\* Model of `dispatch_chunked` / `MultiGroupState` / `run_chunk_group` /
\* `poll_group_slots` (crates/artemis-dataloader/src/loader.rs) driven by the
\* explicit `chunk_dispatch_transition` state machine in `src/lifecycle.rs`,
\* together with `DispatchGuard::drop` (`batch_transition`) and
\* `Batch::{init_chunks, resolve_all_ok, resolve_chunk_*, abort_unresolved}`
\* (`src/slot.rs`).
\*
\* `ChunkDispatchNext` and `ChunkDispatchFx` below are the exact table of
\* `chunk_dispatch_transition` on every `(phase, event)` pair.
\*
\* Models two chunk groups (abstracting CHUNK_GROUP_SIZE = 4 to 2 chunks in
\* group 0 and 3 chunks in group 1):
\*   Group 0: chunks 1, 2
\*   Group 1: chunks 3, 4, 5
\*
\* Ownership of the `Unified` prefix buffer (`unified`) moves into the active
\* `run_chunk_group` call while in `Unified` mode and is returned intact on
\* `GroupOutcome::AllOk`. On the first `Err` or `Pending` chunk,
\* `transition_to_chunked` switches `storagePhase` from `Unified` -> `Chunked`,
\* calls `Batch::init_chunks` ONCE, and flushes BOTH `unified` (earlier groups)
\* AND `groupMaps` (`maps[..offset]`) BEFORE publishing the triggering chunk or
\* polling any subsequent chunk.
\*
\* `MultiGroupState` (`mgState \in {"Init", "Polling", "Done"}`) moves out to
\* `Done` via `std::mem::replace` BEFORE polling any group future, so a caught
\* panic during `Init` or `Polling` immediately drops all remaining
\* `pendingGroups` during unwind and leaves `mgState = "Done"`, and any
\* subsequent re-poll in `Done` traps instead of returning `Poll::Ready(())`.
\*
\* Rerun:
\*   node /path/to/fix-implicit-states/scripts/check.mjs crates/artemis-dataloader/spec/ChunkedDispatch.tla
EXTENDS Naturals, FiniteSets

Chunks == 1..5
Group0 == {1, 2}
Group1 == {3, 4, 5}
GroupStart(g) == IF g = 0 THEN 1 ELSE 3
GroupEnd(g)   == IF g = 0 THEN 2 ELSE 5
GroupChunks(g) == IF g = 0 THEN Group0 ELSE Group1

VARIABLES
    \* Explicit storage machine phase (`ChunkDispatchPhase`, src/lifecycle.rs)
    storagePhase,   \* "Unified" | "Chunked" | "Settled"

    \* Explicit multi-group poll driver state (`MultiGroupState`, src/loader.rs)
    mgState,        \* "Init" | "Polling" | "Done"
    enteredPolling, \* model-only ghost flag: TRUE once `mgState` has entered `"Polling"`
    repollTrapped,  \* TRUE after a hostile re-poll in `MultiGroupState::Done` traps

    \* Execution step of dispatch_chunked / poll_group_slots
    step,           \* "launching" | "in_group" | "group_returned" | "polling_pending" | "settled" | "aborted"
    curGroup,       \* 0 | 1
    unified,        \* chunks currently buffered in `ChunkDispatchStorage::Unified { unified }`
    pendingGroups,  \* subset of {0, 1} owned by `MultiGroupState::Polling(pending_groups)` (or local Vec during Init)
    lastReturn,     \* "none" | "AllOk" | "ChunkedDone" | "Pending"
    curChunk,       \* next chunk index inside `poll_group_slots` (1..6)
    groupMaps,      \* chunks buffered in `maps[..offset]` during this poll
    slotPending,    \* chunks whose future returned Poll::Pending
    succeeded,      \* model-only ghost set: chunks whose future returned Ready(Ok)

    \* Batch shared state (`src/slot.rs`)
    fastOutcome,    \* "none" | "ok" | "aborted"
    chunkedInit,    \* batch.chunked.get().is_some()
    initChunkCalls, \* count of batch.init_chunks(...) calls
    chunkOut        \* [c \in Chunks |-> "none" | "ok" | "err" | "aborted"]

vars == <<storagePhase, mgState, enteredPolling, repollTrapped, step, curGroup,
          unified, pendingGroups, lastReturn, curChunk, groupMaps, slotPending,
          succeeded, fastOutcome, chunkedInit, initChunkCalls, chunkOut>>

\* ---- The explicit machine (`chunk_dispatch_transition`, src/lifecycle.rs) ----

ChunkDispatchNext(p, e) ==
    CASE p = "Unified" /\ e = "ChunkOk"                        -> "Unified"
      [] p = "Unified" /\ e \in {"ChunkErr", "ChunkPending"}   -> "Chunked"
      [] p = "Unified" /\ e = "AllGroupsDone"                  -> "Settled"
      [] p = "Chunked" /\ e \in {"ChunkOk", "ChunkErr", "ChunkPending"} -> "Chunked"
      [] p = "Chunked" /\ e = "AllGroupsDone"                  -> "Settled"
      [] OTHER                                                 -> "Settled"

ChunkDispatchFx(p, e) ==
    CASE p = "Unified" /\ e = "ChunkOk"        -> "BufferUnified"
      [] p = "Unified" /\ e = "ChunkErr"       -> "InitFlushAndPublishChunk"
      [] p = "Unified" /\ e = "ChunkPending"   -> "InitAndFlush"
      [] p = "Unified" /\ e = "AllGroupsDone"  -> "PublishAllUnified"
      [] p = "Chunked" /\ e \in {"ChunkOk", "ChunkErr"} -> "PublishChunk"
      [] OTHER                                 -> "Nothing"

Init ==
    /\ storagePhase = "Unified"
    /\ mgState = "Init"
    /\ enteredPolling = FALSE
    /\ repollTrapped = FALSE
    /\ step = "launching"
    /\ curGroup = 0
    /\ unified = {}
    /\ pendingGroups = {}
    /\ lastReturn = "none"
    /\ curChunk = 1
    /\ groupMaps = {}
    /\ slotPending = {}
    /\ succeeded = {}
    /\ fastOutcome = "none"
    /\ chunkedInit = FALSE
    /\ initChunkCalls = 0
    /\ chunkOut = [c \in Chunks |-> "none"]

\* ---- Actions ----

\* dispatch_chunked moves `ChunkDispatchStorage` (including `unified`) into
\* `run_chunk_group` for group `curGroup` (inside `MultiGroupState::Init`).
StartGroup ==
    /\ mgState = "Init"
    /\ step = "launching"
    /\ curGroup \in {0, 1}
    /\ step' = "in_group"
    /\ curChunk' = GroupStart(curGroup)
    /\ groupMaps' = {}
    /\ lastReturn' = "none"
    /\ UNCHANGED <<storagePhase, mgState, enteredPolling, repollTrapped, curGroup,
                   unified, pendingGroups, slotPending, succeeded, fastOutcome,
                   chunkedInit, initChunkCalls, chunkOut>>

\* poll_group_slots: slot returns Poll::Ready(Ok(map)).
PollSlotOk ==
    /\ mgState = "Init"
    /\ step = "in_group"
    /\ curChunk <= GroupEnd(curGroup)
    /\ LET nextPhase == ChunkDispatchNext(storagePhase, "ChunkOk")
           fx        == ChunkDispatchFx(storagePhase, "ChunkOk")
       IN /\ storagePhase' = nextPhase
          /\ succeeded' = succeeded \cup {curChunk}
          /\ curChunk' = curChunk + 1
          /\ IF fx = "BufferUnified"
             THEN /\ groupMaps' = groupMaps \cup {curChunk}
                  /\ UNCHANGED chunkOut
             ELSE /\ fx = "PublishChunk"
                  /\ chunkOut' = [chunkOut EXCEPT ![curChunk] = "ok"]
                  /\ UNCHANGED groupMaps
    /\ UNCHANGED <<mgState, enteredPolling, repollTrapped, step, curGroup, unified,
                   pendingGroups, lastReturn, slotPending, fastOutcome,
                   chunkedInit, initChunkCalls>>

\* poll_group_slots: slot returns Poll::Ready(Err(e)).
\* On Unified -> Chunked (`InitFlushAndPublishChunk`), `transition_to_chunked`
\* initializes `batch.chunked` once, flushes `unified` AND `groupMaps`, and
\* then publishes `curChunk` as "err".
PollSlotErr ==
    /\ mgState = "Init"
    /\ step = "in_group"
    /\ curChunk <= GroupEnd(curGroup)
    /\ LET nextPhase == ChunkDispatchNext(storagePhase, "ChunkErr")
           fx        == ChunkDispatchFx(storagePhase, "ChunkErr")
       IN /\ storagePhase' = nextPhase
          /\ curChunk' = curChunk + 1
          /\ IF fx = "InitFlushAndPublishChunk"
             THEN /\ chunkedInit' = TRUE
                  /\ initChunkCalls' = initChunkCalls + 1
                  /\ chunkOut' = [c \in Chunks |->
                                     IF c \in (unified \cup groupMaps) THEN "ok"
                                     ELSE IF c = curChunk THEN "err"
                                     ELSE chunkOut[c]]
                  /\ unified' = {}
                  /\ groupMaps' = {}
             ELSE /\ fx = "PublishChunk"
                  /\ chunkOut' = [chunkOut EXCEPT ![curChunk] = "err"]
                  /\ UNCHANGED <<chunkedInit, initChunkCalls, unified, groupMaps>>
    /\ UNCHANGED <<mgState, enteredPolling, repollTrapped, step, curGroup, pendingGroups,
                   lastReturn, slotPending, succeeded, fastOutcome>>

\* poll_group_slots: slot returns Poll::Pending.
\* On Unified -> Chunked (`InitAndFlush`), `transition_to_chunked` initializes
\* `batch.chunked` once and flushes BOTH `unified` AND `groupMaps`.
PollSlotPending ==
    /\ mgState = "Init"
    /\ step = "in_group"
    /\ curChunk <= GroupEnd(curGroup)
    /\ LET nextPhase == ChunkDispatchNext(storagePhase, "ChunkPending")
           fx        == ChunkDispatchFx(storagePhase, "ChunkPending")
       IN /\ storagePhase' = nextPhase
          /\ slotPending' = slotPending \cup {curChunk}
          /\ curChunk' = curChunk + 1
          /\ IF fx = "InitAndFlush"
             THEN /\ chunkedInit' = TRUE
                  /\ initChunkCalls' = initChunkCalls + 1
                  /\ chunkOut' = [c \in Chunks |->
                                     IF c \in (unified \cup groupMaps) THEN "ok"
                                     ELSE chunkOut[c]]
                  /\ unified' = {}
                  /\ groupMaps' = {}
             ELSE /\ fx = "Nothing"
                  /\ UNCHANGED <<chunkedInit, initChunkCalls, chunkOut, unified, groupMaps>>
    /\ UNCHANGED <<mgState, enteredPolling, repollTrapped, step, curGroup, pendingGroups,
                   lastReturn, succeeded, fastOutcome>>

\* A chunk future panics inside `fut.as_mut().poll(cx)` during `MultiGroupState::Init`.
\* Because `MultiGroupState::poll_with` replaced `self` with `Done` BEFORE calling
\* `init(cx)`, unwinding drops any already-spawned `pendingGroups` immediately,
\* leaves `mgState = "Done"`, and unwinds to `DispatchGuard::drop` -> `abort_unresolved()`.
PollSlotPanic ==
    /\ mgState = "Init"
    /\ step = "in_group"
    /\ curChunk <= GroupEnd(curGroup)
    /\ storagePhase' = "Settled"
    /\ mgState' = "Done"
    /\ step' = "aborted"
    /\ unified' = {}
    /\ groupMaps' = {}
    /\ slotPending' = {}
    /\ pendingGroups' = {}
    /\ IF chunkedInit
       THEN /\ chunkOut' = [c \in Chunks |-> IF chunkOut[c] = "none" THEN "aborted" ELSE chunkOut[c]]
            /\ UNCHANGED fastOutcome
       ELSE /\ fastOutcome' = "aborted"
            /\ UNCHANGED chunkOut
    /\ UNCHANGED <<enteredPolling, repollTrapped, curGroup, lastReturn, curChunk,
                   succeeded, chunkedInit, initChunkCalls>>

\* End of poll_group_slots loop: returns outcome to dispatch_chunked.
FinishGroupFirstPoll ==
    /\ mgState = "Init"
    /\ step = "in_group"
    /\ curChunk > GroupEnd(curGroup)
    /\ step' = "group_returned"
    /\ lastReturn' = IF (slotPending \cap GroupChunks(curGroup)) # {} THEN "Pending"
                     ELSE IF storagePhase = "Unified" THEN "AllOk"
                     ELSE "ChunkedDone"
    /\ UNCHANGED <<storagePhase, mgState, enteredPolling, repollTrapped, curGroup,
                   unified, pendingGroups, curChunk, groupMaps, slotPending,
                   succeeded, fastOutcome, chunkedInit, initChunkCalls, chunkOut>>

\* dispatch_chunked handles GroupOutcome::AllOk: scatters groupMaps into
\* `unified` and moves to next group, or publishes all unified on last group.
HandleGroupAllOk ==
    /\ mgState = "Init"
    /\ step = "group_returned"
    /\ lastReturn = "AllOk"
    /\ storagePhase = "Unified"
    /\ lastReturn' = "none"
    /\ groupMaps' = {}
    /\ IF curGroup = 0
       THEN /\ unified' = unified \cup groupMaps
            /\ curGroup' = 1
            /\ step' = "launching"
            /\ UNCHANGED <<storagePhase, mgState, fastOutcome>>
       ELSE \* Last group done: apply `chunk_dispatch_transition(Unified, AllGroupsDone)`
            /\ ChunkDispatchFx(storagePhase, "AllGroupsDone") = "PublishAllUnified"
            /\ storagePhase' = ChunkDispatchNext(storagePhase, "AllGroupsDone")
            /\ mgState' = "Done"
            /\ fastOutcome' = "ok"
            /\ unified' = {}
            /\ step' = "settled"
            /\ UNCHANGED curGroup
    /\ UNCHANGED <<enteredPolling, repollTrapped, pendingGroups, curChunk, slotPending,
                   succeeded, chunkedInit, initChunkCalls, chunkOut>>

\* dispatch_chunked handles GroupOutcome::ChunkedDone: storage is already
\* Chunked and unified was already flushed; NO second init_chunks call!
HandleGroupChunkedDone ==
    /\ mgState = "Init"
    /\ step = "group_returned"
    /\ lastReturn = "ChunkedDone"
    /\ storagePhase = "Chunked"
    /\ lastReturn' = "none"
    /\ IF curGroup = 0
       THEN /\ curGroup' = 1
            /\ step' = "launching"
            /\ UNCHANGED <<storagePhase, mgState, enteredPolling>>
       ELSE IF pendingGroups = {}
            THEN /\ ChunkDispatchFx(storagePhase, "AllGroupsDone") = "Nothing"
                 /\ storagePhase' = ChunkDispatchNext(storagePhase, "AllGroupsDone")
                 /\ mgState' = "Done"
                 /\ step' = "settled"
                 /\ UNCHANGED <<curGroup, enteredPolling>>
            ELSE /\ mgState' = "Polling"
                 /\ enteredPolling' = TRUE
                 /\ step' = "polling_pending"
                 /\ UNCHANGED <<storagePhase, curGroup>>
    /\ UNCHANGED <<repollTrapped, unified, pendingGroups, curChunk, groupMaps,
                   slotPending, succeeded, fastOutcome, chunkedInit,
                   initChunkCalls, chunkOut>>

\* dispatch_chunked handles Poll::Pending: storage is already Chunked and
\* unified was already flushed; push group to pendingGroups.
HandleGroupPending ==
    /\ mgState = "Init"
    /\ step = "group_returned"
    /\ lastReturn = "Pending"
    /\ storagePhase = "Chunked"
    /\ lastReturn' = "none"
    /\ pendingGroups' = pendingGroups \cup {curGroup}
    /\ IF curGroup = 0
       THEN /\ curGroup' = 1
            /\ step' = "launching"
            /\ UNCHANGED <<mgState, enteredPolling>>
       ELSE /\ mgState' = "Polling"
            /\ enteredPolling' = TRUE
            /\ step' = "polling_pending"
            /\ UNCHANGED curGroup
    /\ UNCHANGED <<storagePhase, repollTrapped, unified, curChunk, groupMaps,
                   slotPending, succeeded, fastOutcome, chunkedInit,
                   initChunkCalls, chunkOut>>

\* Subsequent poll of `MultiGroupState::Polling` moves out `pendingGroups` to
\* `Done`, resolves one pending chunk (Ok or Err) in Chunked mode, and restores
\* `Polling(pendingGroups')` if any group remains pending or stays `Done`.
ResolvePendingChunk(c, out) ==
    /\ mgState = "Polling"
    /\ step = "polling_pending"
    /\ storagePhase = "Chunked"
    /\ c \in slotPending
    /\ out \in {"ok", "err"}
    /\ LET ev == IF out = "ok" THEN "ChunkOk" ELSE "ChunkErr"
       IN /\ ChunkDispatchFx(storagePhase, ev) = "PublishChunk"
          /\ slotPending' = slotPending \ {c}
          /\ chunkOut' = [chunkOut EXCEPT ![c] = out]
          /\ succeeded' = IF out = "ok" THEN succeeded \cup {c} ELSE succeeded
          /\ pendingGroups' = {g \in pendingGroups : (slotPending' \cap GroupChunks(g)) # {}}
          /\ IF slotPending' = {}
             THEN /\ ChunkDispatchFx(storagePhase, "AllGroupsDone") = "Nothing"
                  /\ storagePhase' = ChunkDispatchNext(storagePhase, "AllGroupsDone")
                  /\ mgState' = "Done"
                  /\ step' = "settled"
             ELSE /\ storagePhase' = ChunkDispatchNext(storagePhase, ev)
                  /\ mgState' = "Polling"
                  /\ step' = "polling_pending"
    /\ UNCHANGED <<enteredPolling, repollTrapped, curGroup, unified, lastReturn,
                   curChunk, groupMaps, fastOutcome, chunkedInit, initChunkCalls>>

\* dispatch() future is cancelled/dropped or a pending chunk panics while polling
\* `MultiGroupState::Polling`. Because `MultiGroupState::poll_with` replaced `self`
\* with `Done` BEFORE polling `pending_groups`, unwinding immediately drops ALL
\* remaining `pendingGroups` and leaves `mgState = "Done"` even if the caller
\* catches the panic without dropping the outer future yet.
CancelOrPanicPending ==
    /\ mgState = "Polling"
    /\ step = "polling_pending"
    /\ storagePhase' = "Settled"
    /\ mgState' = "Done"
    /\ step' = "aborted"
    /\ slotPending' = {}
    /\ pendingGroups' = {}
    /\ chunkOut' = [c \in Chunks |-> IF chunkOut[c] = "none" THEN "aborted" ELSE chunkOut[c]]
    /\ UNCHANGED <<enteredPolling, repollTrapped, curGroup, unified, lastReturn,
                   curChunk, groupMaps, succeeded, fastOutcome, chunkedInit,
                   initChunkCalls>>

\* Hostile re-poll after `MultiGroupState` entered `Done` (normal settle or caught
\* panic): traps cleanly instead of silently returning `Poll::Ready(())`.
RepollAfterDone ==
    /\ mgState = "Done"
    /\ ~repollTrapped
    /\ repollTrapped' = TRUE
    /\ UNCHANGED <<storagePhase, mgState, enteredPolling, step, curGroup, unified,
                   pendingGroups, lastReturn, curChunk, groupMaps, slotPending,
                   succeeded, fastOutcome, chunkedInit, initChunkCalls, chunkOut>>

Terminated ==
    /\ step \in {"settled", "aborted"}
    /\ mgState = "Done"
    /\ repollTrapped
    /\ UNCHANGED vars

Next ==
    \/ StartGroup
    \/ PollSlotOk
    \/ PollSlotErr
    \/ PollSlotPending
    \/ PollSlotPanic
    \/ FinishGroupFirstPoll
    \/ HandleGroupAllOk
    \/ HandleGroupChunkedDone
    \/ HandleGroupPending
    \/ \E c \in Chunks, out \in {"ok", "err"} : ResolvePendingChunk(c, out)
    \/ CancelOrPanicPending
    \/ RepollAfterDone
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---- Invariants ----

TypeOK ==
    /\ storagePhase \in {"Unified", "Chunked", "Settled"}
    /\ mgState \in {"Init", "Polling", "Done"}
    /\ enteredPolling \in BOOLEAN
    /\ repollTrapped \in BOOLEAN
    /\ step \in {"launching", "in_group", "group_returned", "polling_pending", "settled", "aborted"}
    /\ curGroup \in {0, 1}
    /\ unified \subseteq Chunks
    /\ pendingGroups \subseteq {0, 1}
    /\ lastReturn \in {"none", "AllOk", "ChunkedDone", "Pending"}
    /\ curChunk \in 1..6
    /\ groupMaps \subseteq Chunks
    /\ slotPending \subseteq Chunks
    /\ succeeded \subseteq Chunks
    /\ fastOutcome \in {"none", "ok", "aborted"}
    /\ chunkedInit \in BOOLEAN
    /\ initChunkCalls \in 0..2
    /\ chunkOut \in [Chunks -> {"none", "ok", "err", "aborted"}]

\* Rule 1: `batch.init_chunks` is called at most once per batch.
InitChunksAtMostOnce ==
    initChunkCalls <= 1

\* Rule 2: Whenever any chunk in group 1 has a published outcome (ok or err),
\* any buffered prefix from group 0 has already been flushed to `chunkOut`.
PrefixFlushedBeforeLaterChunkPublished ==
    (\E c \in Group1 : chunkOut[c] \in {"ok", "err"}) =>
        (unified = {} /\ \A p \in Group0 : p \in succeeded => chunkOut[p] = "ok")

\* Rule 3: If any chunk in group 1 resolved (ok or err) before abort/panic,
\* no already-succeeded chunk in group 0 may end up aborted.
NoSucceededPrefixAbortedAfterLaterChunkPublished ==
    (step = "aborted" /\ \E c \in Group1 : chunkOut[c] \in {"ok", "err"})
        => (\A p \in Group0 : p \in succeeded => chunkOut[p] = "ok")

\* Rule 4: Once in Chunked or Settled phase, `unified` and `groupMaps` are empty.
NoUnifiedBufferedOutsideUnified ==
    storagePhase # "Unified" => (unified = {} /\ groupMaps = {})

\* Rule 5: Never initialize both fast_outcome and chunked on the same batch.
SingleOutcomeMode ==
    ~(fastOutcome # "none" /\ chunkedInit)

\* Rule 6: When settled normally, every chunk has a published outcome.
AllChunksPublishedOnSettle ==
    step = "settled" =>
        (fastOutcome = "ok" \/ (chunkedInit /\ \A c \in Chunks : chunkOut[c] \in {"ok", "err"}))

\* Rule 7: When aborted, every chunk is readable (no waiter hangs).
AllChunksSettledOnAbort ==
    step = "aborted" =>
        (fastOutcome = "aborted" \/ (chunkedInit /\ \A c \in Chunks : chunkOut[c] # "none"))

\* Rule 8: `MultiGroupState` stays in lockstep with `step` and `pendingGroups`:
\* - `Polling` always owns >=1 pending group.
\* - `Done` (normal settle or caught panic/cancel) owns zero pending groups.
MultiGroupStorageConsistency ==
    /\ (mgState = "Polling" <=> (step = "polling_pending" /\ pendingGroups # {}))
    /\ (mgState = "Done" <=> step \in {"settled", "aborted"})
    /\ (mgState = "Done" => pendingGroups = {})

\* Rule 9: Re-poll trap only triggers in terminal `Done` state with no groups retained.
MultiGroupRepollOnlyInDone ==
    repollTrapped => (mgState = "Done" /\ pendingGroups = {})

\* ---- Probes (most specific first; every probe must be REACHABLE) ----

ProbeGroup1PendingThenPanicPreservesGroup0 ==
    ~(step = "aborted" /\ chunkOut[1] = "ok" /\ chunkOut[2] = "ok"
      /\ chunkOut[3] = "ok" /\ chunkOut[4] = "aborted" /\ chunkOut[5] = "aborted")

ProbeGroup1ErrThenPanicPreservesGroup0 ==
    ~(step = "aborted" /\ chunkOut[1] = "ok" /\ chunkOut[2] = "ok"
      /\ chunkOut[3] = "err" /\ chunkOut[4] = "aborted")

ProbeSettledChunkedAfterGroup0AllOk ==
    ~(step = "settled" /\ chunkedInit /\ chunkOut[1] = "ok" /\ chunkOut[2] = "ok"
      /\ chunkOut[3] = "err")

ProbeRepollTrappedAfterPollingPanic ==
    ~(repollTrapped /\ enteredPolling /\ step = "aborted" /\ mgState = "Done" /\ pendingGroups = {})

ProbeRepollTrappedAfterInitPanic ==
    ~(repollTrapped /\ ~enteredPolling /\ step = "aborted" /\ mgState = "Done" /\ pendingGroups = {})

ProbeRepollTrappedAfterSettled ==
    ~(repollTrapped /\ step = "settled" /\ mgState = "Done")

ProbeSettledUnified == ~(step = "settled" /\ fastOutcome = "ok")
ProbeSettledChunked == ~(step = "settled" /\ chunkedInit)
ProbeAbortedUnified == ~(step = "aborted" /\ fastOutcome = "aborted")
ProbeAbortedChunked == ~(step = "aborted" /\ chunkedInit)
=============================================================================
