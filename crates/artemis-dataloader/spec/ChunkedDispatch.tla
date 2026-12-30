-------------------------- MODULE ChunkedDispatch --------------------------
\* Model of `dispatch_chunked` / `MultiGroupState` / `run_chunk_group` /
\* `poll_group_slots` (crates/artemis-dataloader/src/loader/dispatch.rs) driven by the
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
\* A dispatch with a `LoaderObserver` attached starts in `Chunked` with
\* `Batch::init_chunks` already called (`ChunkDispatchStorage::begin`), so it
\* never buffers and every chunk is published before `on_batch_end` reports it.
\* `Init` covers both starting phases.
\*
\* `MultiGroupState` (`mgState \in {"Init", "Polling", "Done"}`) moves out to
\* `Done` via `std::mem::replace` BEFORE polling any group future (`EnterInitPoll`,
\* `EnterPollingPoll`). While a poll runs, the group futures belong to the
\* `poll_with` stack frame (`localGroups`) and `mgState` is already `"Done"`.
\* A panic drops only that frame: the panic actions leave `mgState` and
\* `pendingGroups` alone, so `MultiGroupStorageConsistency` fails if a poll ever
\* starts without moving out first. Any re-poll in `Done` traps instead of
\* returning `Poll::Ready(())`.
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

    \* Explicit multi-group poll driver state (`MultiGroupState`, src/loader/dispatch.rs)
    mgState,        \* "Init" | "Polling" | "Done"
    enteredPolling, \* model-only ghost flag: TRUE once `mgState` has entered `"Polling"`
    repollTrapped,  \* TRUE after a hostile re-poll in `MultiGroupState::Done` traps

    \* Execution step of dispatch_chunked / poll_group_slots
    step,           \* "idle" | "launching" | "in_group" | "group_returned" | "polling_pending" | "polling_groups"
                    \* | "settled" | "aborted" (caught panic) | "cancelled" (future dropped)
    curGroup,       \* 0 | 1
    unified,        \* chunks currently buffered in `ChunkDispatchStorage::Unified { unified }`
    pendingGroups,  \* subset of {0, 1} stored in `MultiGroupState::Polling(pending_groups)`
    localGroups,    \* subset of {0, 1} owned by the running `poll_with` stack frame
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
          unified, pendingGroups, localGroups, lastReturn, curChunk, groupMaps, slotPending,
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
    /\ storagePhase \in {"Unified", "Chunked"}
    /\ mgState = "Init"
    /\ enteredPolling = FALSE
    /\ repollTrapped = FALSE
    /\ step = "idle"
    /\ curGroup = 0
    /\ unified = {}
    /\ pendingGroups = {}
    /\ localGroups = {}
    /\ lastReturn = "none"
    /\ curChunk = 1
    /\ groupMaps = {}
    /\ slotPending = {}
    /\ succeeded = {}
    /\ fastOutcome = "none"
    /\ chunkedInit = (storagePhase = "Chunked")
    /\ initChunkCalls = IF chunkedInit THEN 1 ELSE 0
    /\ chunkOut = [c \in Chunks |-> "none"]

\* ---- Actions ----

\* First `MultiGroupState::poll_with`: replaces `Init` with `Done`, then runs `init`.
EnterInitPoll ==
    /\ mgState = "Init"
    /\ step = "idle"
    /\ mgState' = "Done"
    /\ step' = "launching"
    /\ UNCHANGED <<storagePhase, enteredPolling, repollTrapped, curGroup, unified,
                   pendingGroups, localGroups, lastReturn, curChunk, groupMaps,
                   slotPending, succeeded, fastOutcome, chunkedInit,
                   initChunkCalls, chunkOut>>

\* dispatch_chunked moves `ChunkDispatchStorage` (including `unified`) into
\* `run_chunk_group` for group `curGroup` (inside `MultiGroupState::Init`).
StartGroup ==
    /\ step = "launching"
    /\ curGroup \in {0, 1}
    /\ step' = "in_group"
    /\ curChunk' = GroupStart(curGroup)
    /\ groupMaps' = {}
    /\ lastReturn' = "none"
    /\ UNCHANGED <<storagePhase, mgState, enteredPolling, repollTrapped, curGroup,
                   unified, pendingGroups, localGroups, slotPending, succeeded,
                   fastOutcome, chunkedInit, initChunkCalls, chunkOut>>

\* poll_group_slots: slot returns Poll::Ready(Ok(map)).
PollSlotOk ==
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
                   pendingGroups, localGroups, lastReturn, slotPending, fastOutcome,
                   chunkedInit, initChunkCalls>>

\* poll_group_slots: slot returns Poll::Ready(Err(e)).
\* On Unified -> Chunked (`InitFlushAndPublishChunk`), `transition_to_chunked`
\* initializes `batch.chunked` once, flushes `unified` AND `groupMaps`, and
\* then publishes `curChunk` as "err".
PollSlotErr ==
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
                   localGroups, lastReturn, slotPending, succeeded, fastOutcome>>

\* poll_group_slots: slot returns Poll::Pending.
\* On Unified -> Chunked (`InitAndFlush`), `transition_to_chunked` initializes
\* `batch.chunked` once and flushes BOTH `unified` AND `groupMaps`.
PollSlotPending ==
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
                   localGroups, lastReturn, succeeded, fastOutcome>>

\* A chunk future panics inside `fut.as_mut().poll(cx)` while `init(cx)` runs.
\* Unwinding drops the frame's `localGroups` and reaches `DispatchGuard::drop`
\* -> `abort_unresolved()`. `mgState` is already `Done` (`EnterInitPoll`).
PollSlotPanic ==
    /\ step = "in_group"
    /\ curChunk <= GroupEnd(curGroup)
    /\ storagePhase' = "Settled"
    /\ step' = "aborted"
    /\ unified' = {}
    /\ groupMaps' = {}
    /\ slotPending' = {}
    /\ localGroups' = {}
    /\ IF chunkedInit
       THEN /\ chunkOut' = [c \in Chunks |-> IF chunkOut[c] = "none" THEN "aborted" ELSE chunkOut[c]]
            /\ UNCHANGED fastOutcome
       ELSE /\ fastOutcome' = "aborted"
            /\ UNCHANGED chunkOut
    /\ UNCHANGED <<mgState, enteredPolling, repollTrapped, curGroup, pendingGroups,
                   lastReturn, curChunk, succeeded, chunkedInit, initChunkCalls>>

\* End of poll_group_slots loop: returns outcome to dispatch_chunked.
FinishGroupFirstPoll ==
    /\ step = "in_group"
    /\ curChunk > GroupEnd(curGroup)
    /\ step' = "group_returned"
    /\ lastReturn' = IF (slotPending \cap GroupChunks(curGroup)) # {} THEN "Pending"
                     ELSE IF storagePhase = "Unified" THEN "AllOk"
                     ELSE "ChunkedDone"
    /\ UNCHANGED <<storagePhase, mgState, enteredPolling, repollTrapped, curGroup,
                   unified, pendingGroups, localGroups, curChunk, groupMaps,
                   slotPending, succeeded, fastOutcome, chunkedInit,
                   initChunkCalls, chunkOut>>

\* dispatch_chunked handles GroupOutcome::AllOk: scatters groupMaps into
\* `unified` and moves to next group, or publishes all unified on last group.
HandleGroupAllOk ==
    /\ step = "group_returned"
    /\ lastReturn = "AllOk"
    /\ storagePhase = "Unified"
    /\ lastReturn' = "none"
    /\ groupMaps' = {}
    /\ IF curGroup = 0
       THEN /\ unified' = unified \cup groupMaps
            /\ curGroup' = 1
            /\ step' = "launching"
            /\ UNCHANGED <<storagePhase, fastOutcome>>
       ELSE \* Last group done: apply `chunk_dispatch_transition(Unified, AllGroupsDone)`
            /\ ChunkDispatchFx(storagePhase, "AllGroupsDone") = "PublishAllUnified"
            /\ storagePhase' = ChunkDispatchNext(storagePhase, "AllGroupsDone")
            /\ fastOutcome' = "ok"
            /\ unified' = {}
            /\ step' = "settled"
            /\ UNCHANGED curGroup
    /\ UNCHANGED <<mgState, enteredPolling, repollTrapped, pendingGroups, localGroups,
                   curChunk, slotPending, succeeded, chunkedInit, initChunkCalls,
                   chunkOut>>

\* dispatch_chunked handles GroupOutcome::ChunkedDone: storage is already
\* Chunked and unified was already flushed; NO second init_chunks call!
HandleGroupChunkedDone ==
    /\ step = "group_returned"
    /\ lastReturn = "ChunkedDone"
    /\ storagePhase = "Chunked"
    /\ lastReturn' = "none"
    /\ IF curGroup = 0
       THEN /\ curGroup' = 1
            /\ step' = "launching"
            /\ UNCHANGED <<storagePhase, mgState, enteredPolling, pendingGroups, localGroups>>
       ELSE IF localGroups = {}
            THEN /\ ChunkDispatchFx(storagePhase, "AllGroupsDone") = "Nothing"
                 /\ storagePhase' = ChunkDispatchNext(storagePhase, "AllGroupsDone")
                 /\ step' = "settled"
                 /\ UNCHANGED <<curGroup, mgState, enteredPolling, pendingGroups, localGroups>>
            ELSE /\ mgState' = "Polling"
                 /\ pendingGroups' = localGroups
                 /\ localGroups' = {}
                 /\ enteredPolling' = TRUE
                 /\ step' = "polling_pending"
                 /\ UNCHANGED <<storagePhase, curGroup>>
    /\ UNCHANGED <<repollTrapped, unified, curChunk, groupMaps,
                   slotPending, succeeded, fastOutcome, chunkedInit,
                   initChunkCalls, chunkOut>>

\* dispatch_chunked handles Poll::Pending: storage is already Chunked and
\* unified was already flushed; push group to the local `pending_groups` Vec,
\* which `poll_with` stores in `Polling` once `init` returns.
HandleGroupPending ==
    /\ step = "group_returned"
    /\ lastReturn = "Pending"
    /\ storagePhase = "Chunked"
    /\ lastReturn' = "none"
    /\ IF curGroup = 0
       THEN /\ localGroups' = localGroups \cup {curGroup}
            /\ curGroup' = 1
            /\ step' = "launching"
            /\ UNCHANGED <<mgState, enteredPolling, pendingGroups>>
       ELSE /\ mgState' = "Polling"
            /\ pendingGroups' = localGroups \cup {curGroup}
            /\ localGroups' = {}
            /\ enteredPolling' = TRUE
            /\ step' = "polling_pending"
            /\ UNCHANGED curGroup
    /\ UNCHANGED <<storagePhase, repollTrapped, unified, curChunk, groupMaps,
                   slotPending, succeeded, fastOutcome, chunkedInit,
                   initChunkCalls, chunkOut>>

\* Subsequent `MultiGroupState::poll_with`: moves `pendingGroups` out of `Polling`
\* into the stack frame and leaves `Done` behind BEFORE polling any group.
EnterPollingPoll ==
    /\ mgState = "Polling"
    /\ step = "polling_pending"
    /\ mgState' = "Done"
    /\ localGroups' = pendingGroups
    /\ pendingGroups' = {}
    /\ step' = "polling_groups"
    /\ UNCHANGED <<storagePhase, enteredPolling, repollTrapped, curGroup, unified,
                   lastReturn, curChunk, groupMaps, slotPending, succeeded,
                   fastOutcome, chunkedInit, initChunkCalls, chunkOut>>

\* One pending chunk resolves (Ok or Err) in Chunked mode. A group whose last
\* chunk resolved is dropped at once (`swap_remove`).
ResolvePendingChunk(c, out) ==
    /\ step = "polling_groups"
    /\ storagePhase = "Chunked"
    /\ c \in slotPending
    /\ out \in {"ok", "err"}
    /\ LET ev == IF out = "ok" THEN "ChunkOk" ELSE "ChunkErr"
       IN /\ ChunkDispatchFx(storagePhase, ev) = "PublishChunk"
          /\ storagePhase' = ChunkDispatchNext(storagePhase, ev)
          /\ slotPending' = slotPending \ {c}
          /\ chunkOut' = [chunkOut EXCEPT ![c] = out]
          /\ succeeded' = IF out = "ok" THEN succeeded \cup {c} ELSE succeeded
          /\ localGroups' = {g \in localGroups : (slotPending' \cap GroupChunks(g)) # {}}
    /\ UNCHANGED <<mgState, enteredPolling, repollTrapped, step, curGroup, unified,
                   pendingGroups, lastReturn, curChunk, groupMaps, fastOutcome,
                   chunkedInit, initChunkCalls>>

\* End of the `pending_groups` loop: `AllGroupsDone` fires only when no group is
\* left; otherwise `poll_with` stores the remaining groups back in `Polling`.
FinishPollingPoll ==
    /\ step = "polling_groups"
    /\ IF localGroups = {}
       THEN /\ ChunkDispatchFx(storagePhase, "AllGroupsDone") = "Nothing"
            /\ storagePhase' = ChunkDispatchNext(storagePhase, "AllGroupsDone")
            /\ step' = "settled"
            /\ UNCHANGED <<mgState, pendingGroups, localGroups>>
       ELSE /\ mgState' = "Polling"
            /\ pendingGroups' = localGroups
            /\ localGroups' = {}
            /\ step' = "polling_pending"
            /\ UNCHANGED storagePhase
    /\ UNCHANGED <<enteredPolling, repollTrapped, curGroup, unified, lastReturn,
                   curChunk, groupMaps, slotPending, succeeded, fastOutcome,
                   chunkedInit, initChunkCalls, chunkOut>>

\* A pending chunk panics while its group is polled. Unwinding drops the frame's
\* `localGroups`, even if the caller catches the panic and keeps the outer future.
PanicPending ==
    /\ step = "polling_groups"
    /\ localGroups # {}
    /\ storagePhase' = "Settled"
    /\ step' = "aborted"
    /\ slotPending' = {}
    /\ localGroups' = {}
    /\ chunkOut' = [c \in Chunks |-> IF chunkOut[c] = "none" THEN "aborted" ELSE chunkOut[c]]
    /\ UNCHANGED <<mgState, enteredPolling, repollTrapped, curGroup, unified,
                   pendingGroups, lastReturn, curChunk, groupMaps, succeeded,
                   fastOutcome, chunkedInit, initChunkCalls>>

\* The dispatch() future is dropped between polls. `MultiGroupState` is dropped
\* with it (modeled as `Done` with no groups), so it can never be polled again.
CancelPending ==
    /\ mgState = "Polling"
    /\ step = "polling_pending"
    /\ storagePhase' = "Settled"
    /\ mgState' = "Done"
    /\ step' = "cancelled"
    /\ slotPending' = {}
    /\ pendingGroups' = {}
    /\ chunkOut' = [c \in Chunks |-> IF chunkOut[c] = "none" THEN "aborted" ELSE chunkOut[c]]
    /\ UNCHANGED <<enteredPolling, repollTrapped, curGroup, unified, localGroups,
                   lastReturn, curChunk, groupMaps, succeeded, fastOutcome,
                   chunkedInit, initChunkCalls>>

\* Hostile re-poll after `MultiGroupState` entered `Done` (normal settle or caught
\* panic): traps cleanly instead of silently returning `Poll::Ready(())`.
RepollAfterDone ==
    /\ step \in {"settled", "aborted"}
    /\ mgState = "Done"
    /\ ~repollTrapped
    /\ repollTrapped' = TRUE
    /\ UNCHANGED <<storagePhase, mgState, enteredPolling, step, curGroup, unified,
                   pendingGroups, localGroups, lastReturn, curChunk, groupMaps,
                   slotPending, succeeded, fastOutcome, chunkedInit,
                   initChunkCalls, chunkOut>>

Terminated ==
    /\ step = "cancelled" \/ (step \in {"settled", "aborted"} /\ repollTrapped)
    /\ mgState = "Done"
    /\ UNCHANGED vars

Next ==
    \/ EnterInitPoll
    \/ StartGroup
    \/ PollSlotOk
    \/ PollSlotErr
    \/ PollSlotPending
    \/ PollSlotPanic
    \/ FinishGroupFirstPoll
    \/ HandleGroupAllOk
    \/ HandleGroupChunkedDone
    \/ HandleGroupPending
    \/ EnterPollingPoll
    \/ \E c \in Chunks, out \in {"ok", "err"} : ResolvePendingChunk(c, out)
    \/ FinishPollingPoll
    \/ PanicPending
    \/ CancelPending
    \/ RepollAfterDone
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---- Invariants ----

TypeOK ==
    /\ storagePhase \in {"Unified", "Chunked", "Settled"}
    /\ mgState \in {"Init", "Polling", "Done"}
    /\ enteredPolling \in BOOLEAN
    /\ repollTrapped \in BOOLEAN
    /\ step \in {"idle", "launching", "in_group", "group_returned", "polling_pending",
                "polling_groups", "settled", "aborted", "cancelled"}
    /\ curGroup \in {0, 1}
    /\ unified \subseteq Chunks
    /\ pendingGroups \subseteq {0, 1}
    /\ localGroups \subseteq {0, 1}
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
    (step \in {"aborted", "cancelled"} /\ \E c \in Group1 : chunkOut[c] \in {"ok", "err"})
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
    step \in {"aborted", "cancelled"} =>
        (fastOutcome = "aborted" \/ (chunkedInit /\ \A c \in Chunks : chunkOut[c] # "none"))

\* Rule 8: `MultiGroupState` stays in lockstep with `step`, and every group future
\* has exactly one owner:
\* - `Polling` is only stored between polls and always owns >=1 pending group.
\* - During a poll the state is already `Done` and owns nothing.
\* - Once settled, panicked, or cancelled, no group future is left anywhere.
\* - `AllGroupsDone` (step "settled") never fires while a chunk is pending.
MultiGroupStorageConsistency ==
    /\ (mgState = "Init" <=> step = "idle")
    /\ (mgState = "Polling" <=> step = "polling_pending")
    /\ (mgState = "Polling" => (pendingGroups # {} /\ localGroups = {}))
    /\ (mgState # "Polling" => pendingGroups = {})
    /\ (step \in {"settled", "aborted", "cancelled"} => localGroups = {})
    /\ (step = "settled" => slotPending = {})
    /\ (step \in {"polling_pending", "polling_groups"} =>
            (pendingGroups \cup localGroups)
                = {g \in {0, 1} : (slotPending \cap GroupChunks(g)) # {}})

\* Rule 9: Re-poll trap only triggers in terminal `Done` state with no groups retained.
MultiGroupRepollOnlyInDone ==
    repollTrapped => (mgState = "Done" /\ pendingGroups = {} /\ localGroups = {})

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
ProbeCancelledWhilePolling == ~(step = "cancelled" /\ chunkedInit)
=============================================================================
