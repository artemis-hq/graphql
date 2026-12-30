----------------------------- MODULE BatchWaiters ----------------------------
\* Model of one queued `Batch` (src/slot.rs) from the moment it is the loader's
\* pending batch until every future waiting on it is finished, with the two
\* explicit machines from src/lifecycle.rs that govern it:
\*   - BatchNext / BatchFx: `batch_transition`, the batch owner's lifecycle
\*     (pending_batch -> DispatchGuard in flight -> settled), applied by
\*     `dispatch()`, `DispatchGuard::drop` and `LoaderInner::drop`;
\*   - WaiterNext / WaiterFx: `waiter_transition`, one future's entry in the
\*     batch's waiter list, applied by `Waiter::park` / `Waiter::settle`.
\*
\* Models the deduplicated shared-waiter representation in `BatchInner`:
\*   - `entries`: id -> [live, chunk, count, task], shared by futures parking on
\*     the same `(chunk_idx, Waker::will_wake)` group;
\*   - stale waiter ids held by futures after the publisher takes their entry;
\*   - per-future task (`task[f] \in {"t1", "t2"}`) that may change between polls;
\*   - `Waiter::park` as join / refresh-in-place (`count = 1`) / split (`count > 1`);
\*   - `Batch::unregister` as reference-count decrement;
\*   - environment unwinds (`ParkUnwind`) during `Waker::clone` / `clone_from` /
\*     id allocation inside `Waiter::park`, followed by `DropUnwound`.
\* Inline vs heap storage (`Waiters::Empty | NonEmpty { first, extra }`) makes
\* `first = None, extra != []` unrepresentable by type in Rust and is therefore
\* modeled as a single entry map here.
\*
\* The batch has 3 slots across 2 chunks (`max_batch_size = 2`, so chunk != slot
\* for every slot, and slots 1 and 2 share chunk 0):
\*   slot 1 -> chunk 0
\*   slot 2 -> chunk 0
\*   slot 3 -> chunk 1
\* Chunk indices are computed at park time from `Batch::chunk_layout` before
\* `init_chunks` runs. Two futures wait on the batch:
\*   "one"  - LoadFuture on slot 1 (chunk 0)
\*   "many" - LoadManyFuture, SingleIndexed, slots {2, 3} (chunk 0 then chunk 1;
\*            LoadManyOrderedFuture's single-batch paths use the same Waiter calls)
\*
\* Memory model: sequentially consistent. That is what the paired `SeqCst`
\* fences in `lock_and_mark_waiters` / `mark_has_waiters_locked` (executed by
\* the first waiter under `Batch::state`; later waiters synchronize via the
\* mutex) and `has_waiters_after_publish` provide.
\*
\* Rerun:  npx --yes tla@0.0.15 -continue crates/artemis-dataloader/spec/BatchWaiters.tla
EXTENDS Naturals, FiniteSets

Futures  == {"one", "many"}
Slots    == {1, 2, 3}
Slot0    == 0
Chunks   == {0, 1}
Tasks    == {"t1", "t2"}
Ids      == {1, 2, 3}
NoId     == 0
Outcomes == {"ok", "err"}

NoEntry == [live |-> FALSE, chunk |-> 0, count |-> 0, task |-> "t1"]

\* ChunkLayout::chunk_of with max_batch_size = 2 (1-based slots -> 0-based chunks):
\* slots 1, 2 -> chunk 0; slot 3 -> chunk 1.
ChunkOf(s) == IF s <= 2 THEN 0 ELSE 1

VARIABLES
    owner,     \* "queued" | "inflight" | "settled" | "aborted" | "dropped"
    mode,      \* "none" | "fast" | "chunked": which OnceLock was initialised
    fast,      \* fast_outcome: "none" | "ok" | "err" | "aborted"
    chunk,     \* per-chunk OnceLock: [c \in Chunks -> "none" | "ok" | "err" | "aborted"]
    hw,        \* Batch::has_waiters
    entries,   \* BatchInner::waiters: [id \in Ids -> [live, chunk, count, task]]
    lock,      \* holder of Batch::state: "none" | a future | "pub"
    dpc,       \* publishing step of the dispatch task: "idle" | "check" | "take"
    wr,        \* chunks whose waiters the current publish wakes
    pc,        \* per future: "run" | "lockwait" | "locked" | "parked" | "unwound" | "done" | "dropped"
    wid,       \* per future: Waiter::Unregistered (0) | Waiter::Registered(id)
    task,      \* per future: task/waker identity for the active/last poll
    notified,  \* per future: its Waker was woken since its last poll began
    remaining, \* per future: slots it still needs
    result,    \* per future: "none" | "ok" | "err" | "aborted"
    regSlot    \* per future: the slot it last parked on (LoadFuture: its own slot;
               \* multi-key futures: SlotWaiter::slot). Meaningful when wid # 0.

vars == <<owner, mode, fast, chunk, hw, entries, lock, dpc, wr, pc, wid, task,
          notified, remaining, result, regSlot>>

Init ==
    /\ owner = "queued"
    /\ mode = "none"
    /\ fast = "none"
    /\ chunk = [c \in Chunks |-> "none"]
    /\ hw = FALSE
    /\ entries = [id \in Ids |-> NoEntry]
    /\ lock = "none"
    /\ dpc = "idle"
    /\ wr = {}
    /\ pc = [f \in Futures |-> "run"]
    /\ wid = [f \in Futures |-> NoId]
    /\ task = [f \in Futures |-> "t1"]
    /\ notified = [f \in Futures |-> FALSE]
    /\ remaining = [f \in Futures |-> IF f = "one" THEN {1} ELSE {2, 3}]
    /\ result = [f \in Futures |-> "none"]
    /\ regSlot = [f \in Futures |-> Slot0]

\* Batch::try_read_outcome / is_published for a chunk or slot.
ReadableChunk(c) == fast # "none" \/ (mode = "chunked" /\ chunk[c] # "none")
Readable(s)      == ReadableChunk(ChunkOf(s))
OutcomeOf(s)     == IF fast # "none" THEN fast ELSE chunk[ChunkOf(s)]
AllPublished     == \A c \in Chunks : ReadableChunk(c)
Min(S)           == CHOOSE x \in S : \A y \in S : x <= y

ActiveIds        == {id \in Ids : entries[id].live}
UsedIds          == ActiveIds \cup {wid[f] : f \in Futures}
FreeIds          == Ids \ UsedIds
AllocId          == Min(FreeIds)
MatchIds(c, t)   == {id \in ActiveIds : entries[id].chunk = c /\ entries[id].task = t}

DecEntry(ents, id) ==
    IF id = NoId \/ ~ents[id].live THEN ents
    ELSE IF ents[id].count <= 1 THEN [ents EXCEPT ![id] = NoEntry]
    ELSE [ents EXCEPT ![id].count = ents[id].count - 1]

\* ---- The explicit machines (src/lifecycle.rs) ----

\* batch_transition(phase, event): next phase and effect.
BatchNext(p, e) ==
    CASE p = "Queued"   /\ e = "Dispatch"           -> "InFlight"
      [] p = "Queued"   /\ e = "LoaderDropped"      -> "Settled"
      [] p = "Queued"                               -> "Queued"
      [] p = "InFlight" /\ e \in {"Settle", "Cancel"} -> "Settled"
      [] p = "InFlight"                             -> "InFlight"
      [] p = "Settled"                              -> "Settled"
BatchFx(p, e) ==
    IF (p = "Queued" /\ e = "LoaderDropped") \/ (p = "InFlight" /\ e = "Cancel")
      THEN "Abort" ELSE "Nothing"

\* waiter_transition(phase, event): next phase and effect.
WaiterNext(p, e) == IF e = "Park" THEN "Registered" ELSE "Unregistered"
WaiterFx(p, e) ==
    CASE e = "Park"                                    -> "Register"
      [] p = "Registered" /\ e \in {"Finish", "Drop"}   -> "Unregister"
      [] p = "RegisteredOnPublished" /\ e = "Drop"      -> "Unregister"
      [] OTHER                                         -> "Nothing"

\* Waiter::phase(batch, slot): derived from the registration and whether the
\* slot it parked on is published (Batch::is_published, lock-free).
WaiterPhase(f) ==
    IF wid[f] = NoId THEN "Unregistered"
    ELSE IF Readable(regSlot[f]) THEN "RegisteredOnPublished"
    ELSE "Registered"

\* The owner phase the explicit machine tracks, derived from `owner`.
OwnerPhase ==
    CASE owner = "queued"   -> "Queued"
      [] owner = "inflight" -> "InFlight"
      [] OTHER              -> "Settled"

---------------------------------------------------------------------------
\* ---- The dispatch task (src/loader/{mod,dispatch}.rs) ----

\* dispatch(): takes pending_batch, arms the DispatchGuard.
Dispatch ==
    /\ owner = "queued"
    /\ BatchNext(OwnerPhase, "Dispatch") = "InFlight"
    /\ owner' = "inflight"
    /\ UNCHANGED <<mode, fast, chunk, hw, entries, lock, dpc, wr, pc, wid, task,
                   notified, remaining, result, regSlot>>

\* resolve_all_ok / resolve_all_err -> set_fast_outcome:
\* OnceLock::set, then the fence + has_waiters read happen in CheckHw.
PublishFast(o) ==
    /\ owner = "inflight" /\ mode = "none" /\ dpc = "idle"
    /\ mode' = "fast" /\ fast' = o
    /\ dpc' = "check" /\ wr' = Chunks
    /\ UNCHANGED <<owner, chunk, hw, entries, lock, pc, wid, task, notified, remaining, result, regSlot>>

\* Batch::init_chunks, on the first Pending/Err chunk.
InitChunks ==
    /\ owner = "inflight" /\ mode = "none" /\ dpc = "idle"
    /\ mode' = "chunked"
    /\ UNCHANGED <<owner, fast, chunk, hw, entries, lock, dpc, wr, pc, wid, task,
                   notified, remaining, result, regSlot>>

\* resolve_chunk_ok / resolve_chunk_err -> set_chunk_outcome.
PublishChunk(c, o) ==
    /\ owner = "inflight" /\ mode = "chunked" /\ chunk[c] = "none" /\ dpc = "idle"
    /\ chunk' = [chunk EXCEPT ![c] = o]
    /\ dpc' = "check" /\ wr' = {c}
    /\ UNCHANGED <<owner, mode, fast, hw, entries, lock, pc, wid, task, notified, remaining, result, regSlot>>

\* has_waiters_after_publish.
CheckHw ==
    /\ dpc = "check"
    /\ dpc' = IF hw THEN "take" ELSE "idle"
    /\ wr' = IF hw THEN wr ELSE {}
    /\ UNCHANGED <<owner, mode, fast, chunk, hw, entries, lock, pc, wid, task,
                   notified, remaining, result, regSlot>>

Finished(f) == pc[f] \in {"done", "dropped"}

\* Lock, take_all (fast/abort) or take_chunk (chunk), unlock, wake each entry's task.
TakeWaiters ==
    /\ dpc = "take" /\ lock = "none"
    /\ LET taken == {id \in ActiveIds : entries[id].chunk \in wr}
           wokenTasks == {entries[id].task : id \in taken}
       IN /\ entries' = [id \in Ids |-> IF id \in taken THEN NoEntry ELSE entries[id]]
          /\ notified' = [f \in Futures |->
                            IF Finished(f) THEN FALSE
                            ELSE notified[f] \/ task[f] \in wokenTasks]
    /\ dpc' = "idle" /\ wr' = {}
    /\ UNCHANGED <<owner, mode, fast, chunk, hw, lock, pc, wid, task, remaining, result, regSlot>>

\* dispatch() returns: `batch_transition(InFlight, Settle)`.
Settle ==
    /\ owner = "inflight" /\ dpc = "idle" /\ AllPublished
    /\ BatchNext(OwnerPhase, "Settle") = "Settled"
    /\ BatchFx(OwnerPhase, "Settle") = "Nothing"
    /\ owner' = "settled"
    /\ UNCHANGED <<mode, fast, chunk, hw, entries, lock, dpc, wr, pc, wid, task,
                   notified, remaining, result, regSlot>>

\* Batch::abort_unresolved: unresolved chunks, or the whole batch, get the
\* Aborted outcome; then every waiter is woken.
Abort ==
    /\ IF mode = "chunked"
         THEN /\ chunk' = [c \in Chunks |-> IF chunk[c] = "none" THEN "aborted" ELSE chunk[c]]
              /\ UNCHANGED <<mode, fast>>
         ELSE /\ mode' = "fast" /\ fast' = "aborted"
              /\ UNCHANGED chunk
    /\ dpc' = "check" /\ wr' = Chunks

\* The dispatch future is dropped (or BatchLoader::load panics) while in
\* flight: DispatchGuard::drop applies batch_transition(InFlight, Cancel).
Cancel ==
    /\ owner = "inflight" /\ dpc = "idle" /\ ~AllPublished
    /\ BatchNext(OwnerPhase, "Cancel") = "Settled"
    /\ owner' = "aborted"
    /\ IF BatchFx(OwnerPhase, "Cancel") = "Abort"
         THEN Abort
         ELSE UNCHANGED <<mode, fast, chunk, dpc, wr>>
    /\ UNCHANGED <<hw, entries, lock, pc, wid, task, notified, remaining, result, regSlot>>

\* Every DataLoader clone is dropped while the batch is still queued:
\* LoaderInner::drop applies batch_transition(Queued, LoaderDropped).
LoaderDropped ==
    /\ owner = "queued"
    /\ BatchNext(OwnerPhase, "LoaderDropped") = "Settled"
    /\ owner' = "dropped"
    /\ IF BatchFx(OwnerPhase, "LoaderDropped") = "Abort"
         THEN Abort
         ELSE UNCHANGED <<mode, fast, chunk, dpc, wr>>
    /\ UNCHANGED <<hw, entries, lock, pc, wid, task, notified, remaining, result, regSlot>>

---------------------------------------------------------------------------
\* ---- The futures (src/slot.rs) ----

\* Waiter::settle(ev). Unregister is Batch::unregister: a lock-free no-op
\* once fast_outcome is set, else one critical section decrementing `count`.
NeedsLock(f, ev) == WaiterFx(WaiterPhase(f), ev) = "Unregister" /\ fast = "none"

SettleWaiter(f, ev) ==
    /\ wid' = [wid EXCEPT ![f] = NoId]
    /\ IF NeedsLock(f, ev)
         THEN entries' = DecEntry(entries, wid[f])
         ELSE UNCHANGED entries

\* Ready: LoadFuture sets inner = Completed, the multi-key futures go to
\* Completed; each settles its Waiter with Finish (no lock held).
Complete(f, r) ==
    /\ pc' = [pc EXCEPT ![f] = "done"]
    /\ result' = [result EXCEPT ![f] = r]
    /\ task' = [task EXCEPT ![f] = "t1"]
    /\ SettleWaiter(f, "Finish")

\* What a poll sees for f, lock-free part.
Bad(f)     == {s \in remaining[f] : Readable(s) /\ OutcomeOf(s) # "ok"}
Drained(f) == remaining[f] \ {s \in remaining[f] : Readable(s)}

CanFinish(f) ==
    \/ fast # "none"
    \/ mode = "chunked" /\ (Bad(f) # {} \/ Drained(f) = {})

FinishResult(f) ==
    IF fast # "none" THEN fast
    ELSE IF Bad(f) # {} THEN OutcomeOf(Min(Bad(f)))
    ELSE "ok"

\* Start of poll(cx) on task t: lock-free fast path.
\* The executor may poll f on a different task t between any two polls.
PollFast(f, t) ==
    /\ pc[f] = "run"
    /\ notified' = [notified EXCEPT ![f] = FALSE]
    /\ IF CanFinish(f)
         THEN /\ t = "t1"
              /\ ~NeedsLock(f, "Finish") \/ lock = "none"
              /\ Complete(f, FinishResult(f))
              /\ UNCHANGED <<remaining, regSlot>>
         ELSE /\ pc' = [pc EXCEPT ![f] = "lockwait"]
              /\ task' = [task EXCEPT ![f] = t]
              /\ remaining' = IF mode = "chunked"
                                THEN [remaining EXCEPT ![f] = Drained(f)]
                                ELSE remaining
              /\ UNCHANGED <<wid, result, entries, regSlot>>
    /\ UNCHANGED <<owner, mode, fast, chunk, hw, lock, dpc, wr>>

\* Batch::lock_and_mark_waiters: acquire `state`, and on the first waiter
\* publish `has_waiters = true` followed by a `SeqCst` fence.
LockAndMark(f) ==
    /\ pc[f] = "lockwait" /\ lock = "none"
    /\ lock' = f /\ hw' = TRUE
    /\ pc' = [pc EXCEPT ![f] = "locked"]
    /\ UNCHANGED <<owner, mode, fast, chunk, entries, dpc, wr, wid, task,
                   notified, remaining, result, regSlot>>

\* Re-check under the lock, then Waiter::park on ChunkOf(Min(left)), or finish.
\* When splitting from a shared entry (`count > 1`), inserts the new entry FIRST
\* and decrements the old entry AFTER, so an unwind in insert_waiter leaves the
\* old entry and its count intact.
Recheck(f) ==
    /\ pc[f] = "locked"
    /\ lock' = "none"
    /\ IF CanFinish(f)
         THEN /\ Complete(f, FinishResult(f))
              /\ UNCHANGED <<remaining, regSlot>>
         ELSE LET left == IF mode = "chunked" THEN Drained(f) ELSE remaining[f]
                  slot == Min(left)
                  c    == ChunkOf(slot)
                  t    == task[f]
                  cur  == wid[f]
              IN /\ remaining' = [remaining EXCEPT ![f] = left]
                 /\ WaiterFx(WaiterPhase(f), "Park") = "Register"
                 /\ WaiterNext(WaiterPhase(f), "Park") = "Registered"
                 /\ regSlot' = [regSlot EXCEPT ![f] = slot]
                 /\ pc' = [pc EXCEPT ![f] = "parked"]
                 /\ UNCHANGED <<result, task>>
                 /\ IF cur # NoId /\ entries[cur].live /\ entries[cur].chunk = c /\ entries[cur].task = t
                      THEN /\ UNCHANGED <<entries, wid>>
                    ELSE IF cur # NoId /\ entries[cur].live /\ entries[cur].count = 1
                      THEN /\ entries' = [entries EXCEPT ![cur].chunk = c, ![cur].task = t]
                           /\ UNCHANGED wid
                    ELSE LET oldId == IF cur # NoId /\ entries[cur].live THEN cur ELSE NoId
                             matches == MatchIds(c, t)
                         IN IF matches # {}
                              THEN LET mid == Min(matches)
                                       inserted == [entries EXCEPT ![mid].count = entries[mid].count + 1]
                                   IN /\ entries' = DecEntry(inserted, oldId)
                                      /\ wid' = [wid EXCEPT ![f] = mid]
                              ELSE LET nid == AllocId
                                       inserted == [entries EXCEPT ![nid] = [live |-> TRUE, chunk |-> c, count |-> 1, task |-> t]]
                                   IN /\ FreeIds # {}
                                      /\ entries' = DecEntry(inserted, oldId)
                                      /\ wid' = [wid EXCEPT ![f] = nid]
    /\ UNCHANGED <<owner, mode, fast, chunk, hw, dpc, wr, notified>>

\* Environment action: Waker::clone / Waker::clone_from / alloc_id / Vec::push
\* unwinds inside Waiter::park.
\* Fixed behaviour: `clone_from` runs before mutating `chunk_idx`, and
\* `insert_waiter` runs before decrementing a shared entry's `count`, so on
\* every unwind path `entries`, `wid`, and `regSlot` remain unchanged.
ParkUnwind(f) ==
    /\ pc[f] = "locked"
    /\ ~CanFinish(f)
    /\ LET left == IF mode = "chunked" THEN Drained(f) ELSE remaining[f]
           slot == Min(left)
           c    == ChunkOf(slot)
           t    == task[f]
           cur  == wid[f]
       IN /\ lock' = "none"
          /\ remaining' = [remaining EXCEPT ![f] = left]
          /\ pc' = [pc EXCEPT ![f] = "unwound"]
          /\ UNCHANGED <<entries, wid, regSlot, result, task>>
          /\ IF cur # NoId /\ entries[cur].live /\ entries[cur].chunk = c /\ entries[cur].task = t
               THEN FALSE
             ELSE IF cur # NoId /\ entries[cur].live /\ entries[cur].count = 1
               THEN entries[cur].task # t
             ELSE MatchIds(c, t) = {}
    /\ UNCHANGED <<owner, mode, fast, chunk, hw, dpc, wr, notified>>

\* The executor polls a woken task again.
Unpark(f) ==
    /\ pc[f] = "parked" /\ notified[f]
    /\ pc' = [pc EXCEPT ![f] = "run"]
    /\ UNCHANGED <<owner, mode, fast, chunk, hw, entries, lock, dpc, wr, wid, task,
                   notified, remaining, result, regSlot>>

\* A poll nobody asked for (join combinators poll every child).
SpuriousPoll(f) ==
    /\ pc[f] = "parked" /\ ~notified[f]
    /\ pc' = [pc EXCEPT ![f] = "run"]
    /\ UNCHANGED <<owner, mode, fast, chunk, hw, entries, lock, dpc, wr, wid, task,
                   notified, remaining, result, regSlot>>

\* The caller drops a future it no longer wants, between polls:
\* Waiter::settle(Drop).
DropFuture(f) ==
    /\ pc[f] \in {"run", "parked"} /\ lock = "none"
    /\ pc' = [pc EXCEPT ![f] = "dropped"]
    /\ task' = [task EXCEPT ![f] = "t1"]
    /\ notified' = [notified EXCEPT ![f] = FALSE]
    /\ SettleWaiter(f, "Drop")
    /\ UNCHANGED <<owner, mode, fast, chunk, hw, lock, dpc, wr, remaining, result, regSlot>>

\* Stack unwinding after ParkUnwind drops the future and runs Waiter::settle(Drop).
DropUnwound(f) ==
    /\ pc[f] = "unwound" /\ lock = "none"
    /\ pc' = [pc EXCEPT ![f] = "dropped"]
    /\ task' = [task EXCEPT ![f] = "t1"]
    /\ notified' = [notified EXCEPT ![f] = FALSE]
    /\ SettleWaiter(f, "Drop")
    /\ UNCHANGED <<owner, mode, fast, chunk, hw, lock, dpc, wr, remaining, result, regSlot>>

Terminal ==
    /\ \A f \in Futures : Finished(f)
    /\ dpc = "idle"
    /\ owner \in {"settled", "aborted", "dropped"}

\* A finished state is allowed to stutter.
Done == Terminal /\ UNCHANGED vars

DispatchStep ==
    \/ Dispatch \/ InitChunks \/ Settle \/ CheckHw \/ TakeWaiters
    \/ \E o \in Outcomes : PublishFast(o) \/ \E c \in Chunks : PublishChunk(c, o)

Next ==
    \/ DispatchStep \/ Cancel \/ LoaderDropped \/ Done
    \/ \E f \in Futures :
        (\E t \in Tasks : PollFast(f, t))
        \/ LockAndMark(f) \/ Recheck(f) \/ ParkUnwind(f)
        \/ Unpark(f) \/ SpuriousPoll(f) \/ DropFuture(f) \/ DropUnwound(f)

\* The world guarantees: the executor eventually dispatches a queued batch,
\* a loader call eventually returns, a woken task is polled again, and an
\* unwound future is dropped. It does not guarantee a cancel, a loader drop,
\* a spurious poll, a park unwind, or a caller-initiated drop.
Fairness ==
    \* Strong: TakeWaiters needs the mutex, which a future can keep re-taking
    \* (spurious polls); a real mutex is eventually acquired.
    /\ SF_vars(DispatchStep)
    /\ \A f \in Futures :
         WF_vars((\E t \in Tasks : PollFast(f, t)) \/ LockAndMark(f) \/ Recheck(f) \/ Unpark(f) \/ DropUnwound(f))

Spec == Init /\ [][Next]_vars /\ Fairness

---------------------------------------------------------------------------
\* ---- Properties ----

TypeOK ==
    /\ owner \in {"queued", "inflight", "settled", "aborted", "dropped"}
    /\ mode \in {"none", "fast", "chunked"}
    /\ fast \in {"none", "ok", "err", "aborted"}
    /\ chunk \in [Chunks -> {"none", "ok", "err", "aborted"}]
    /\ lock \in Futures \cup {"none", "pub"}
    /\ pc \in [Futures -> {"run", "lockwait", "locked", "parked", "unwound", "done", "dropped"}]
    /\ wid \in [Futures -> Ids \cup {NoId}]
    /\ task \in [Futures -> Tasks]

LiveHolders(id) == {f \in Futures : ~Finished(f) /\ wid[f] = id}

\* Every live entry on an unpublished chunk has `count` equal to the exact
\* number of live (non-finished) futures holding that entry's id. On an
\* already-published chunk, a future that finished via RegisteredOnPublished
\* skips unregistering and leaves its count for the publisher to take.
CountMatchesHolders ==
    \A id \in ActiveIds :
        /\ entries[id].count >= 1
        /\ IF ~ReadableChunk(entries[id].chunk)
             THEN entries[id].count = Cardinality(LiveHolders(id))
             ELSE entries[id].count >= Cardinality(LiveHolders(id))

\* A live future's active entry always matches the chunk of its recorded `regSlot`.
EntryChunkMatchesRegSlot ==
    \A f \in Futures :
        (~Finished(f) /\ wid[f] \in ActiveIds) =>
            entries[wid[f]].chunk = ChunkOf(regSlot[f])

\* No waiter entry on an unpublished chunk is retained without a live future
\* holding it (shared-entry form of NoWakerRetainedAfterFinish).
NoWakerRetainedAfterFinish ==
    \A id \in ActiveIds :
        ~ReadableChunk(entries[id].chunk) => LiveHolders(id) # {}

\* Every parked future waiting on an unpublished chunk still has a live entry
\* matching its chunk and task so the publisher will wake it.
ParkedWaiterPresent ==
    \A f \in Futures :
        (pc[f] = "parked" /\ ~Readable(regSlot[f])) =>
            /\ wid[f] \in ActiveIds
            /\ entries[wid[f]].chunk = ChunkOf(regSlot[f])
            /\ entries[wid[f]].task = task[f]

\* A finished future owns no registration (Waiter::Unregistered).
FinishedIsUnregistered == \A f \in Futures : Finished(f) => wid[f] = NoId

\* Never two outcomes for one chunk.
OneOutcome == mode = "fast" => \A c \in Chunks : chunk[c] = "none"

\* What a future returns is what was published for its slots.
ResultIsPublished ==
    /\ pc["one"] = "done" => Readable(1) /\ result["one"] = OutcomeOf(1)
    /\ pc["many"] = "done" =>
         IF result["many"] = "ok"
           THEN \A s \in {2, 3} : Readable(s) /\ OutcomeOf(s) = "ok"
           ELSE \E s \in {2, 3} : Readable(s) /\ OutcomeOf(s) = result["many"]

\* Every future eventually finishes: resolved, failed, aborted (panics on
\* poll, as for a cancelled dispatch) or dropped by its caller. A future that
\* hangs forever with no one left to wake it is the bug this rules out.
EveryFutureFinishes == \A f \in Futures : <>Finished(f)

\* ---- Probes (each must be reported violated: proves reachability) ----
\* Ordered most-specific first so broad probes do not shadow narrower ones.
ProbeSplitUnwind ==
    ~(\E f \in Futures : pc[f] = "unwound" /\ wid[f] \in ActiveIds /\ entries[wid[f]].count = 2)
ProbeRefreshUnwind ==
    ~(\E f \in Futures : pc[f] = "unwound" /\ wid[f] \in ActiveIds /\ entries[wid[f]].count = 1 /\ entries[wid[f]].task # task[f])
ProbeFinishedOffUnpublished ==
    ~(pc["many"] = "done" /\ regSlot["many"] # Slot0 /\ ~Readable(regSlot["many"]))
ProbeDroppedLoaderAbortsWaiter ==
    ~(owner = "dropped" /\ result["one"] = "aborted")
ProbeSplitEntry ==
    ~(\E id1, id2 \in ActiveIds :
        id1 # id2 /\ entries[id1].chunk = 0 /\ entries[id2].chunk = 0 /\ entries[id1].task # entries[id2].task)
ProbeSharedEntry ==
    ~(\E id \in ActiveIds : entries[id].count = 2)
ProbeStaleId ==
    ~(\E f \in Futures : ~Finished(f) /\ wid[f] # NoId /\ ~entries[wid[f]].live)
ProbeManyReRegistered ==
    ~(pc["many"] = "parked" /\ wid["many"] \in ActiveIds /\ entries[wid["many"]].chunk = 1)
ProbeEarlyErr        == ~(pc["many"] = "done" /\ result["many"] = "err" /\ ~AllPublished)
ProbeChunkedDone     == ~(mode = "chunked" /\ owner = "settled" /\ pc["many"] = "done")
ProbeFastDone        == ~(mode = "fast" /\ owner = "settled" /\ pc["one"] = "done")
ProbeAbortedSeen     == ~(result["one"] = "aborted")
ProbeLoaderDropped   == owner # "dropped"
ProbeDroppedFuture   == \A f \in Futures : pc[f] # "dropped"
ProbeParked          == \A f \in Futures : pc[f] # "parked"
=============================================================================
