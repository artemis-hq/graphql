------------------------------- MODULE Entities -------------------------------
\* Model of one `Query._entities` call after making routing, batch dispatch,
\* partial sync-per-item fallback, deferred error buffering, join, mid-`.await`
\* cancellation, and slot settlement explicit.
\*
\* src/entity.rs, EntitiesResolver::resolve_reps:
\*   routing     group_batches routes each representation synchronously into
\*               Batches::Empty | One | Many with BatchIndices::Contiguous | Sparse;
\*               routing failures buffer errors in `routing_errors` (deferredErrs)
\*               rather than emitting eagerly into `ctx`.
\*   dispatching each batch is dispatched sequentially (matching the synchronous
\*               `for batch in batches` loop) through this transition table
\*               (= DispatchTable), which the control flow of dispatch_batch and
\*               run_sync_per_item follows:
\*                 Init -> SyncPerItem -> Ready (per-item sync fast path)
\*                                     -> TryBatchSync (safe fallback on Err)
\*                 Init -> TryBatchSync -> Ready (resolve_entities_sync Ok)
\*                                      -> Pending (async resolve_entities)
\*               A single full-contiguous sync-per-item batch uses AppendSlots
\*               and hands `(list, sync_errors)` to the fallback path on Err;
\*               all other sync-per-item dispatch paths use DispatchSlots.
\*               Because neither group_batches, AppendSlots, nor DispatchSlots
\*               holds `&ResolveContext`, all sync item errors are buffered in
\*               `deferredErrs` (never emitted into `ctx` before settlement).
\*               A mid-batch fallback settles a strict prefix of the batch's
\*               slots synchronously (`syncDone`) and dispatches the remaining
\*               suffix through TryBatchSync -> Ready | Pending.
\*   awaiting    JoinOne (for Batches::One with 1 Pending) or JoinBatches (for
\*               Batches::Many once `Dispatched` is Pending, i.e. any batch went
\*               async; otherwise Dispatched::AllReady holds typed FinishedBatch
\*               entries and settles without a future). Pending batches
\*               may complete in any order (`Complete(t)`). While awaiting a
\*               pending ResolveFuture (join_one / join_batches), the caller may
\*               drop/cancel the future mid-`.await`, discarding all buffered
\*               errors without leaking any error into `ctx`.
\*   settled     Once committed (Dispatched::AllReady or after `.await`),
\*               IndexedSlots flushes routing_errors + FinishedBatch entries
\*               (Ready | DeferredErrors) into `ctx`, settling every slot exactly
\*               once through settle(EntityKind, SlotEvent) -> SlotOutcome
\*               (= SlotTable). A returned __typename must be a possible type of
\*               the representation's type, or the slot fails.
EXTENDS Naturals, FiniteSets

CONSTANTS Slots

RepTypes == {"A", "I", "Bad"}
BatchTypes == {"A", "I"}
UnionMembers == {"A", "C", "X"}
Kind(t) == IF t = "A" THEN "Object" ELSE "Interface"
Possible(t) == IF t = "A" THEN {"A"} ELSE IF t = "I" THEN {"C"} ELSE {}
Shapes == {"ok", "err", "wrongCount"}
Items == {"null", "err", "nonObject", "noTypename", "own", "foreign"}
NoItems == [s \in Slots |-> "null"]

DispatchStates == {"None", "Init", "SyncPerItem", "TryBatchSync", "Pending", "Ready"}

\* Dispatch control flow of one batch in src/entity.rs
DispatchTable(st, ev) ==
    CASE st = "Init"         /\ ev = "StartSyncPerItem"  -> "SyncPerItem"
      [] st = "Init"         /\ ev = "StartBatch"        -> "TryBatchSync"
      [] st = "SyncPerItem"  /\ ev = "AllItemsSyncOk"    -> "Ready"
      [] st = "SyncPerItem"  /\ ev = "ItemSyncFallback"  -> "TryBatchSync"
      [] st = "TryBatchSync" /\ ev = "BatchSyncOk"       -> "Ready"
      [] st = "TryBatchSync" /\ ev = "BatchSyncFallback" -> "Pending"
      [] st = "Pending"      /\ ev = "AsyncComplete"     -> "Ready"
      [] OTHER                                           -> "Invalid"

\* BatchEntity::classify: what a returned item is, relative to the batch type.
ItemEvent(it) ==
    CASE it = "null"       -> "Null"
      [] it = "err"        -> "ItemError"
      [] it = "nonObject"  -> "NotAnObject"
      [] it = "noTypename" -> "NoTypename"
      [] it = "own"        -> "PossibleType"
      [] it = "foreign"    -> "ImpossibleType"

\* settle(kind, event)
SlotTable(k, ev) ==
    CASE ev = "PossibleType"                        -> "Entity"
      [] ev = "NoTypename" /\ k = "Object"          -> "EntityFillTypename"
      [] ev = "Null"                                -> "NotFound"
      [] OTHER                                      -> "Failed"

\* The value a slot is filled with, per outcome.
Fill(t, it, outcome) ==
    CASE outcome = "Entity"             -> IF it = "own" THEN (IF t = "A" THEN "A" ELSE "C") ELSE "X"
      [] outcome = "EntityFillTypename" -> t
      [] OTHER                          -> "null"

VARIABLES
    reps,
    phase,         \* "routing" | "dispatching" | "awaiting" | "settled" | "cancelled"
    pos,
    routed,        \* [Slots -> {"pending", "batched", "rejected"}]
    indicesKind,   \* [BatchTypes -> {"none", "contiguous", "sparse"}]
    contigLen,     \* [BatchTypes -> 0..Cardinality(Slots)]
    dispatch,      \* [BatchTypes -> DispatchStates]
    slotWriter,    \* "none" | "append" | "indexed"
    usedFallback,  \* BOOLEAN: observed AppendSlots -> fallback transition
    joinMode,      \* "none" | "all_ready" | "join_one" | "join_batches"
    syncDone,      \* [Slots -> BOOLEAN]: slot resolved by resolve_entity_sync before fallback/completion
    shape,         \* [BatchTypes -> Shapes]: batch result shape for non-syncDone slots
    items,         \* [BatchTypes -> [Slots -> Items]]
    deferredErrs,  \* [Slots -> 0..1]: errors buffered in routing_errors / sync_errors / DeferredErrors
    out,           \* [Slots -> {"pending", "null"} \cup UnionMembers]
    errs           \* [Slots -> 0..2]: errors emitted into ResolveContext (`ctx`)

vars == <<reps, phase, pos, routed, indicesKind, contigLen, dispatch,
          slotWriter, usedFallback, joinMode, syncDone, shape, items,
          deferredErrs, out, errs>>

Used == {t \in BatchTypes : \E s \in Slots : routed[s] = "batched" /\ reps[s] = t}
BatchSlots(t) == {s \in Slots : routed[s] = "batched" /\ reps[s] = t}
BatchKind == CASE Used = {} -> "Empty"
               [] Cardinality(Used) = 1 -> "One"
               [] OTHER -> "Many"

PendingCount == Cardinality({t \in BatchTypes : dispatch[t] = "Pending"})

\* Dispatch batches synchronously in deterministic order ("A" before "I") to
\* match the single-threaded `for batch in batches` loop; async completions
\* (`Complete(t)`) still interleave in any order.
CanDispatch(t) ==
    t = "A" \/ dispatch["A"] \in {"None", "Ready", "Pending"}

IsFullContiguousOne(t) ==
    /\ BatchKind = "One"
    /\ indicesKind[t] = "contiguous"
    /\ contigLen[t] = Cardinality(Slots)

TypeOK ==
    /\ reps \in [Slots -> RepTypes]
    /\ phase \in {"routing", "dispatching", "awaiting", "settled", "cancelled"}
    /\ routed \in [Slots -> {"pending", "batched", "rejected"}]
    /\ indicesKind \in [BatchTypes -> {"none", "contiguous", "sparse"}]
    /\ contigLen \in [BatchTypes -> 0..Cardinality(Slots)]
    /\ dispatch \in [BatchTypes -> DispatchStates]
    /\ slotWriter \in {"none", "append", "indexed"}
    /\ usedFallback \in BOOLEAN
    /\ joinMode \in {"none", "all_ready", "join_one", "join_batches"}
    /\ syncDone \in [Slots -> BOOLEAN]
    /\ shape \in [BatchTypes -> Shapes]
    /\ items \in [BatchTypes -> [Slots -> Items]]
    /\ deferredErrs \in [Slots -> 0..1]
    /\ out \in [Slots -> {"pending", "null"} \cup UnionMembers]
    /\ errs \in [Slots -> 0..2]

Init ==
    /\ reps \in [Slots -> RepTypes]
    /\ phase = "routing" /\ pos = 1
    /\ routed = [s \in Slots |-> "pending"]
    /\ indicesKind = [t \in BatchTypes |-> "none"]
    /\ contigLen = [t \in BatchTypes |-> 0]
    /\ dispatch = [t \in BatchTypes |-> "None"]
    /\ slotWriter = "none"
    /\ usedFallback = FALSE
    /\ joinMode = "none"
    /\ syncDone = [s \in Slots |-> FALSE]
    /\ shape = [t \in BatchTypes |-> "ok"]
    /\ items = [t \in BatchTypes |-> NoItems]
    /\ deferredErrs = [s \in Slots |-> 0]
    /\ out = [s \in Slots |-> "pending"]
    /\ errs = [s \in Slots |-> 0]

\* group_batches + Batches::push_new + BatchIndices::push (entity.rs)
\* Routing failures buffer their error in `deferredErrs` (`routing_errors`)
\* instead of calling `ctx.report_error_at` eagerly.
Route ==
    /\ phase = "routing" /\ pos \in Slots
    /\ IF reps[pos] = "Bad" THEN
         /\ routed' = [routed EXCEPT ![pos] = "rejected"]
         /\ deferredErrs' = [deferredErrs EXCEPT ![pos] = 1]
         /\ UNCHANGED <<indicesKind, contigLen>>
       ELSE
         LET t == reps[pos] IN
         /\ routed' = [routed EXCEPT ![pos] = "batched"]
         /\ IF indicesKind[t] = "none" THEN
              IF pos = 1 THEN
                /\ indicesKind' = [indicesKind EXCEPT ![t] = "contiguous"]
                /\ contigLen' = [contigLen EXCEPT ![t] = 1]
              ELSE
                /\ indicesKind' = [indicesKind EXCEPT ![t] = "sparse"]
                /\ UNCHANGED contigLen
            ELSE IF indicesKind[t] = "contiguous" /\ pos = contigLen[t] + 1 THEN
              /\ contigLen' = [contigLen EXCEPT ![t] = @ + 1]
              /\ UNCHANGED indicesKind
            ELSE
              /\ indicesKind' = [indicesKind EXCEPT ![t] = "sparse"]
              /\ contigLen' = [contigLen EXCEPT ![t] = 0]
         /\ UNCHANGED deferredErrs
    /\ pos' = pos + 1
    /\ UNCHANGED <<reps, phase, dispatch, slotWriter, usedFallback, joinMode,
                   syncDone, shape, items, out, errs>>

\* End of group_batches: Batches::Empty flushes routing_errors and settles
\* immediately; One/Many enter dispatching with `errs` still empty.
FinishRouting ==
    /\ phase = "routing" /\ pos \notin Slots
    /\ IF Used = {} THEN
         /\ phase' = "settled"
         /\ out' = [s \in Slots |-> "null"]
         /\ errs' = [s \in Slots |-> errs[s] + deferredErrs[s]]
         /\ deferredErrs' = [s \in Slots |-> 0]
         /\ UNCHANGED <<dispatch, slotWriter, joinMode>>
       ELSE
         /\ phase' = "dispatching"
         /\ dispatch' = [t \in BatchTypes |-> IF t \in Used THEN "Init" ELSE "None"]
         /\ UNCHANGED <<slotWriter, joinMode, deferredErrs, out, errs>>
    /\ UNCHANGED <<reps, pos, routed, indicesKind, contigLen, usedFallback,
                   syncDone, shape, items>>

\* Step 1 of DispatchTable: Init -> SyncPerItem or TryBatchSync
StartBatchDispatch(t, syncPerItem) ==
    /\ phase = "dispatching" /\ dispatch[t] = "Init" /\ CanDispatch(t)
    /\ LET ev == IF syncPerItem THEN "StartSyncPerItem" ELSE "StartBatch"
           nextSt == DispatchTable(dispatch[t], ev)
       IN /\ dispatch' = [dispatch EXCEPT ![t] = nextSt]
          /\ slotWriter' = IF syncPerItem /\ IsFullContiguousOne(t) THEN "append" ELSE "indexed"
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, usedFallback,
                   joinMode, syncDone, shape, items, deferredErrs, out, errs>>

\* Step 2a: SyncPerItem -> Ready (every item returned Ok from resolve_entity_sync).
\* Any failed item error is buffered in `deferredErrs` (`sync_errors` /
\* `AppendSlots.deferred_errors` / `JoinEntry::DeferredErrors`), never emitted
\* eagerly into `errs`.
SyncPerItemOk(t) ==
    /\ phase = "dispatching" /\ dispatch[t] = "SyncPerItem" /\ CanDispatch(t)
    /\ dispatch' = [dispatch EXCEPT ![t] = DispatchTable("SyncPerItem", "AllItemsSyncOk")]
    /\ LET bs == BatchSlots(t) IN
       \E bf \in [bs -> Items] :
         /\ shape' = [shape EXCEPT ![t] = "ok"]
         /\ items' = [items EXCEPT ![t] = [s \in Slots |-> IF s \in bs THEN bf[s] ELSE "null"]]
         /\ syncDone' = [s \in Slots |-> IF s \in bs THEN TRUE ELSE syncDone[s]]
         /\ deferredErrs' = [s \in Slots |->
                              IF s \in bs /\ SlotTable(Kind(t), ItemEvent(bf[s])) = "Failed"
                              THEN 1
                              ELSE deferredErrs[s]]
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, slotWriter,
                   usedFallback, joinMode, out, errs>>

\* Step 2b: SyncPerItem -> TryBatchSync (fallback on Err(rep) at slot `cut`).
\* Any strict prefix `{s \in BatchSlots(t) : s < cut}` already ran
\* `resolve_entity_sync`: those slots become `syncDone` and buffer any item
\* errors into `deferredErrs` without touching `errs`. Remaining slots `>= cut`
\* proceed to `TryBatchSync`. Converts AppendSlots -> fallback when applicable.
SyncPerItemFallback(t) ==
    /\ phase = "dispatching" /\ dispatch[t] = "SyncPerItem" /\ CanDispatch(t)
    /\ \E cut \in BatchSlots(t) :
         LET prefix == {s \in BatchSlots(t) : s < cut} IN
         IF prefix = {} THEN
           UNCHANGED <<items, syncDone, deferredErrs>>
         ELSE
           \E pf \in [prefix -> Items] :
             /\ items' = [items EXCEPT ![t] = [s \in Slots |-> IF s \in prefix THEN pf[s] ELSE "null"]]
             /\ syncDone' = [s \in Slots |-> IF s \in prefix THEN TRUE ELSE syncDone[s]]
             /\ deferredErrs' = [s \in Slots |->
                                  IF s \in prefix /\ SlotTable(Kind(t), ItemEvent(pf[s])) = "Failed"
                                  THEN 1
                                  ELSE deferredErrs[s]]
    /\ dispatch' = [dispatch EXCEPT ![t] = DispatchTable("SyncPerItem", "ItemSyncFallback")]
    /\ usedFallback' = IF slotWriter = "append" THEN TRUE ELSE usedFallback
    /\ slotWriter' = "indexed"
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, joinMode,
                   shape, out, errs>>

\* Step 3a: TryBatchSync -> Ready (resolve_entities_sync returned Ok for the
\* non-syncDone slots of batch `t`; already-syncDone prefix slots keep their items).
BatchSyncOk(t) ==
    /\ phase = "dispatching" /\ dispatch[t] = "TryBatchSync" /\ CanDispatch(t)
    /\ dispatch' = [dispatch EXCEPT ![t] = DispatchTable("TryBatchSync", "BatchSyncOk")]
    /\ LET remSlots == {s \in BatchSlots(t) : ~syncDone[s]} IN
       \/ /\ \E sh \in {"err", "wrongCount"} : shape' = [shape EXCEPT ![t] = sh]
          /\ UNCHANGED items
       \/ /\ shape' = [shape EXCEPT ![t] = "ok"]
          /\ \E rf \in [remSlots -> Items] :
               items' = [items EXCEPT ![t] =
                          [s \in Slots |-> IF s \in remSlots THEN rf[s] ELSE items[t][s]]]
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, slotWriter,
                   usedFallback, joinMode, syncDone, deferredErrs, out, errs>>

\* Step 3b: TryBatchSync -> Pending (resolve_entities_sync returned Err; start async future)
BatchSyncFallback(t) ==
    /\ phase = "dispatching" /\ dispatch[t] = "TryBatchSync" /\ CanDispatch(t)
    /\ dispatch' = [dispatch EXCEPT ![t] = DispatchTable("TryBatchSync", "BatchSyncFallback")]
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, slotWriter,
                   usedFallback, joinMode, syncDone, shape, items, deferredErrs, out, errs>>

\* finish_many_batches (match on Dispatched) / JoinOne::new: once every used batch
\* is Ready or Pending, any Pending batch selects a join, otherwise all_ready.
StartJoin ==
    /\ phase = "dispatching"
    /\ \A t \in Used : dispatch[t] \in {"Ready", "Pending"}
    /\ joinMode' = IF PendingCount = 0 THEN "all_ready"
                   ELSE IF BatchKind = "One" THEN "join_one"
                   ELSE "join_batches"
    /\ phase' = "awaiting"
    /\ UNCHANGED <<reps, pos, routed, indicesKind, contigLen, dispatch, slotWriter,
                   usedFallback, syncDone, shape, items, deferredErrs, out, errs>>

\* JoinOne::poll / JoinBatches::poll: any Pending batch completes next.
\* Preserves any already-syncDone prefix items of batch `t`.
Complete(t) ==
    /\ phase = "awaiting" /\ dispatch[t] = "Pending"
    /\ LET remSlots == {s \in BatchSlots(t) : ~syncDone[s]} IN
       \/ /\ \E sh \in {"err", "wrongCount"} : shape' = [shape EXCEPT ![t] = sh]
          /\ UNCHANGED items
       \/ /\ shape' = [shape EXCEPT ![t] = "ok"]
          /\ \E rf \in [remSlots -> Items] :
               items' = [items EXCEPT ![t] =
                          [s \in Slots |-> IF s \in remSlots THEN rf[s] ELSE items[t][s]]]
    /\ dispatch' = [dispatch EXCEPT ![t] = DispatchTable("Pending", "AsyncComplete")]
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, slotWriter,
                   usedFallback, joinMode, syncDone, deferredErrs, out, errs>>

\* Hostile mid-`.await` drop/cancellation of a pending `ResolveFuture`
\* (only possible when joinMode is "join_one" or "join_batches").
\* Dropping the future discards all buffered `deferredErrs` without writing
\* anything to `ctx` (`errs` remains 0).
Cancel ==
    /\ phase = "awaiting"
    /\ joinMode \in {"join_one", "join_batches"}
    /\ phase' = "cancelled"
    /\ deferredErrs' = [s \in Slots |-> 0]
    /\ UNCHANGED <<reps, pos, routed, indicesKind, contigLen, dispatch, slotWriter,
                   usedFallback, joinMode, syncDone, shape, items, out, errs>>

\* Once every batch is Ready (PendingCount = 0), commit all buffered errors and
\* settle every batched slot via SlotTable into `out` and `errs`.
Settle ==
    /\ phase = "awaiting" /\ PendingCount = 0
    /\ LET event(s) == LET t == reps[s] IN
                       IF syncDone[s] THEN ItemEvent(items[t][s])
                       ELSE CASE shape[t] = "err"        -> "BatchFailed"
                              [] shape[t] = "wrongCount" -> "WrongCount"
                              [] OTHER                   -> ItemEvent(items[t][s])
           outcome(s) == SlotTable(Kind(reps[s]), event(s))
       IN /\ out' = [s \in Slots |->
                       IF routed[s] /= "batched" THEN "null"
                       ELSE Fill(reps[s], items[reps[s]][s], outcome(s))]
          /\ errs' = [s \in Slots |->
                       IF routed[s] = "rejected" THEN errs[s] + deferredErrs[s]
                       ELSE IF syncDone[s] THEN errs[s] + deferredErrs[s]
                       ELSE IF outcome(s) = "Failed" THEN errs[s] + 1
                       ELSE errs[s]]
          /\ deferredErrs' = [s \in Slots |-> 0]
    /\ phase' = "settled"
    /\ UNCHANGED <<reps, pos, routed, indicesKind, contigLen, dispatch, slotWriter,
                   usedFallback, joinMode, syncDone, shape, items>>

Terminated == phase \in {"settled", "cancelled"} /\ UNCHANGED vars

Next ==
    \/ Route
    \/ FinishRouting
    \/ (\E t \in BatchTypes, b \in BOOLEAN : StartBatchDispatch(t, b))
    \/ (\E t \in BatchTypes : SyncPerItemOk(t))
    \/ (\E t \in BatchTypes : SyncPerItemFallback(t))
    \/ (\E t \in BatchTypes : BatchSyncOk(t))
    \/ (\E t \in BatchTypes : BatchSyncFallback(t))
    \/ StartJoin
    \/ (\E t \in BatchTypes : Complete(t))
    \/ Cancel
    \/ Settle
    \/ Terminated

Spec == Init /\ [][Next]_vars
        /\ WF_vars(Route) /\ WF_vars(FinishRouting) /\ WF_vars(StartJoin) /\ WF_vars(Settle)
        /\ \A t \in BatchTypes :
             /\ WF_vars(StartBatchDispatch(t, TRUE) \/ StartBatchDispatch(t, FALSE))
             /\ WF_vars(SyncPerItemOk(t) \/ SyncPerItemFallback(t))
             /\ WF_vars(BatchSyncOk(t) \/ BatchSyncFallback(t))
             /\ WF_vars(Complete(t))

-----------------------------------------------------------------------------
Settled == phase = "settled"
Cancelled == phase = "cancelled"

\* No error is ever emitted into ResolveContext before settlement commits.
NoErrorsBeforeSettle == ~Settled => \A s \in Slots : errs[s] = 0
\* Dropping a pending ResolveFuture mid-`.await` leaks zero errors into `ctx`.
NoLeakedErrorsOnCancel == Cancelled => \A s \in Slots : errs[s] = 0
\* No buffered errors remain in any terminal state.
DeferredClearedOnTerminal ==
    (Settled \/ Cancelled) => \A s \in Slots : deferredErrs[s] = 0
\* Every slot ends as exactly one of: an entity, null (not found), or null
\* with exactly one error.
AtMostOneErrorPerSlot == \A s \in Slots : errs[s] <= 1
ErrorMeansNull == \A s \in Slots : errs[s] > 0 => out[s] = "null"
EverySlotSettled == Settled => \A s \in Slots : out[s] /= "pending"
\* A representation of type T resolves to an object of a possible type of T
\* (T itself for an object entity, an implementation for an interface).
ResultTypeMatches ==
    Settled => \A s \in Slots : out[s] \in {"null"} \cup Possible(reps[s])
\* Slots are settled only after every batch has completed (Ready or None).
SettledAfterJoin == Settled => \A t \in BatchTypes : dispatch[t] \in {"None", "Ready"}
\* A sync-per-item prefix slot that resolved to a valid entity preserves its
\* entity even when the fallback suffix batch fails.
SyncPrefixPreservedOnBatchFailure ==
    Settled => \A s \in Slots :
        (syncDone[s] /\ items[reps[s]][s] = "own") =>
            (out[s] \in Possible(reps[s]) /\ errs[s] = 0)
\* AppendSlots is used only when a single contiguous batch covers all slots.
AppendOnlyWhenFullContiguousOne ==
    slotWriter = "append" =>
        /\ BatchKind = "One"
        /\ \A s \in Slots : routed[s] = "batched"
        /\ \E t \in BatchTypes : indicesKind[t] = "contiguous" /\ contigLen[t] = Cardinality(Slots)
\* JoinOne is used only for single-batch async requests.
JoinOneOnlyForOne ==
    joinMode = "join_one" => BatchKind = "One"
\* BatchIndices::Contiguous holds iff the batch's slots are a prefix 1..k.
IndicesKindAccurate ==
    phase /= "routing" =>
        \A t \in Used :
            (indicesKind[t] = "contiguous") <=>
                (contigLen[t] >= 1 /\ \A s \in Slots : (reps[s] = t /\ routed[s] = "batched") <=> s <= contigLen[t])

Finishes == <>(Settled \/ Cancelled)

ProbeEmptyBatches == ~(Settled /\ Used = {})
ProbeAppendSlotsFastPath == ~(Settled /\ slotWriter = "append")
ProbeAppendFallbackToIndexed == ~(Settled /\ usedFallback /\ slotWriter = "indexed")
ProbePartialSyncPrefixWithDeferredError ==
    ~(phase = "awaiting" /\ joinMode \in {"join_one", "join_batches"}
      /\ \E s1, s2 \in Slots :
           s1 /= s2 /\ routed[s1] = "batched" /\ routed[s2] = "batched"
           /\ reps[s1] = reps[s2] /\ syncDone[s1] /\ ~syncDone[s2]
           /\ deferredErrs[s1] = 1 /\ errs[s1] = 0)
ProbePartialSyncFallbackCancelled ==
    ~(Cancelled /\ \E s1, s2 \in Slots :
        s1 /= s2 /\ routed[s1] = "batched" /\ routed[s2] = "batched"
        /\ reps[s1] = reps[s2] /\ syncDone[s1] /\ ~syncDone[s2])
ProbeCancelledWithRoutingError ==
    ~(Cancelled /\ \E s \in Slots : routed[s] = "rejected" /\ errs[s] = 0)
ProbeSyncPrefixSurvivesFallbackBatchError ==
    ~(Settled /\ \E s1, s2 \in Slots :
        s1 /= s2 /\ routed[s1] = "batched" /\ routed[s2] = "batched"
        /\ reps[s1] = reps[s2] /\ syncDone[s1] /\ ~syncDone[s2]
        /\ out[s1] \in Possible(reps[s1]) /\ shape[reps[s2]] = "err" /\ errs[s2] = 1)
ProbeMixedSyncAndAsync ==
    ~(phase = "awaiting" /\ joinMode = "join_batches"
      /\ \E t1, t2 \in Used : dispatch[t1] = "Ready" /\ dispatch[t2] = "Pending")
ProbeJoinOne == ~(phase = "awaiting" /\ joinMode = "join_one")
ProbeOneBatchFailsOtherSucceeds ==
    ~(Settled /\ \E s1, s2 \in Slots :
        reps[s1] = "A" /\ reps[s2] = "I" /\ out[s1] = "A" /\ errs[s2] = 1)
ProbeInterfaceEntity == ~(Settled /\ \E s \in Slots : out[s] = "C")
ProbeNotFound == ~(Settled /\ \E s \in Slots : routed[s] = "batched" /\ out[s] = "null" /\ errs[s] = 0)
ProbeRejected == ~(Settled /\ \E s \in Slots : routed[s] = "rejected")
ProbeTwoBatchesInFlight == ~(phase = "awaiting" /\ PendingCount = 2)
ProbeImpossibleTypeRejected ==
    ~(Settled /\ \E s \in Slots : routed[s] = "batched" /\ shape[reps[s]] = "ok"
                 /\ items[reps[s]][s] = "foreign" /\ errs[s] = 1)
ProbeFilledTypename == ~(Settled /\ \E s \in Slots : routed[s] = "batched" /\ shape[reps[s]] = "ok"
                 /\ items[reps[s]][s] = "noTypename" /\ out[s] = "A")
ProbeCancelled == ~Cancelled
ProbeSettled == ~Settled
=============================================================================
