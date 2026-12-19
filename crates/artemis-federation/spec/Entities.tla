------------------------------- MODULE Entities -------------------------------
\* Model of one `Query._entities` call after making the routing, batch
\* dispatch, join, and slot lifecycles explicit.
\*
\* src/entity.rs, EntitiesResolver::resolve_reps:
\*   routing     group_batches routes each representation synchronously into
\*               Batches::Empty | One | Many with BatchIndices::Contiguous | Sparse;
\*               a routing failure fails its slot at once (error at its index).
\*   dispatching each batch steps through one pure transition table
\*               dispatch_step(DispatchState, DispatchEvent) (= DispatchTable):
\*                 Init -> SyncPerItem -> Ready (per-item sync fast path)
\*                                     -> TryBatchSync (safe fallback on Err)
\*                 Init -> TryBatchSync -> Ready (resolve_entities_sync Ok)
\*                                      -> Pending (async resolve_entities)
\*               A single full-contiguous sync-per-item batch uses AppendSlots
\*               and converts to IndexedSlots if an item falls back; all other
\*               paths use IndexedSlots.
\*   awaiting    JoinOne (for Batches::One with 1 Pending) or JoinBatches::start
\*               (for Batches::Many, deriving `remaining` directly from the
\*               Pending slots; JoinStart::AllReady skips boxing a future).
\*   settled     AppendSlots / IndexedSlots settle every batched slot exactly
\*               once through one table, settle(EntityKind, SlotEvent) ->
\*               SlotOutcome (= SlotTable), after BatchEntity::classify turns
\*               the batch result into a SlotEvent. A returned __typename must
\*               be a possible type of the representation's type, or the slot
\*               fails.
\*
\* Pinned to the code by entity::tests::dispatch_agrees_with_the_model (all 35
\* (DispatchState, DispatchEvent) pairs) and
\* entity::tests::settle_agrees_with_the_model (all 16 (EntityKind, SlotEvent)
\* pairs).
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

\* dispatch_step(state, event) in src/entity.rs
DispatchTable(st, ev) ==
    CASE st = "Init"         /\ ev = "StartSyncPerItem"  -> "SyncPerItem"
      [] st = "Init"         /\ ev = "StartBatch"        -> "TryBatchSync"
      [] st = "SyncPerItem"  /\ ev = "AllItemsSyncOk"    -> "Ready"
      [] st = "SyncPerItem"  /\ ev = "ItemSyncFallback"  -> "TryBatchSync"
      [] st = "TryBatchSync" /\ ev = "BatchSyncOk"       -> "Ready"
      [] st = "TryBatchSync" /\ ev = "BatchSyncFallback" -> "Pending"
      [] st = "Pending"      /\ ev = "AsyncComplete"     -> "Ready"
      [] OTHER                                           -> "Invalid"

VARIABLES
    reps,
    phase,         \* "routing" | "dispatching" | "awaiting" | "settled"
    pos,
    routed,        \* [Slots -> {"pending", "batched", "rejected"}]
    indicesKind,   \* [BatchTypes -> {"none", "contiguous", "sparse"}]
    contigLen,     \* [BatchTypes -> 0..Cardinality(Slots)]
    dispatch,      \* [BatchTypes -> DispatchStates]
    slotWriter,    \* "none" | "append" | "indexed"
    usedFallback,  \* BOOLEAN: observed AppendSlots -> IndexedSlots transition
    joinMode,      \* "none" | "all_ready" | "join_one" | "join_batches"
    remaining,     \* 0..2
    shape,         \* [BatchTypes -> Shapes]
    items,         \* [BatchTypes -> [Slots -> Items]]
    out,           \* [Slots -> {"pending", "null"} \cup UnionMembers]
    errs           \* [Slots -> 0..3]

vars == <<reps, phase, pos, routed, indicesKind, contigLen, dispatch,
          slotWriter, usedFallback, joinMode, remaining, shape, items, out, errs>>

Used == {t \in BatchTypes : \E s \in Slots : routed[s] = "batched" /\ reps[s] = t}
BatchKind == CASE Used = {} -> "Empty"
               [] Cardinality(Used) = 1 -> "One"
               [] OTHER -> "Many"

IsFullContiguousOne(t) ==
    /\ BatchKind = "One"
    /\ indicesKind[t] = "contiguous"
    /\ contigLen[t] = Cardinality(Slots)

TypeOK ==
    /\ reps \in [Slots -> RepTypes]
    /\ phase \in {"routing", "dispatching", "awaiting", "settled"}
    /\ routed \in [Slots -> {"pending", "batched", "rejected"}]
    /\ indicesKind \in [BatchTypes -> {"none", "contiguous", "sparse"}]
    /\ contigLen \in [BatchTypes -> 0..Cardinality(Slots)]
    /\ dispatch \in [BatchTypes -> DispatchStates]
    /\ slotWriter \in {"none", "append", "indexed"}
    /\ usedFallback \in BOOLEAN
    /\ joinMode \in {"none", "all_ready", "join_one", "join_batches"}
    /\ remaining \in 0..2
    /\ shape \in [BatchTypes -> Shapes]
    /\ items \in [BatchTypes -> [Slots -> Items]]
    /\ out \in [Slots -> {"pending", "null"} \cup UnionMembers]
    /\ errs \in [Slots -> 0..3]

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
    /\ remaining = 0
    /\ shape = [t \in BatchTypes |-> "ok"]
    /\ items = [t \in BatchTypes |-> NoItems]
    /\ out = [s \in Slots |-> "pending"]
    /\ errs = [s \in Slots |-> 0]

\* group_batches + Batches::push_new + BatchIndices::push (entity.rs)
Route ==
    /\ phase = "routing" /\ pos \in Slots
    /\ IF reps[pos] = "Bad" THEN
         /\ routed' = [routed EXCEPT ![pos] = "rejected"]
         /\ errs' = [errs EXCEPT ![pos] = @ + 1]
         /\ out' = [out EXCEPT ![pos] = "null"]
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
         /\ UNCHANGED <<errs, out>>
    /\ pos' = pos + 1
    /\ UNCHANGED <<reps, phase, dispatch, slotWriter, usedFallback, joinMode, remaining, shape, items>>

\* End of group_batches: Batches::Empty settles immediately; One/Many enter dispatching.
FinishRouting ==
    /\ phase = "routing" /\ pos \notin Slots
    /\ IF Used = {} THEN
         /\ phase' = "settled"
         /\ UNCHANGED <<dispatch, slotWriter, joinMode, remaining>>
       ELSE
         /\ phase' = "dispatching"
         /\ dispatch' = [t \in BatchTypes |-> IF t \in Used THEN "Init" ELSE "None"]
         /\ UNCHANGED <<slotWriter, joinMode, remaining>>
    /\ UNCHANGED <<reps, pos, routed, indicesKind, contigLen, usedFallback, shape, items, out, errs>>

\* Step 1 of DispatchTable: Init -> SyncPerItem or TryBatchSync
StartBatchDispatch(t, syncPerItem) ==
    /\ phase = "dispatching" /\ dispatch[t] = "Init"
    /\ LET ev == IF syncPerItem THEN "StartSyncPerItem" ELSE "StartBatch"
           nextSt == DispatchTable(dispatch[t], ev)
       IN /\ dispatch' = [dispatch EXCEPT ![t] = nextSt]
          /\ slotWriter' = IF syncPerItem /\ IsFullContiguousOne(t) THEN "append" ELSE "indexed"
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, usedFallback, joinMode, remaining, shape, items, out, errs>>

\* Step 2a: SyncPerItem -> Ready (every item returned Ok from resolve_entity_sync)
SyncPerItemOk(t) ==
    /\ phase = "dispatching" /\ dispatch[t] = "SyncPerItem"
    /\ dispatch' = [dispatch EXCEPT ![t] = DispatchTable("SyncPerItem", "AllItemsSyncOk")]
    /\ \E f \in [Slots -> Items] :
         /\ \A s \in Slots : (reps[s] /= t \/ routed[s] /= "batched") => f[s] = "null"
         /\ shape' = [shape EXCEPT ![t] = "ok"]
         /\ items' = [items EXCEPT ![t] = f]
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, slotWriter, usedFallback, joinMode, remaining, out, errs>>

\* Step 2b: SyncPerItem -> TryBatchSync (safe fallback on Err(rep), converting
\* AppendSlots -> IndexedSlots when applicable)
SyncPerItemFallback(t) ==
    /\ phase = "dispatching" /\ dispatch[t] = "SyncPerItem"
    /\ dispatch' = [dispatch EXCEPT ![t] = DispatchTable("SyncPerItem", "ItemSyncFallback")]
    /\ usedFallback' = IF slotWriter = "append" THEN TRUE ELSE usedFallback
    /\ slotWriter' = "indexed"
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, joinMode, remaining, shape, items, out, errs>>

\* Step 3a: TryBatchSync -> Ready (resolve_entities_sync returned Ok)
BatchSyncOk(t) ==
    /\ phase = "dispatching" /\ dispatch[t] = "TryBatchSync"
    /\ dispatch' = [dispatch EXCEPT ![t] = DispatchTable("TryBatchSync", "BatchSyncOk")]
    /\ \E sh \in Shapes, f \in [Slots -> Items] :
         /\ \A s \in Slots : (reps[s] /= t \/ routed[s] /= "batched") => f[s] = "null"
         /\ shape' = [shape EXCEPT ![t] = sh]
         /\ items' = [items EXCEPT ![t] = IF sh = "ok" THEN f ELSE NoItems]
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, slotWriter, usedFallback, joinMode, remaining, out, errs>>

\* Step 3b: TryBatchSync -> Pending (resolve_entities_sync returned Err; start async future)
BatchSyncFallback(t) ==
    /\ phase = "dispatching" /\ dispatch[t] = "TryBatchSync"
    /\ dispatch' = [dispatch EXCEPT ![t] = DispatchTable("TryBatchSync", "BatchSyncFallback")]
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, slotWriter, usedFallback, joinMode, remaining, shape, items, out, errs>>

\* JoinBatches::start / JoinOne::new: once every used batch is Ready or Pending,
\* derive `remaining` directly from the count of Pending batches.
StartJoin ==
    /\ phase = "dispatching"
    /\ \A t \in Used : dispatch[t] \in {"Ready", "Pending"}
    /\ LET rem == Cardinality({t \in Used : dispatch[t] = "Pending"}) IN
       /\ remaining' = rem
       /\ joinMode' = IF rem = 0 THEN "all_ready"
                      ELSE IF BatchKind = "One" THEN "join_one"
                      ELSE "join_batches"
       /\ phase' = "awaiting"
    /\ UNCHANGED <<reps, pos, routed, indicesKind, contigLen, dispatch, slotWriter, usedFallback, shape, items, out, errs>>

\* JoinOne::poll / JoinBatches::poll: any Pending batch completes next.
Complete(t) ==
    /\ phase = "awaiting" /\ dispatch[t] = "Pending"
    /\ \E sh \in Shapes, f \in [Slots -> Items] :
         /\ \A s \in Slots : (reps[s] /= t \/ routed[s] /= "batched") => f[s] = "null"
         /\ shape' = [shape EXCEPT ![t] = sh]
         /\ items' = [items EXCEPT ![t] = IF sh = "ok" THEN f ELSE NoItems]
    /\ dispatch' = [dispatch EXCEPT ![t] = DispatchTable("Pending", "AsyncComplete")]
    /\ remaining' = remaining - 1
    /\ UNCHANGED <<reps, phase, pos, routed, indicesKind, contigLen, slotWriter, usedFallback, joinMode, out, errs>>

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

\* Once every batch is Ready (remaining = 0), AppendSlots / IndexedSlots settle
\* every batched slot exactly once.
Settle ==
    /\ phase = "awaiting" /\ remaining = 0
    /\ LET event(s) == LET t == reps[s] IN
                       CASE shape[t] = "err"        -> "BatchFailed"
                         [] shape[t] = "wrongCount" -> "WrongCount"
                         [] OTHER                   -> ItemEvent(items[t][s])
           outcome(s) == SlotTable(Kind(reps[s]), event(s))
       IN /\ out' = [s \in Slots |->
                       IF routed[s] /= "batched" THEN out[s]
                       ELSE Fill(reps[s], items[reps[s]][s], outcome(s))]
          /\ errs' = [s \in Slots |->
                       IF routed[s] = "batched" /\ outcome(s) = "Failed"
                         THEN errs[s] + 1 ELSE errs[s]]
    /\ phase' = "settled"
    /\ UNCHANGED <<reps, pos, routed, indicesKind, contigLen, dispatch, slotWriter, usedFallback, joinMode, remaining, shape, items>>

Terminated == phase = "settled" /\ UNCHANGED vars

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
\* JoinBatches / JoinOne counter always agrees with Pending slots.
RemainingCountsPending ==
    phase = "awaiting" => remaining = Cardinality({t \in BatchTypes : dispatch[t] = "Pending"})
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

Finishes == <>Settled

ProbeEmptyBatches == ~(Settled /\ Used = {})
ProbeAppendSlotsFastPath == ~(Settled /\ slotWriter = "append")
ProbeAppendFallbackToIndexed == ~(Settled /\ usedFallback /\ slotWriter = "indexed")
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
ProbeTwoBatchesInFlight == ~(phase = "awaiting" /\ remaining = 2)
ProbeImpossibleTypeRejected ==
    ~(Settled /\ \E s \in Slots : routed[s] = "batched" /\ shape[reps[s]] = "ok"
                 /\ items[reps[s]][s] = "foreign" /\ errs[s] = 1)
ProbeFilledTypename == ~(Settled /\ \E s \in Slots : routed[s] = "batched" /\ shape[reps[s]] = "ok"
                 /\ items[reps[s]][s] = "noTypename" /\ out[s] = "A")
ProbeSettled == ~Settled
=============================================================================
