----------------------- MODULE RequestInstrumentations -----------------------
\* Explicit model of `ExecutionRequest`'s dual instrumentation storage
\* (`pub instrumentations: Vec<Arc<dyn Instrumentation>>` and private
\* `shared_instrumentations: Option<Arc<[Arc<dyn Instrumentation>]>>`,
\* src/executor/request.rs) and `PhaseMasks` bit-index alignment across every entry
\* path (`execute`, `execute_document`, `subscribe`, `execute_incremental`)
\* and `start_request_mut` / `start_request_ref` (src/instrumentation/runners.rs).
\*
\* `StorageTransition(p, ev)` is the exact transition table of
\* `storage_transition` in `src/executor/request.rs`, pinned across all 24
\* `(InstrumentationStoragePhase, InstrumentationStorageEvent)` pairs by
\* `executor::tests::storage_transition_agrees_with_spec_on_every_pair`.
\*
\* The pre-fix model (git history) violated
\* `NoDroppedHooks`, `NoWrongSlotInvocation`, `CanonicalOrderPreserved`,
\* `NoStaleStartedWhenInactive`, and `StoragePreservedOnUnwind`.
EXTENDS Naturals, Sequences, FiniteSets

Hooks   == {"S", "O", "X"}
Entries == {"execute", "execute_document", "subscribe_inc", "subscribe_sub", "incremental"}
Phases  == {"R", "V", "E"}
OProfiles == {{"R", "E"}, {"E"}, {"V"}}

StoragePhases == {"Empty", "SharedOnly", "OwnedOnly", "Split"}
StorageEvents == {
    "WithOwned",
    "WithSharedNonEmpty",
    "WithSharedEmpty",
    "Normalize",
    "ResolveRef",
    "TakeOwned"
}

\* Exact mirror of `storage_transition(phase, event)` in src/executor/request.rs.
StorageTransition(p, ev) ==
    CASE ev = "WithOwned" /\ p \in {"Empty", "OwnedOnly"}
            -> <<"OwnedOnly", "PushOwned">>
      [] ev = "WithOwned" /\ p \in {"SharedOnly", "Split"}
            -> <<"OwnedOnly", "MergeSharedBeforeOwnedThenPush">>
      [] ev = "WithSharedNonEmpty" /\ p = "Empty"
            -> <<"SharedOnly", "StoreShared">>
      [] ev = "WithSharedNonEmpty" /\ p = "OwnedOnly"
            -> <<"OwnedOnly", "ExtendOwnedWithShared">>
      [] ev = "WithSharedNonEmpty" /\ p \in {"SharedOnly", "Split"}
            -> <<"OwnedOnly", "MergeSharedBeforeOwnedThenExtend">>
      [] ev = "WithSharedEmpty"
            -> <<p, "Noop">>
      [] ev = "Normalize" /\ p \in {"Empty", "SharedOnly", "OwnedOnly"}
            -> <<p, "Noop">>
      [] ev = "Normalize" /\ p = "Split"
            -> <<"OwnedOnly", "MergeSharedBeforeOwned">>
      [] ev = "ResolveRef" /\ p = "Empty"
            -> <<"Empty", "BorrowEmpty">>
      [] ev = "ResolveRef" /\ p = "SharedOnly"
            -> <<"SharedOnly", "BorrowShared">>
      [] ev = "ResolveRef" /\ p = "OwnedOnly"
            -> <<"OwnedOnly", "BorrowOwned">>
      [] ev = "ResolveRef" /\ p = "Split"
            -> <<"Split", "MaterializeSplit">>
      [] ev = "TakeOwned" /\ p = "Empty"
            -> <<"Empty", "TakeEmpty">>
      [] ev = "TakeOwned" /\ p = "SharedOnly"
            -> <<"Empty", "TakeShared">>
      [] ev = "TakeOwned" /\ p = "OwnedOnly"
            -> <<"Empty", "TakeOwnedVec">>
      [] ev = "TakeOwned" /\ p = "Split"
            -> <<"Empty", "TakeMergedSplit">>

\* Exact mirror of `InstrumentationStoragePhase::classify` in src/executor/request.rs.
Phase(ow, sh) ==
    IF Len(sh) = 0 /\ Len(ow) = 0 THEN "Empty"
    ELSE IF Len(sh) > 0 /\ Len(ow) = 0 THEN "SharedOnly"
    ELSE IF Len(sh) = 0 /\ Len(ow) > 0 THEN "OwnedOnly"
    ELSE "Split"

\* Slice produced by `resolve_instrumentations(&self)` (mirrors ResolveRef actions).
ResolveSlice(ow, sh) ==
    LET act == StorageTransition(Phase(ow, sh), "ResolveRef")[2] IN
    CASE act = "BorrowEmpty"      -> <<>>
      [] act = "BorrowShared"     -> sh
      [] act = "BorrowOwned"      -> ow
      [] act = "MaterializeSplit" -> sh \o ow

\* Slice produced by `take_owned_instrumentations(&mut self)` (mirrors TakeOwned actions).
TakeSlice(ow, sh) ==
    LET act == StorageTransition(Phase(ow, sh), "TakeOwned")[2] IN
    CASE act = "TakeEmpty"       -> <<>>
      [] act = "TakeShared"      -> sh
      [] act = "TakeOwnedVec"    -> ow
      [] act = "TakeMergedSplit" -> sh \o ow

\* Slice produced by `effective_instrumentations(&self)` (called only after Normalize).
EffectiveSlice(ow, sh) ==
    CASE Phase(ow, sh) = "Empty"      -> <<>>
      [] Phase(ow, sh) = "SharedOnly" -> sh
      [] Phase(ow, sh) = "OwnedOnly"  -> ow
      [] Phase(ow, sh) = "Split"      -> ow

VARIABLES
    oPhases,
    oAction,
    owned,
    shared,
    expected,
    pc,
    entry,
    \* The resolved/normalized slice locked in at entry before PhaseMasks::from_slice
    resolved,
    reqMask,
    valMask,
    execMask,
    activeBits,
    started,
    passedStarted,
    hasActiveReq,
    ranReqStart,
    ranVal,
    ranExec,
    wrongSlotReqStart,
    wrongSlotPhase,
    orderCorrupted,
    sawSplit,
    sawBuilderAfterSplit

vars == <<oPhases, oAction, owned, shared, expected, pc, entry, resolved,
          reqMask, valMask, execMask, activeBits, started, passedStarted,
          hasActiveReq, ranReqStart, ranVal, ranExec,
          wrongSlotReqStart, wrongSlotPhase, orderCorrupted,
          sawSplit, sawBuilderAfterSplit>>

HookPhases(h) ==
    CASE h = "S" -> {"V"}
      [] h = "O" -> oPhases
      [] h = "X" -> {"V"}

HookSet(s) == {s[i] : i \in 1..Len(s)}
MaskFor(s, p) == {i \in 1..Len(s) : p \in HookPhases(s[i])}

TypeOK ==
    /\ oPhases \in OProfiles
    /\ oAction \in {"Continue", "Skip"}
    /\ owned \in Seq(Hooks)
    /\ shared \in Seq(Hooks)
    /\ expected \in Seq(Hooks)
    /\ pc \in {"building", "masked", "started", "done", "unwound"}
    /\ entry \in {"none"} \cup Entries
    /\ resolved \in Seq(Hooks)
    /\ reqMask \subseteq 1..3
    /\ valMask \subseteq 1..3
    /\ execMask \subseteq 1..3
    /\ activeBits \subseteq 1..3
    /\ started \in 0..3
    /\ passedStarted \in 0..3
    /\ hasActiveReq \in BOOLEAN
    /\ ranReqStart \subseteq Hooks
    /\ ranVal \subseteq Hooks
    /\ ranExec \subseteq Hooks
    /\ wrongSlotReqStart \in BOOLEAN
    /\ wrongSlotPhase \in BOOLEAN
    /\ orderCorrupted \in BOOLEAN
    /\ sawSplit \in BOOLEAN
    /\ sawBuilderAfterSplit \in BOOLEAN

Init ==
    /\ oPhases \in OProfiles
    /\ oAction \in {"Continue", "Skip"}
    /\ owned = <<>>
    /\ shared = <<>>
    /\ expected = <<>>
    /\ pc = "building"
    /\ entry = "none"
    /\ resolved = <<>>
    /\ reqMask = {}
    /\ valMask = {}
    /\ execMask = {}
    /\ activeBits = {}
    /\ started = 0
    /\ passedStarted = 0
    /\ hasActiveReq = FALSE
    /\ ranReqStart = {}
    /\ ranVal = {}
    /\ ranExec = {}
    /\ wrongSlotReqStart = FALSE
    /\ wrongSlotPhase = FALSE
    /\ orderCorrupted = FALSE
    /\ sawSplit = FALSE
    /\ sawBuilderAfterSplit = FALSE

\* `ExecutionRequest::with_shared_instrumentations` (non-empty)
WithShared(h) ==
    /\ pc = "building"
    /\ h \in {"S", "X"}
    /\ h \notin HookSet(expected)
    /\ LET tr == StorageTransition(Phase(owned, shared), "WithSharedNonEmpty")
           act == tr[2]
       IN /\ expected' = Append(expected, h)
          /\ CASE act = "StoreShared" ->
                      /\ shared' = <<h>>
                      /\ owned' = <<>>
               [] act = "ExtendOwnedWithShared" ->
                      /\ owned' = Append(owned, h)
                      /\ shared' = <<>>
               [] act = "MergeSharedBeforeOwnedThenExtend" ->
                      /\ owned' = shared \o owned \o <<h>>
                      /\ shared' = <<>>
          /\ Phase(owned', shared') = tr[1]
          /\ orderCorrupted' = (orderCorrupted \/ (ResolveSlice(owned', shared') # expected'))
          /\ sawBuilderAfterSplit' = (sawBuilderAfterSplit \/ (Phase(owned, shared) = "Split"))
    /\ UNCHANGED <<oPhases, oAction, pc, entry, resolved, reqMask, valMask, execMask,
                   activeBits, started, passedStarted, hasActiveReq,
                   ranReqStart, ranVal, ranExec, wrongSlotReqStart, wrongSlotPhase,
                   sawSplit>>

\* `ExecutionRequest::with_shared_instrumentations` (empty slice)
WithSharedEmpty ==
    /\ pc = "building"
    /\ LET tr == StorageTransition(Phase(owned, shared), "WithSharedEmpty") IN
       /\ tr[2] = "Noop"
       /\ Phase(owned, shared) = tr[1]
    /\ UNCHANGED vars

\* `ExecutionRequest::with_instrumentation`
WithInstrumentation(h) ==
    /\ pc = "building"
    /\ h \in {"O", "X"}
    /\ h \notin HookSet(expected)
    /\ LET tr == StorageTransition(Phase(owned, shared), "WithOwned")
           act == tr[2]
       IN /\ expected' = Append(expected, h)
          /\ CASE act = "PushOwned" ->
                      /\ owned' = Append(owned, h)
                      /\ shared' = <<>>
               [] act = "MergeSharedBeforeOwnedThenPush" ->
                      /\ owned' = shared \o owned \o <<h>>
                      /\ shared' = <<>>
          /\ Phase(owned', shared') = tr[1]
          /\ orderCorrupted' = (orderCorrupted \/ (ResolveSlice(owned', shared') # expected'))
          /\ sawBuilderAfterSplit' = (sawBuilderAfterSplit \/ (Phase(owned, shared) = "Split"))
    /\ UNCHANGED <<oPhases, oAction, pc, entry, resolved, reqMask, valMask, execMask,
                   activeBits, started, passedStarted, hasActiveReq,
                   ranReqStart, ranVal, ranExec, wrongSlotReqStart, wrongSlotPhase,
                   sawSplit>>

\* Direct mutation of `pub instrumentations` (`req.instrumentations.push(h)`).
DirectPushOwned(h) ==
    /\ pc = "building"
    /\ h \in {"O"}
    /\ h \notin HookSet(expected)
    /\ expected' = Append(expected, h)
    /\ owned' = Append(owned, h)
    /\ sawSplit' = (sawSplit \/ (Phase(owned', shared) = "Split"))
    /\ UNCHANGED <<oPhases, oAction, shared, pc, entry, resolved, reqMask, valMask, execMask,
                   activeBits, started, passedStarted, hasActiveReq,
                   ranReqStart, ranVal, ranExec, wrongSlotReqStart, wrongSlotPhase,
                   orderCorrupted, sawBuilderAfterSplit>>

\* Entry point:
\*   - Owned entries (`execute`, `subscribe_*`, `incremental`) run `Normalize`
\*     through `storage_transition` BEFORE computing `PhaseMasks`.
\*   - Borrowed entry (`execute_document`) runs `ResolveRef` through
\*     `storage_transition` without mutating `owned`/`shared`, and computes
\*     `PhaseMasks` from the resolved slice.
EnterRequest(e) ==
    /\ pc = "building"
    /\ e \in Entries
    /\ Len(expected) > 0
    /\ entry' = e
    /\ IF e = "execute_document"
       THEN LET sl == ResolveSlice(owned, shared) IN
            /\ owned' = owned
            /\ shared' = shared
            /\ resolved' = sl
            /\ reqMask' = MaskFor(sl, "R")
            /\ valMask' = MaskFor(sl, "V")
            /\ execMask' = MaskFor(sl, "E")
       ELSE LET tr == StorageTransition(Phase(owned, shared), "Normalize")
                act == tr[2]
                newOwned == IF act = "MergeSharedBeforeOwned" THEN shared \o owned ELSE owned
                newShared == IF act = "MergeSharedBeforeOwned" THEN <<>> ELSE shared
                sl == EffectiveSlice(newOwned, newShared)
            IN /\ Phase(newOwned, newShared) = tr[1]
               /\ owned' = newOwned
               /\ shared' = newShared
               /\ resolved' = sl
               /\ reqMask' = MaskFor(sl, "R")
               /\ valMask' = MaskFor(sl, "V")
               /\ execMask' = MaskFor(sl, "E")
    /\ pc' = "masked"
    /\ UNCHANGED <<oPhases, oAction, expected, activeBits, started, passedStarted,
                   hasActiveReq, ranReqStart, ranVal, ranExec,
                   wrongSlotReqStart, wrongSlotPhase, orderCorrupted,
                   sawSplit, sawBuilderAfterSplit>>

\* Request start phase:
\*   - `start_request_mut` calls `split_for_request_start` (borrowing the
\*     already-normalized slice in place — no take/restore round-trip!).
\*   - `start_request_ref` receives the `resolved` slice from `execute_document`.
StartRequest ==
    /\ pc = "masked"
    /\ IF reqMask = {}
       THEN /\ activeBits' = 1..3
            /\ started' = 0
            /\ hasActiveReq' = FALSE
            /\ ranReqStart' = {}
            /\ wrongSlotReqStart' = FALSE
            /\ pc' = "started"
            /\ UNCHANGED <<owned, shared, reqMask, valMask, execMask>>
       ELSE LET sl == IF entry = "execute_document"
                      THEN resolved
                      ELSE EffectiveSlice(owned, shared)
                ran == {sl[i] : i \in (1..Len(sl) \cap reqMask)}
                wrong == \E i \in (1..Len(sl) \cap reqMask) : "R" \notin HookPhases(sl[i])
                act == {i \in 1..Len(sl) :
                           (i \notin reqMask) \/ ~(sl[i] = "O" /\ oAction = "Skip")}
                newReqMask == reqMask \cap act
            IN /\ ranReqStart' = ran
               /\ wrongSlotReqStart' = wrong
               /\ activeBits' = act
               /\ started' = Len(sl)
               /\ reqMask' = newReqMask
               /\ valMask' = valMask \cap act
               /\ execMask' = execMask \cap act
               /\ hasActiveReq' = (newReqMask # {})
               /\ pc' = "started"
               /\ UNCHANGED <<owned, shared>>
    /\ UNCHANGED <<oPhases, oAction, expected, entry, resolved, passedStarted,
                   ranVal, ranExec, wrongSlotPhase, orderCorrupted,
                   sawSplit, sawBuilderAfterSplit>>

\* Panic inside `on_request_start` during `start_request_mut`:
\* Because `split_for_request_start` borrows disjoint fields in place without
\* moving instrumentations out, `owned` and `shared` remain intact on unwind!
StartRequestPanic ==
    /\ pc = "masked"
    /\ reqMask # {}
    /\ entry # "execute_document"
    /\ pc' = "unwound"
    /\ UNCHANGED <<oPhases, oAction, owned, shared, expected, entry, resolved,
                   reqMask, valMask, execMask, activeBits, started, passedStarted,
                   hasActiveReq, ranReqStart, ranVal, ranExec,
                   wrongSlotReqStart, wrongSlotPhase, orderCorrupted,
                   sawSplit, sawBuilderAfterSplit>>

\* Validation & execution phases:
\*   - `execute_document` uses `resolved` throughout.
\*   - `execute` uses `EffectiveSlice(owned, shared)`.
\*   - `subscribe_sub`, `subscribe_inc`, `incremental` consume storage via
\*     `TakeOwned` (which sees the already-normalized slice, never shifting
\*     indices!) and pass `IF hasActiveReq THEN started ELSE 0` to stream hooks.
RunPhases ==
    /\ pc = "started"
    /\ LET valSl == IF entry = "execute_document"
                    THEN resolved
                    ELSE EffectiveSlice(owned, shared)
           takes == entry \in {"subscribe_sub", "subscribe_inc", "incremental"}
           execSl == IF entry = "execute_document" THEN resolved
                     ELSE IF takes THEN TakeSlice(owned, shared)
                     ELSE EffectiveSlice(owned, shared)
           valIdxs == 1..Len(valSl) \cap valMask
           execIdxs == 1..Len(execSl) \cap execMask
           wrongV == \E i \in valIdxs : "V" \notin HookPhases(valSl[i])
           wrongE == \E i \in execIdxs : "E" \notin HookPhases(execSl[i])
           pStarted == IF hasActiveReq THEN started ELSE 0
       IN /\ ranVal' = {valSl[i] : i \in valIdxs}
          /\ ranExec' = {execSl[i] : i \in execIdxs}
          /\ wrongSlotPhase' = (wrongV \/ wrongE)
          /\ passedStarted' = pStarted
          /\ IF takes
             THEN /\ owned' = <<>>
                  /\ shared' = <<>>
             ELSE UNCHANGED <<owned, shared>>
          /\ pc' = "done"
    /\ UNCHANGED <<oPhases, oAction, expected, entry, resolved,
                   reqMask, valMask, execMask, activeBits, started,
                   hasActiveReq, ranReqStart, wrongSlotReqStart, orderCorrupted,
                   sawSplit, sawBuilderAfterSplit>>

Done == pc \in {"done", "unwound"} /\ UNCHANGED vars

Next ==
    \/ \E h \in Hooks : WithShared(h) \/ WithInstrumentation(h) \/ DirectPushOwned(h)
    \/ WithSharedEmpty
    \/ \E e \in Entries : EnterRequest(e)
    \/ StartRequest
    \/ StartRequestPanic
    \/ RunPhases
    \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
ExpectedActive(h) ==
    h \in HookSet(expected) /\ ~("R" \in HookPhases(h) /\ h = "O" /\ oAction = "Skip")

\* Bug 1 fixed: no hook in `expected` is ever dropped.
NoDroppedHooks ==
    pc = "done" =>
        /\ \A h \in HookSet(expected) : ("R" \in HookPhases(h)) => (h \in ranReqStart)
        /\ \A h \in HookSet(expected) :
             (ExpectedActive(h) /\ "V" \in HookPhases(h)) => (h \in ranVal)
        /\ \A h \in HookSet(expected) :
             (ExpectedActive(h) /\ "E" \in HookPhases(h)) => (h \in ranExec)

\* Bug 2 fixed: no hook is ever invoked for an undeclared phase (no shifted masks).
NoWrongSlotInvocation ==
    ~wrongSlotReqStart /\ ~wrongSlotPhase

\* Bug 2b fixed: builder merges always preserve canonical `[shared..., owned...]` order.
CanonicalOrderPreserved == ~orderCorrupted

\* Bug 3 fixed: stream hooks never receive non-zero `started` when `!hasActiveReq`.
NoStaleStartedWhenInactive ==
    (pc = "done" /\ ~hasActiveReq) => passedStarted = 0

\* Bug 4 fixed: panic during `start_request_mut` leaves request instrumentations intact.
StoragePreservedOnUnwind ==
    pc = "unwound" => EffectiveSlice(owned, shared) = expected

\* Structural invariant: once an owned entry normalizes, storage is never Split.
NormalizedNeverSplit ==
    (pc \in {"masked", "started", "done", "unwound"} /\ entry # "execute_document")
        => Phase(owned, shared) # "Split"

\* Structural invariant: resolved slice locked in at entry always equals expected order.
ResolvedEqualsExpected ==
    pc \in {"masked", "started", "done", "unwound"} => resolved = expected

\* Probes (every storage phase and critical scenario must be REACHABLE)
ProbePhaseEmpty        == Phase(owned, shared) # "Empty"
ProbePhaseSharedOnly   == Phase(owned, shared) # "SharedOnly"
ProbePhaseOwnedOnly    == Phase(owned, shared) # "OwnedOnly"
ProbePhaseSplit        == Phase(owned, shared) # "Split"
ProbeBuilderAfterSplit == ~sawBuilderAfterSplit
ProbeSplitExecute      == ~(pc = "done" /\ sawSplit /\ entry = "execute")
ProbeSplitDoc          == ~(pc = "done" /\ sawSplit /\ entry = "execute_document")
ProbeSplitSubscribeSub == ~(pc = "done" /\ sawSplit /\ entry = "subscribe_sub")
ProbeSplitSubscribeInc == ~(pc = "done" /\ sawSplit /\ entry = "subscribe_inc")
ProbeSplitIncremental  == ~(pc = "done" /\ sawSplit /\ entry = "incremental")
ProbeUnwound           == pc # "unwound"
ProbeSkipSubscribeInc  == ~(pc = "done" /\ entry = "subscribe_inc" /\ oAction = "Skip" /\ "R" \in oPhases)
=============================================================================
